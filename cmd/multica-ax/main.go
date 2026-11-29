// Command multica-ax runs the bridge: it registers its cloud runtimes with
// Multica, claims tasks, and executes each one in an AX actor.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime/pprof"
	"sync"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/metrics"
	"github.com/fayusohenson/multica-ax/internal/modelcatalog"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/orchestrator"
	"github.com/fayusohenson/multica-ax/internal/server"
	"github.com/fayusohenson/multica-ax/internal/version"
)

const (
	// shutdownDrainGrace is added to the run deadline for the shutdown drain.
	shutdownDrainGrace = 30 * time.Second
	// shutdownDrainCap bounds the drain so a run wedged past its deadline
	// cannot hold the pod in Terminating; stragglers are cancelled and fail
	// loudly on Multica.
	shutdownDrainCap = 10 * time.Minute

	// cancelDrainTimeout bounds the wait for cancelled runs to fail themselves.
	cancelDrainTimeout = 30 * time.Second

	suspendTimeout    = 30 * time.Second
	deregisterTimeout = 10 * time.Second

	// shutdownMargin is slack on top of the shutdown phases' own timeouts.
	shutdownMargin = 60 * time.Second
)

// shutdownBudget is the longest a clean shutdown can take; it must stay below
// workerpod.TerminationGracePeriod so the watchdog fires before SIGKILL.
func shutdownBudget(deadline time.Duration) time.Duration {
	return drainTimeout(deadline) + cancelDrainTimeout + suspendTimeout + deregisterTimeout + shutdownMargin
}

// startShutdownWatchdog exits with a goroutine dump if shutdown outlives its
// budget, so a wedged process cannot outlive its pod and hold the journal lock.
// It is never stopped: it must also cover the deferred journal close.
func startShutdownWatchdog(budget time.Duration, logger *slog.Logger) {
	time.AfterFunc(budget, func() {
		// Same stream as the logger, so the error line is the log tail.
		_ = pprof.Lookup("goroutine").WriteTo(os.Stdout, 2)
		logger.Error("shutdown exceeded its budget; goroutine dump above")
		os.Exit(1)
	})
}

// drainTimeout derives the shutdown drain window from the run deadline.
func drainTimeout(deadline time.Duration) time.Duration {
	return min(deadline+shutdownDrainGrace, shutdownDrainCap)
}

func main() {
	os.Exit(run(os.Args[1:]))
}

// run returns the process exit code: 0 for a signal-initiated shutdown,
// non-zero for a startup or runtime failure.
func run(args []string) int {
	if len(args) > 0 {
		switch args[0] {
		case "version":
			fmt.Printf("multica-ax %s (%s)\n", version.Version, version.Commit)
			return 0
		case "setup":
			slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
			return runSetupCommand(args[1:])
		}
	}

	fs := flag.NewFlagSet("multica-ax", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to the JSON configuration file")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	// A stray positional (e.g. a misplaced "setup") must not silently start
	// the daemon and claim real tasks.
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "multica-ax: unexpected positional arguments %q\n", fs.Args())
		return 2
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	cfg, err := loadConfig(*configPath)
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// Armed on cancellation so it also covers a startup canceled mid-wait.
	context.AfterFunc(ctx, func() { startShutdownWatchdog(shutdownBudget(cfg.AX.RunDeadline), logger) })

	startupFailed := func(msg string, err error) int {
		if errors.Is(err, context.Canceled) {
			logger.Info("startup canceled")
			return 0
		}
		logger.Error(msg, "error", err)
		return 1
	}

	store, err := openJournal(ctx, cfg)
	if err != nil {
		return startupFailed("open journal", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			logger.Warn("close journal", "error", err)
		}
	}()

	axClient, closeAX, err := ax.NewClient(axServer(cfg))
	if err != nil {
		logger.Error("connect ax server", "error", err)
		return 1
	}
	defer closeAX()

	clientset, err := k8sClientset()
	if err != nil {
		logger.Error("build kubernetes credentials client", "error", err)
		return 1
	}

	mc, err := multicaclient.New(multicaSettings(cfg), nil).Register(ctx, cfg.Hosts())
	if err != nil {
		return startupFailed("register runtime", err)
	}
	for _, rt := range mc.Runtimes() {
		logger.Info("runtime registered", "runtime_id", rt.ID, "provider", rt.Provider, "profile", rt.Profile, "harness", rt.Harness)
	}
	deregister := func() {
		dctx, cancel := context.WithTimeout(context.Background(), deregisterTimeout)
		defer cancel()
		if err := mc.Deregister(dctx); err != nil {
			logger.Warn("deregister runtime", "error", err)
		}
	}

	// Each call builds a fresh tunnel client; its idle tunnels expire with the
	// transport's idle timeout.
	agentFor := func(taskName string) (orchestrator.Agent, error) {
		client, err := ax.NewActorHTTPClient(ax.RouterConfig{
			ConnectEndpoint: cfg.Atenet.RouterConnect,
			Atespace:        cfg.AX.Atespace,
			Actor:           taskName,
			Token:           agentapi.TaskToken(cfg.AgentServerKey, cfg.AX.Atespace, taskName),
			CAFile:          cfg.Atenet.RouterCAFile,
			ClientCertFile:  cfg.Atenet.RouterClientCertFile,
			ClientKeyFile:   cfg.Atenet.RouterClientKeyFile,
			ServerName:      cfg.Atenet.RouterServerName,
		})
		if err != nil {
			return nil, err
		}
		return orchestrator.AgentClient(agentclient.New(client)), nil
	}

	credentials := kube.NewK8sCredentials(clientset)
	// Discovery runs in the background so it never delays serving.
	catalog := modelcatalog.New(credentials, cfg.Credentials.Namespace, cfg.BridgeNamespace, cfg.Endpoints, logger)
	go catalog.Warm(ctx)

	m := metrics.New()
	orch := orchestrator.New(orchestrator.Deps{
		Store:       store,
		Multica:     mc,
		AX:          axClient,
		Credentials: credentials,
		AgentFor:    agentFor,
		Cfg:         cfg,
		Models:      catalog,
		Metrics:     m,
		Logger:      logger,
	})

	reloadCh := make(chan os.Signal, 1)
	signal.Notify(reloadCh, syscall.SIGHUP)
	defer signal.Stop(reloadCh)
	reload := func(next config.Config) error {
		if err := orch.ReloadConfig(next); err != nil {
			return err
		}
		catalog.SetEndpoints(next.Endpoints)
		go catalog.Warm(ctx)
		return nil
	}
	go reloadLoop(ctx, reloadCh, *configPath, cfg, reload, logger)

	// Background loops are joined before actors are suspended and the
	// journal is closed. Heartbeats start first so a long recovery does not
	// let the runtime go offline.
	var bg sync.WaitGroup
	bg.Go(func() { orch.HeartbeatLoop(ctx) })
	bg.Go(func() {
		err := mc.WakeLoop(ctx, multicaclient.WakeHooks{
			SupplementAvailable: orch.WakeSupplements,
			RuntimeGone:         orch.MarkRuntimeGone,
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			logger.Warn("multica wake socket stopped", "error", err)
		}
	})

	logger.Info("claiming tasks", "max_concurrency", cfg.Multica.MaxConcurrency)

	// Recovery runs in the background holding its tasks' locks, so claiming
	// starts at once. It is never fatal: one unrecoverable run must not stop
	// the bridge from serving.
	reconcile, err := orch.BeginReconcile(ctx)
	switch {
	case errors.Is(err, context.Canceled):
		logger.Info("startup canceled")
		bg.Wait()
		deregister()
		return 0
	case err != nil:
		logger.Error("startup reconcile incomplete", "error", err)
	default:
		bg.Go(func() {
			if err := reconcile(); err != nil && !errors.Is(err, context.Canceled) {
				logger.Error("startup reconcile incomplete", "error", err)
			}
		})
	}

	errCh := make(chan error, 2)
	go func() {
		errCh <- server.Run(ctx, server.Deps{
			Metrics:           m,
			JournalPing:       store.Ping,
			LastHeartbeat:     orch.LastHeartbeat,
			HeartbeatInterval: multicaclient.HeartbeatInterval,
			Logger:            logger,
		})
	}()
	bg.Go(func() { orch.TTLReaper(ctx) })
	bg.Go(func() { orch.WedgedRunWatchdog(ctx) })
	go func() { errCh <- orch.ClaimLoop(ctx) }()

	exitCode := 0
	pending := 2
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received; draining in-flight runs")
	case err := <-errCh:
		pending--
		if err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("runtime loop failed", "error", err)
			exitCode = 1
		}
	}
	// Stop claiming; a second signal now terminates the process.
	stop()

	pending, failed := drain(errCh, pending, drainTimeout(cfg.AX.RunDeadline), logger)
	if pending > 0 {
		// ClaimLoop joins its runs before returning, so a run wedged past its
		// deadline would block shutdown; cancelling releases it. The cancelled
		// runs still report themselves failed, so wait for that before the
		// journal and AX client close.
		logger.Warn("shutdown drain timed out; cancelling in-flight runs")
		orch.CancelRuns()
		var failedAfterCancel bool
		pending, failedAfterCancel = drain(errCh, pending, cancelDrainTimeout, logger)
		failed = failed || failedAfterCancel
		if pending > 0 {
			logger.Warn("cancelled runs did not finish; exiting anyway")
		}
	}
	if failed {
		exitCode = 1
	}
	bg.Wait()

	sctx, cancel := context.WithTimeout(context.Background(), suspendTimeout)
	if err := orch.SuspendIdleTasks(sctx); err != nil {
		logger.Warn("suspend idle tasks", "error", err)
	}
	cancel()

	deregister()

	logger.Info("bridge stopped")
	return exitCode
}

func multicaSettings(cfg config.Config) multicaclient.Settings {
	return multicaclient.Settings{ServerURL: cfg.Multica.ServerURL, Token: cfg.Multica.Token, WorkspaceID: cfg.Multica.WorkspaceID}
}

func axServer(cfg config.Config) ax.Server {
	return ax.Server{Target: cfg.AX.Target, TLS: cfg.AX.TLS, CAFile: cfg.AX.APICAFile, TokenFile: cfg.AX.APITokenFile}
}

// loadConfig overlays the optional JSON file on the environment.
func loadConfig(path string) (config.Config, error) {
	var data []byte
	if path != "" {
		var err error
		if data, err = os.ReadFile(path); err != nil {
			return config.Config{}, fmt.Errorf("read config file: %w", err)
		}
	}
	return config.Load(os.Environ(), data)
}

// openJournal opens the backend config.Load validated.
func openJournal(ctx context.Context, cfg config.Config) (journal.Store, error) {
	if cfg.Journal.Backend == "postgres" {
		return journal.NewPostgres(ctx, cfg.Journal.PostgresURL, cfg.Multica.WorkspaceID+"/"+cfg.Multica.BridgeName)
	}
	return journal.NewSQLite(ctx, cfg.Journal.Path)
}

// k8sClientset uses the in-cluster config, else KUBECONFIG or the default
// kubeconfig. It never contacts the API server.
func k8sClientset() (kubernetes.Interface, error) {
	if restCfg, err := rest.InClusterConfig(); err == nil {
		return kubernetes.NewForConfig(restCfg)
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	restCfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(restCfg)
}

// drain waits for pending loop results until timeout. It returns the loops
// still pending and whether any failed with a non-cancellation error.
func drain(errCh <-chan error, pending int, timeout time.Duration, logger *slog.Logger) (int, bool) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	failed := false
	for ; pending > 0; pending-- {
		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, context.Canceled) {
				logger.Error("runtime loop failed", "error", err)
				failed = true
			}
		case <-timer.C:
			return pending, failed
		}
	}
	return 0, failed
}

// reloadLoop applies the configuration on SIGHUP. Every reload is compared
// with the startup configuration, which the runtimes and the non-reloadable
// fields still reflect.
func reloadLoop(ctx context.Context, ch <-chan os.Signal, path string, running config.Config, reload func(config.Config) error, logger *slog.Logger) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
			next, err := loadConfig(path)
			if err != nil {
				logger.Error("configuration reload failed; keeping the running configuration", "error", err)
				continue
			}
			applyReload(running, next, reload, logger)
		}
	}
}

// applyReload hands next to reload and reports whether reload accepted it.
func applyReload(running, next config.Config, reload func(config.Config) error, logger *slog.Logger) bool {
	for _, field := range config.RestartRequiredChanges(running, next) {
		logger.Warn("restart required for change to " + field)
	}
	if err := reload(next); err != nil {
		logger.Error("configuration reload refused; keeping the running configuration", "error", err)
		return false
	}
	logger.Info("configuration reloaded", "profiles", len(next.Profiles))
	return true
}
