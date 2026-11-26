// Command multica-ax runs the bridge: it registers its cloud runtimes with
// Multica, claims tasks, and executes each one in an AX actor.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/metrics"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/orchestrator"
	"github.com/fayusohenson/multica-ax/internal/provider"
	"github.com/fayusohenson/multica-ax/internal/provider/agentclient"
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
)

// drainTimeout derives the shutdown drain window from the run deadline,
// defaulted the way orchestrator.New defaults it.
func drainTimeout(deadline time.Duration) time.Duration {
	if deadline <= 0 {
		deadline = orchestrator.RunDeadlineFallback
	}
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

	password := cfg.AgentServerPassword
	if password == "" {
		logger.Error("MULTICA_AGENT_SERVER_PASSWORD must be set: the agent server would run without authentication")
		return 1
	}

	startupFailed := func(msg string, err error) int {
		if errors.Is(err, context.Canceled) {
			logger.Info("startup canceled")
			return 0
		}
		logger.Error(msg, "error", err)
		return 1
	}

	store, err := openJournal(ctx, cfg.Journal.Backend, cfg.Journal.Path, cfg.Journal.PostgresURL,
		cfg.Multica.WorkspaceID+"/"+cfg.Multica.BridgeName)
	if err != nil {
		return startupFailed("open journal", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			logger.Warn("close journal", "error", err)
		}
	}()

	axClient, closeAX, err := ax.NewClient(cfg.AX.ServerEndpoint)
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

	mc := multicaclient.New(cfg, nil)
	runtimes, err := multicaclient.RegisterRuntimes(ctx, mc, cfg)
	if err != nil {
		return startupFailed("register runtime", err)
	}
	for _, rt := range runtimes {
		logger.Info("runtime registered", "runtime_id", rt.ID, "provider", rt.Provider, "profile", rt.Profile)
	}
	deregister := func() {
		dctx, cancel := context.WithTimeout(context.Background(), deregisterTimeout)
		defer cancel()
		if err := mc.Deregister(dctx); err != nil {
			logger.Warn("deregister runtime", "error", err)
		}
	}

	routers := &routerClients{byTask: map[string]*http.Client{}}
	defer routers.closeAll()
	providerFor := func(profile, taskName string) (provider.Provider, error) {
		client, err := routers.get(cfg, taskName, password)
		if err != nil {
			return nil, err
		}
		return agentclient.New(profile, client), nil
	}

	m := metrics.New()
	orch := orchestrator.New(orchestrator.Deps{
		Store:       store,
		Multica:     mc,
		AX:          axClient,
		Credentials: kube.NewK8sCredentials(clientset),
		ProviderFor: providerFor,
		Cfg:         cfg,
		Metrics:     m,
		Logger:      logger,
	})

	reloadCh := make(chan os.Signal, 1)
	signal.Notify(reloadCh, syscall.SIGHUP)
	defer signal.Stop(reloadCh)
	go reloadLoop(ctx, reloadCh, *configPath, cfg, orch, logger)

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
			Metrics:       m,
			JournalPing:   store.Ping,
			LastHeartbeat: orch.LastHeartbeat,
			Logger:        logger,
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

// routerClients tracks the per-task CONNECT-tunnel clients the provider dials
// through. Each client keeps idle tunnels open, so a task's previous client is
// closed when its next one is built (the per-task lock guarantees the previous
// run has finalized) and every client is closed at shutdown.
type routerClients struct {
	mu     sync.Mutex
	byTask map[string]*http.Client
}

func (rc *routerClients) get(cfg config.Config, taskName, password string) (*http.Client, error) {
	endpoint, err := connectEndpoint(cfg.Atenet.RouterEndpoint)
	if err != nil {
		return nil, err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if prev := rc.byTask[taskName]; prev != nil {
		prev.CloseIdleConnections()
	}
	client, err := ax.NewActorHTTPClient(ax.RouterConfig{
		ConnectEndpoint: endpoint,
		Atespace:        cfg.AX.Atespace,
		Actor:           taskName,
		Password:        password,
		CAFile:          cfg.Atenet.RouterCAFile,
		ClientCertFile:  cfg.Atenet.RouterClientCertFile,
		ClientKeyFile:   cfg.Atenet.RouterClientKeyFile,
		ServerName:      cfg.Atenet.RouterServerName,
	})
	if err != nil {
		return nil, err
	}
	rc.byTask[taskName] = client
	return client, nil
}

func (rc *routerClients) closeAll() {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for _, client := range rc.byTask {
		client.CloseIdleConnections()
	}
	clear(rc.byTask)
}

// connectEndpoint turns the router URL into the host:port the CONNECT-TLS
// tunnel dials, defaulting the router's CONNECT port.
func connectEndpoint(routerEndpoint string) (string, error) {
	u, err := url.Parse(strings.TrimRight(routerEndpoint, "/"))
	if err != nil {
		return "", fmt.Errorf("parse router endpoint %q: %w", routerEndpoint, err)
	}
	if u.Host == "" {
		return "", fmt.Errorf("router endpoint %q has no host", routerEndpoint)
	}
	if u.Port() != "" {
		return u.Host, nil
	}
	return net.JoinHostPort(u.Hostname(), strconv.Itoa(ax.DefaultRouterConnectPort)), nil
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

func openJournal(ctx context.Context, backend, path, postgresURL, instanceID string) (journal.Store, error) {
	switch backend {
	case "", "sqlite":
		return journal.NewSQLite(path)
	case "postgres":
		return journal.NewPostgres(ctx, postgresURL, instanceID)
	default:
		return nil, fmt.Errorf("unsupported journal backend %q", backend)
	}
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
func reloadLoop(ctx context.Context, ch <-chan os.Signal, path string, running config.Config, orch *orchestrator.Orchestrator, logger *slog.Logger) {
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
			applyReload(running, next, orch, logger)
		}
	}
}

type configReloader interface {
	ReloadConfig(cfg config.Config)
}

// applyReload hands next to r unless it changes the registered runtimes, and
// reports whether it did.
func applyReload(running, next config.Config, r configReloader, logger *slog.Logger) bool {
	for _, field := range restartRequiredFields(running, next) {
		logger.Warn("restart required for change to " + field)
	}
	if changes := runtimeChanges(running, next); len(changes) > 0 {
		logger.Error("configuration reload refused: runtimes are registered at startup, so a restart is required; keeping the running configuration", "changes", changes)
		return false
	}
	r.ReloadConfig(next)
	logger.Info("configuration reloaded", "profiles", len(next.Profiles))
	return true
}

// runtimeChanges lists the changes to the registered runtimes: a removed or
// added profile, or a profile's harness or runtime name.
func runtimeChanges(old, next config.Config) []string {
	var changes []string
	for _, name := range slices.Sorted(maps.Keys(old.Profiles)) {
		o := old.Profiles[name]
		n, ok := next.Profiles[name]
		if !ok {
			changes = append(changes, "profile "+name+" removed")
			continue
		}
		if o.Harness != n.Harness {
			changes = append(changes, "profile "+name+" harness")
		}
		if o.NativeRuntimeName(name) != n.NativeRuntimeName(name) {
			changes = append(changes, "profile "+name+" runtime_name")
		}
	}
	for _, name := range slices.Sorted(maps.Keys(next.Profiles)) {
		if _, ok := old.Profiles[name]; !ok {
			changes = append(changes, "profile "+name+" added")
		}
	}
	return changes
}

// restartRequiredFields lists, sorted, the non-reloadable fields that differ.
// Profiles and bindings are reloadable; runtimeChanges covers the runtimes.
func restartRequiredFields(old, next config.Config) []string {
	var fields []string
	add := func(name string, changed bool) {
		if changed {
			fields = append(fields, name)
		}
	}
	add("multica.server_url", old.Multica.ServerURL != next.Multica.ServerURL)
	add("multica.token", old.Multica.Token != next.Multica.Token)
	add("multica.workspace_id", old.Multica.WorkspaceID != next.Multica.WorkspaceID)
	add("multica.bridge_name", old.Multica.BridgeName != next.Multica.BridgeName)
	add("multica.max_concurrency", old.Multica.MaxConcurrency != next.Multica.MaxConcurrency)
	add("ax.server_endpoint", old.AX.ServerEndpoint != next.AX.ServerEndpoint)
	add("ax.atespace", old.AX.Atespace != next.AX.Atespace)
	add("ax.task_ttl", old.AX.TaskTTL != next.AX.TaskTTL)
	add("ax.run_deadline", old.AX.RunDeadline != next.AX.RunDeadline)
	add("ax.task_image", old.AX.TaskImage != next.AX.TaskImage)
	add("ax.task_memory_mb", old.AX.TaskMemoryMB != next.AX.TaskMemoryMB)
	add("ax.task_cpu_millis", old.AX.TaskCPUMillis != next.AX.TaskCPUMillis)
	// The router dial settings are read once, when the first tunnel is built.
	add("atenet.router_endpoint", old.Atenet.RouterEndpoint != next.Atenet.RouterEndpoint)
	add("atenet.router_ca_file", old.Atenet.RouterCAFile != next.Atenet.RouterCAFile)
	add("atenet.router_client_cert_file", old.Atenet.RouterClientCertFile != next.Atenet.RouterClientCertFile)
	add("atenet.router_client_key_file", old.Atenet.RouterClientKeyFile != next.Atenet.RouterClientKeyFile)
	add("atenet.router_server_name", old.Atenet.RouterServerName != next.Atenet.RouterServerName)
	add("credentials.namespace", old.Credentials.Namespace != next.Credentials.Namespace)
	add("env:MULTICA_AGENT_SERVER_PASSWORD", old.AgentServerPassword != next.AgentServerPassword)
	add("journal.backend", old.Journal.Backend != next.Journal.Backend)
	add("journal.path", old.Journal.Path != next.Journal.Path)
	add("journal.postgres_url", old.Journal.PostgresURL != next.Journal.PostgresURL)
	slices.Sort(fields)
	return fields
}
