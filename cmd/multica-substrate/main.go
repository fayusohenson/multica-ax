// Command multica-substrate runs the bridge: it registers a cloud runtime with
// Multica, claims tasks, and executes each one in a Substrate actor.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/metrics"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/orchestrator"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/provider/opencode"
	"github.com/fayusohenson/multica-substrate/internal/server"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
	"github.com/fayusohenson/multica-substrate/internal/version"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// opencodeUser is the Basic-auth username OpenCode servers expect.
const opencodeUser = "opencode"

// shutdownDrainGrace is added to the run deadline when waiting for in-flight
// runs after a signal.
const shutdownDrainGrace = 30 * time.Second

// shutdownDrainCap hard-bounds the shutdown drain regardless of the run
// deadline. A run wedged past its own deadline (an operation its context
// cannot cancel) would otherwise hold the pod in Terminating for up to the
// full run deadline; past the cap the drain gives up and CancelRuns cuts the
// stragglers, whose run goroutines report them via the detached, bounded
// FailTask. In-flight turns cut this way fail loudly on Multica and can be
// retried.
const shutdownDrainCap = 10 * time.Minute

// suspendTimeout bounds the best-effort actor suspension on shutdown.
const suspendTimeout = 30 * time.Second

// drainTimeout derives the shutdown drain window from the effective run
// deadline, clamped the same way orchestrator.New clamps it, and caps it so
// the drain (and the pod's grace period) stay bounded.
func drainTimeout(deadline time.Duration) time.Duration {
	bound := deadline
	if deadline <= 0 {
		bound = orchestrator.RunDeadlineFallback
	}
	return min(bound+shutdownDrainGrace, shutdownDrainCap)
}

func main() {
	os.Exit(run(os.Args[1:]))
}

// run wires the bridge. It returns the process exit code: 0 for a normal
// shutdown (signal), non-zero for a startup or runtime failure.
func run(args []string) int {
	if len(args) > 0 && args[0] == "version" {
		fmt.Printf("multica-substrate %s (%s)\n", version.Version, version.Commit)
		return 0
	}
	if len(args) > 0 && args[0] == "setup" {
		slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
		return runSetupCommand(args[1:])
	}

	fs := flag.NewFlagSet("multica-substrate", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to the JSON configuration file")
	check := fs.Bool("check", false, "validate the deployment without writing or registering")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	// A stray positional ("multica-substrate --config x.json setup") would
	// otherwise be silently ignored and the bridge daemon would start,
	// register and claim real tasks where the operator meant a subcommand.
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "multica-substrate: unexpected positional arguments %q\n", fs.Args())
		return 2
	}

	logWriter := os.Stdout
	if isSetupInvocation(args) {
		logWriter = os.Stderr
	}
	logger := slog.New(slog.NewJSONHandler(logWriter, nil))
	slog.SetDefault(logger)

	cfg, err := loadConfig(*configPath)
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// --check is the setup dry-run: validate only, never open the journal or
	// register.
	if *check {
		return runSetup(ctx, cfg, true)
	}

	// The OpenCode Basic-auth password is read once from the process
	// environment and shared by every profile (ateapi has no per-actor env).
	// It is never logged. An empty password would leave the actor agent server
	// unauthenticated, so the bridge refuses to start.
	password := cfg.OpenCodeServerPassword
	if password == "" {
		logger.Error("OPENCODE_SERVER_PASSWORD must be set: the actor agent server would run without authentication")
		return 1
	}

	store, err := openJournal(ctx, cfg.Journal.Backend, cfg.Journal.Path, cfg.Journal.PostgresURL,
		cfg.Multica.WorkspaceID+"/"+cfg.Multica.BridgeName)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			logger.Info("startup canceled")
			return 0
		}
		logger.Error("open journal", "error", err)
		return 1
	}
	defer func() {
		if err := store.Close(); err != nil {
			logger.Warn("close journal", "error", err)
		}
	}()

	adapter, err := substrate.NewAdapter(cfg)
	if err != nil {
		logger.Error("connect substrate API", "error", err)
		return 1
	}
	if closer, ok := adapter.(interface{ Close() error }); ok {
		defer func() {
			if err := closer.Close(); err != nil {
				logger.Warn("close substrate client", "error", err)
			}
		}()
	}

	clientset, err := k8sClientset()
	if err != nil {
		logger.Error("build kubernetes credentials client", "error", err)
		return 1
	}
	creds := substrate.NewK8sCredentials(clientset)

	mc := multicaclient.New(cfg, nil)
	runtimeID, err := mc.Register(ctx, multicaclient.RegisterRequest{
		WorkspaceID: cfg.Multica.WorkspaceID,
		DeviceName:  cfg.Multica.BridgeName,
	})
	if err != nil {
		if errors.Is(err, context.Canceled) {
			logger.Info("startup canceled")
			return 0
		}
		logger.Error("register runtime", "error", err)
		return 1
	}
	logger.Info("runtime registered", "runtime_id", runtimeID)

	// The provider set is currently one: OpenCode is the only engine this
	// bridge ships, so its constructor is wired directly.
	providerFor := func(_ string, actorName string) (provider.Provider, error) {
		client, err := substrate.NewActorHTTPClient(cfg, actorName, opencodeUser, password)
		if err != nil {
			return nil, err
		}
		return opencode.NewOpenCode(client), nil
	}

	m := metrics.New()
	orch := orchestrator.New(orchestrator.Deps{
		Store:       store,
		Multica:     mc,
		Substrate:   adapter,
		Credentials: creds,
		ProviderFor: providerFor,
		Cfg:         cfg,
		Metrics:     m,
		Logger:      logger,
	})

	// Reloads from here on flow into the orchestrator's live profile view.
	reloadCh := make(chan os.Signal, 1)
	signal.Notify(reloadCh, syscall.SIGHUP)
	defer signal.Stop(reloadCh)
	go reloadLoop(ctx, reloadCh, *configPath, cfg, orch, logger)

	// Startup reconciliation is synchronous (spec §4.4 restart ordering) but
	// never fatal: an unrecoverable run must not stop the bridge from serving.
	if err := orch.Reconcile(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			logger.Info("startup canceled")
			return 0
		}
		logger.Error("startup reconcile incomplete", "error", err)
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
	// Background loops are tracked so shutdown can join them before suspending
	// actors or closing the store: a TTL sweep racing a closed journal (or the
	// shutdown suspension) is exactly what this barrier prevents.
	var bg sync.WaitGroup
	bg.Add(3)
	go func() { defer bg.Done(); orch.HeartbeatLoop(ctx) }()
	go func() { defer bg.Done(); orch.TTLReaper(ctx) }()
	go func() { defer bg.Done(); orch.WedgedRunWatchdog(ctx) }()
	go func() { errCh <- orch.ClaimLoop(ctx) }()

	exitCode := 0
	received := 0
	select {
	case <-ctx.Done():
		// First signal: stop claiming. A second signal terminates immediately.
		stop()
		logger.Info("shutdown signal received; draining in-flight runs")
	case err := <-errCh:
		received = 1
		if err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("runtime loop failed", "error", err)
			exitCode = 1
		}
		stop()
	}

	if failed := drain(errCh, 2-received, drainTimeout(cfg.Substrate.RunDeadline), logger); failed {
		exitCode = 1
	}
	// Release any run the drain left behind: ClaimLoop joins its run
	// goroutines before returning, so a run wedged past its deadline would
	// hold bg.Wait (and the pod's grace period) indefinitely. Cancelling
	// runsCtx unwedges them; each goroutine reports its run via the detached,
	// bounded FailTask.
	orch.CancelRuns()

	bg.Wait()

	sctx, cancel := context.WithTimeout(context.Background(), suspendTimeout)
	if err := orch.SuspendIdleActors(sctx); err != nil {
		logger.Warn("suspend idle actors", "error", err)
	}
	cancel()

	logger.Info("bridge stopped")
	return exitCode
}

// isSetupInvocation reports whether args select the setup dry-run (`--check`).
// The `setup` subcommand is intercepted by run() before this is called; setup
// logs belong on stderr so the report on stdout stays machine-readable and
// bridge mode keeps logs on stdout.
func isSetupInvocation(args []string) bool {
	for _, arg := range args {
		name, value, hasValue := strings.Cut(arg, "=")
		if name != "--check" && name != "-check" {
			continue
		}
		if !hasValue {
			return true
		}
		// Value-aware: only the flag package's truthy set selects setup mode.
		// A bare prefix match would route `--check=false` (bridge mode) to
		// stderr and corrupt the machine-readable stdout stream.
		switch strings.ToLower(value) {
		case "1", "t", "true":
			return true
		}
	}
	return false
}

// loadConfig reads the optional JSON file and overlays it on environment
// configuration.
func loadConfig(path string) (config.Config, error) {
	var data []byte
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return config.Config{}, fmt.Errorf("read config file: %w", err)
		}
		data = b
	}
	return config.Load(os.Environ(), data)
}

// openJournal selects and opens the configured journal backend.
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

// k8sClientset builds a Kubernetes clientset from the in-cluster config, else
// KUBECONFIG or the default kubeconfig path. It never contacts the API server.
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

// drain waits for the server and claim loop to finish. It reports whether any
// of them failed with a non-cancellation error.
func drain(errCh <-chan error, pending int, timeout time.Duration, logger *slog.Logger) bool {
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
			logger.Warn("shutdown drain timed out; cancelling in-flight runs")
			return failed
		}
	}
	return failed
}

// reloadLoop re-reads the configuration on SIGHUP and applies the reloadable
// parts. Non-reloadable diffs are logged as restart-required.
func reloadLoop(ctx context.Context, ch <-chan os.Signal, path string, current config.Config, orch *orchestrator.Orchestrator, logger *slog.Logger) {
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
			for _, field := range restartRequiredFields(current, next) {
				logger.Warn("restart required for change to " + field)
			}
			orch.ReloadConfig(next)
			current = next
			logger.Info("configuration reloaded", "profiles", len(next.Profiles))
		}
	}
}

// restartRequiredFields lists the non-reloadable configuration fields that
// differ between old and next, sorted. Profiles, bindings and the default
// profile are reloadable and never reported.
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
	// The provider is part of the registered runtime identity
	// (workspace_id, daemon_id, provider): a change selects a different
	// runtime row, so agents bound to the old one need a restart (rebind).
	add("multica.provider", old.Multica.Provider != next.Multica.Provider)
	add("substrate.api_endpoint", old.Substrate.APIEndpoint != next.Substrate.APIEndpoint)
	add("substrate.router_endpoint", old.Substrate.RouterEndpoint != next.Substrate.RouterEndpoint)
	add("substrate.atespace", old.Substrate.Atespace != next.Substrate.Atespace)
	add("substrate.credential_namespace", old.Substrate.CredentialNamespace != next.Substrate.CredentialNamespace)
	add("substrate.actor_ttl", old.Substrate.ActorTTL != next.Substrate.ActorTTL)
	add("substrate.run_deadline", old.Substrate.RunDeadline != next.Substrate.RunDeadline)
	add("substrate.snapshot_fidelity", old.Substrate.SnapshotFidelity != next.Substrate.SnapshotFidelity)
	add("substrate.actor_image", old.Substrate.ActorImage != next.Substrate.ActorImage)
	add("substrate.actor_memory_mb", old.Substrate.ActorMemoryMB != next.Substrate.ActorMemoryMB)
	add("substrate.actor_cpu_millis", old.Substrate.ActorCPUMillis != next.Substrate.ActorCPUMillis)
	add("env:OPENCODE_SERVER_PASSWORD", old.OpenCodeServerPassword != next.OpenCodeServerPassword)
	add("journal.backend", old.Journal.Backend != next.Journal.Backend)
	add("journal.path", old.Journal.Path != next.Journal.Path)
	add("journal.postgres_url", old.Journal.PostgresURL != next.Journal.PostgresURL)
	sort.Strings(fields)
	return fields
}
