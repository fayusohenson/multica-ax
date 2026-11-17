package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/setup"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// runSetupCommand parses the `setup` subcommand flags and runs provisioning.
// It returns the process exit code.
func runSetupCommand(args []string) int {
	fs := flag.NewFlagSet("multica-substrate setup", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to the JSON configuration file")
	check := fs.Bool("check", false, "validate the deployment without writing or registering")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	// Same stray-positional guard as run(): the setup flag set would ignore
	// trailing words and provision anyway, hiding the operator's typo.
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "multica-substrate setup: unexpected positional arguments %q\n", fs.Args())
		return 2
	}
	cfg, err := loadConfig(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "setup: invalid configuration:", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return runSetup(ctx, cfg, *check)
}

// runSetup wires the Kubernetes clientset, substrate adapter and Multica client
// and prints a human report. It never opens the journal.
func runSetup(ctx context.Context, cfg config.Config, dryRun bool) int {
	clientset, err := k8sClientset()
	if err != nil {
		fmt.Fprintln(os.Stderr, "setup: build kubernetes client:", err)
		return 1
	}

	adapter, err := substrate.NewAdapter(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "setup: connect substrate API:", err)
		return 1
	}
	if closer, ok := adapter.(interface{ Close() error }); ok {
		defer func() { _ = closer.Close() }()
	}

	report, err := setup.Provision(ctx, setup.Deps{
		Substrate:   adapter,
		Credentials: substrate.NewK8sCredentials(clientset),
		Policy:      substrate.NewK8sNamespacePolicy(clientset, cfg.Substrate.CredentialProviderNamespace),
		Deployments: substrate.NewK8sDeploymentRestarter(clientset),
		Multica:     multicaclient.New(cfg, nil),
		Logger:      slog.Default(),
	}, cfg, dryRun)
	formatReport(os.Stdout, report)
	if err != nil {
		fmt.Fprintln(os.Stderr, "setup failed:", err)
		return 1
	}
	return 0
}

// formatReport writes the human-readable setup report. It never prints secret
// values.
func formatReport(w io.Writer, report setup.Report) {
	printf := func(format string, args ...any) {
		_, _ = fmt.Fprintf(w, format, args...)
	}
	printf("setup report:\n")
	if len(report.Templates) == 0 {
		printf("  templates: none\n")
	}
	for _, t := range report.Templates {
		printf("  template %s (%s): %s\n", t.Name, t.Profile, t.Action)
	}
	if len(report.Secrets) == 0 {
		printf("  secrets: none\n")
	}
	for _, s := range report.Secrets {
		suffix := ""
		if s.Placeholder {
			suffix = " (placeholder)"
		}
		printf("  secret %s/%s/%s: %s%s\n", s.Namespace, s.Name, s.Key, s.Action, suffix)
	}
	printf("  namespace policy: %s\n", report.NamespacePolicy.Action)
	printf("  ateapi: %s\n", okStatus(report.AteapiOK))
	printf("  workspace: %s\n", okStatus(report.WorkspaceOK))
	if report.RuntimeID != "" {
		printf("  runtime_id: %s\n", report.RuntimeID)
	}
	for _, line := range report.AgentUpdateLines {
		printf("  %s\n", line)
	}
	for _, warning := range report.Warnings {
		printf("  warning: %s\n", warning)
	}
	// Provision performs writes incrementally and stops at the first hard
	// failure, so a failed run can leave templates and placeholder secrets
	// behind; the operator must know they are not rolled back.
	if reportHasWrites(report) {
		printf("  note: if this setup run failed, the templates and placeholder secrets it created are left in place; remove or rename them before retrying\n")
	}
}

// reportHasWrites reports whether the run created templates or left placeholder
// secrets behind (evidence of cluster mutation).
func reportHasWrites(report setup.Report) bool {
	for _, t := range report.Templates {
		if t.Action == "created" {
			return true
		}
	}
	for _, s := range report.Secrets {
		if s.Action == "created" || s.Action == "placeholder" {
			return true
		}
	}
	return false
}

func okStatus(ok bool) string {
	if ok {
		return "ok"
	}
	return "not verified"
}
