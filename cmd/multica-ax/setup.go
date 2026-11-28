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

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/setup"
)

// runSetupCommand runs the `setup` subcommand and returns the exit code.
func runSetupCommand(args []string) int {
	fs := flag.NewFlagSet("multica-ax setup", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to the JSON configuration file")
	check := fs.Bool("check", false, "validate the deployment without writing or registering")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "multica-ax setup: unexpected positional arguments %q\n", fs.Args())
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

// runSetup provisions (or, with dryRun, only validates) the deployment and
// prints the report. It never opens the journal.
func runSetup(ctx context.Context, cfg config.Config, dryRun bool) int {
	clientset, err := k8sClientset()
	if err != nil {
		fmt.Fprintln(os.Stderr, "setup: build kubernetes client:", err)
		return 1
	}

	axClient, closeAX, err := ax.NewClient(axServer(cfg))
	if err != nil {
		fmt.Fprintln(os.Stderr, "setup: connect ax server:", err)
		return 1
	}
	defer closeAX()

	report, err := setup.Provision(ctx, setup.Deps{
		AX:          axClient,
		Credentials: kube.NewK8sCredentials(clientset),
		Policy:      kube.NewK8sNamespacePolicy(clientset, cfg.Credentials.ProviderNamespace),
		Deployments: kube.NewK8sDeploymentRestarter(clientset),
		Multica:     multicaclient.New(multicaSettings(cfg), nil),
		Logger:      slog.Default(),
	}, cfg, dryRun)
	formatReport(os.Stdout, report, err != nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, "setup failed:", err)
		return 1
	}
	return 0
}

// formatReport writes the setup report, with the partial-writes note when the
// run failed. It never prints secret values.
func formatReport(w io.Writer, report setup.Report, failed bool) {
	printf := func(format string, args ...any) {
		_, _ = fmt.Fprintf(w, format, args...)
	}
	printf("setup report:\n")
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
	printf("  namespace policy: %s\n", report.NamespacePolicy)
	printf("  ax: %s\n", okStatus(report.AXOK))
	printf("  workspace: %s\n", okStatus(report.WorkspaceOK))
	for _, rt := range report.Runtimes {
		printf("  runtime_id: %s (profile %s, %s, %s)\n", rt.ID, rt.Profile, rt.Harness, rt.Provider)
	}
	for _, line := range report.AgentUpdateLines {
		printf("  %s\n", line)
	}
	for _, warning := range report.Warnings {
		printf("  warning: %s\n", warning)
	}
	// Provision writes incrementally and does not roll back on failure.
	if failed && reportHasWrites(report) {
		printf("  note: the placeholder secrets this failed run created are left in place; rotate or remove them before retrying\n")
	}
}

// reportHasWrites reports whether the run created placeholder secrets.
func reportHasWrites(report setup.Report) bool {
	for _, s := range report.Secrets {
		if s.Action == setup.SecretCreated {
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
