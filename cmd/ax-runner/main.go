// Command ax-runner is the actor images' harness-neutral task runner: a thin
// wrapper over github.com/google/ax/runner, installed as
// /usr/local/bin/ax-runner (the container command AX sets, and the image
// ENTRYPOINT).
//
// It waits for ax-server to push the Task and Workspace, or reads them from
// AX_TASK_YAML and AX_WORKSPACE_YAML, or --task-file and --workspace-file for
// local runs. A Task with neither commands nor a goal runs
// /usr/local/bin/multica-agent-server.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/ax/runner"
)

const defaultAgentServer = "/usr/local/bin/multica-agent-server"

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, nil)))

	f, err := parseFlags(os.Args[1:])
	if err != nil {
		fatal(err)
	}
	cfg, err := buildConfig(f)
	if err != nil {
		fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runner.Run(ctx, cfg); err != nil {
		fatal(err)
	}
}

type flags struct {
	taskFile      string
	workspaceFile string
	port          int
	metadataPort  int
}

func parseFlags(args []string) (flags, error) {
	var f flags
	fs := flag.NewFlagSet("ax-runner", flag.ContinueOnError)
	fs.StringVar(&f.taskFile, "task-file", "", "Read the Task YAML from this file instead of AX_TASK_YAML")
	fs.StringVar(&f.workspaceFile, "workspace-file", "", "Read the Workspace YAML from this file instead of AX_WORKSPACE_YAML")
	fs.IntVar(&f.port, "port", runner.DefaultPort, "Port for the probe and guest server")
	fs.IntVar(&f.metadataPort, "metadata-port", runner.DefaultMetadataPort, "Loopback-only port for the metadata endpoints")
	return f, fs.Parse(args)
}

// buildConfig loads the specs into a runner.Config. Zero ports are passed
// through; runner.Run applies its defaults.
func buildConfig(f flags) (runner.Config, error) {
	var ws v1alpha1.Workspace
	if err := runner.LoadSpec(f.workspaceFile, "AX_WORKSPACE_YAML", &ws); err != nil {
		return runner.Config{}, err
	}
	var task v1alpha1.Task
	if err := runner.LoadSpec(f.taskFile, "AX_TASK_YAML", &task); err != nil {
		return runner.Config{}, err
	}

	cfg := runner.Config{
		Port:          f.port,
		MetadataPort:  f.metadataPort,
		OnCommandExit: onCommandExit,
		PrepareTask:   prepareTask,
	}
	// As upstream: without a Task the runner waits for ax-server's push.
	if task.GetMetadata() == nil && f.taskFile == "" && os.Getenv("AX_TASK_YAML") == "" {
		cfg.AwaitPush = true
	} else {
		cfg.Task = &task
	}
	if ws.GetMetadata() != nil {
		cfg.Workspace = &ws
	}
	// The runner passes its environment to the agent server, and the Task
	// YAML carries spec.env (the agent server password).
	_ = os.Unsetenv("AX_TASK_YAML")
	return cfg, nil
}

// prepareTask points a Task with neither commands nor a goal at the agent
// server. A goal without commands keeps upstream's launcher lookup.
func prepareTask(task *v1alpha1.Task, _ *v1alpha1.Workspace) (*v1alpha1.Task, error) {
	if len(task.GetSpec().GetCommands()) > 0 || task.GetSpec().GetGoal().GetText() != "" {
		return task, nil
	}
	if task.Spec == nil {
		task.Spec = &v1alpha1.TaskSpec{}
	}
	task.Spec.Commands = []string{defaultAgentServer}
	return task, nil
}

// onCommandExit only logs. Exiting would not help: Substrate reports a crash
// only when the whole sandbox dies, so the task would stay WORKING without
// its probe port. The runner keeps the sandbox up and inspectable instead.
func onCommandExit(e runner.CommandExit) {
	if e.Err != nil {
		slog.Error("agent server exited", "pid", e.Pid, "exitCode", e.ExitCode, "error", e.Err)
		return
	}
	slog.Info("agent server exited", "pid", e.Pid, "exitCode", e.ExitCode)
}

func fatal(err error) {
	slog.Error("task runner failed", "error", err)
	os.Exit(1)
}
