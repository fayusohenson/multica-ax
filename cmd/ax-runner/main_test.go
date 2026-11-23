package main

import (
	"os"
	"testing"

	"github.com/google/ax/runner"
	"github.com/stretchr/testify/require"
)

const taskYAML = `apiVersion: ate.dev/v1alpha1
kind: Task
metadata:
  name: task-1
spec:
  commands:
  - /usr/local/bin/opencode-thing
  env:
  - name: MULTICA_AGENT_SERVER_PASSWORD
    value: pw
`

func TestParseFlags(t *testing.T) {
	f, err := parseFlags(nil)
	require.NoError(t, err)
	require.Equal(t, flags{port: runner.DefaultPort, metadataPort: runner.DefaultMetadataPort}, f)

	f, err = parseFlags([]string{
		"--task-file", "task.yaml", "--workspace-file", "ws.yaml",
		"--port", "8080", "--metadata-port", "9999",
	})
	require.NoError(t, err)
	require.Equal(t, flags{taskFile: "task.yaml", workspaceFile: "ws.yaml", port: 8080, metadataPort: 9999}, f)
}

func TestBuildConfig(t *testing.T) {
	t.Setenv("AX_TASK_YAML", taskYAML)
	cfg, err := buildConfig(flags{port: 8080, metadataPort: 9999})
	require.NoError(t, err)
	require.Equal(t, "task-1", cfg.Task.GetMetadata().GetName())
	require.Equal(t, []string{"/usr/local/bin/opencode-thing"}, cfg.Task.GetSpec().GetCommands())
	require.Equal(t, "pw", cfg.Task.GetSpec().GetEnv()[0].GetValue())
	_, inherited := os.LookupEnv("AX_TASK_YAML")
	require.False(t, inherited, "children must not inherit the Task YAML")
	require.Nil(t, cfg.Workspace)
	require.Equal(t, 8080, cfg.Port)
	require.Equal(t, 9999, cfg.MetadataPort)

	t.Setenv("AX_WORKSPACE_YAML", "apiVersion: ate.dev/v1alpha1\nkind: Workspace\nmetadata:\n  name: ws-1\n")
	cfg, err = buildConfig(flags{})
	require.NoError(t, err)
	require.Equal(t, "ws-1", cfg.Workspace.GetMetadata().GetName())
	require.Zero(t, cfg.Port, "zero ports are left for runner.Run to default")
	require.Zero(t, cfg.MetadataPort)
}

func TestPrepareTask(t *testing.T) {
	for _, tc := range []struct {
		name, task string
		want       []string
	}{
		{"explicit commands kept", taskYAML, []string{"/usr/local/bin/opencode-thing"}},
		{"no commands or goal", "apiVersion: ate.dev/v1alpha1\nkind: Task\nmetadata:\n  name: task-1\n", []string{defaultAgentServer}},
		// A goal without commands takes upstream's launcher path.
		{"goal without commands", "apiVersion: ate.dev/v1alpha1\nkind: Task\nmetadata:\n  name: task-1\nspec:\n  goal:\n    text: do the thing\n", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AX_TASK_YAML", tc.task)
			cfg, err := buildConfig(flags{})
			require.NoError(t, err)
			got, err := cfg.PrepareTask(cfg.Task, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.GetSpec().GetCommands())
		})
	}
}

func TestBuildConfigAwaitsPushWithoutATask(t *testing.T) {
	t.Setenv("AX_TASK_YAML", "")
	cfg, err := buildConfig(flags{})
	require.NoError(t, err)
	require.True(t, cfg.AwaitPush, "ax-server pushes the task to the probe port")
	require.Nil(t, cfg.Task)
	require.NotNil(t, cfg.PrepareTask, "a pushed task gets the default command too")

	t.Setenv("AX_TASK_YAML", taskYAML)
	cfg, err = buildConfig(flags{})
	require.NoError(t, err)
	require.False(t, cfg.AwaitPush)
}

func TestBuildConfigInvalidYAML(t *testing.T) {
	for _, env := range []string{"AX_TASK_YAML", "AX_WORKSPACE_YAML"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, "{not: [valid")
			_, err := buildConfig(flags{})
			require.Error(t, err)
		})
	}
}
