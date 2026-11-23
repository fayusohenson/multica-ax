package ax

import (
	"strings"
	"testing"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"
)

func task(metaName, atespace string, mutate ...func(*v1alpha1.Task)) *v1alpha1.Task {
	tk := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: metaName, Atespace: atespace},
		Spec: &v1alpha1.TaskSpec{
			Commands: []string{"/usr/local/bin/multica-agent-server"},
			Env:      []*v1alpha1.EnvVar{{Name: "MULTICA_AGENT_SERVER_PASSWORD", Value: "hunter2"}},
		},
	}
	if len(mutate) > 0 {
		mutate[0](tk)
	}
	return tk
}

func TestValidateTaskSpec(t *testing.T) {
	t.Run("happy path", func(t *testing.T) {
		cfg, err := structpb.NewStruct(map[string]any{"model": "opencode"})
		require.NoError(t, err)
		tk := task("multica-issue-42", "default", func(t *v1alpha1.Task) { t.Spec.Config = cfg })
		require.NoError(t, ValidateTaskSpec(tk))
	})

	rejections := []struct {
		name    string
		task    *v1alpha1.Task
		wantErr string
	}{
		{
			name:    "empty commands",
			task:    task("t", "ns", func(t *v1alpha1.Task) { t.Spec.Commands = nil }),
			wantErr: "spec.commands: required: the bridge always sets an explicit command",
		},
		{
			name:    "empty command element",
			task:    task("t", "ns", func(t *v1alpha1.Task) { t.Spec.Commands = []string{"/bin/sh", ""} }),
			wantErr: "spec.commands[1]: must not be empty",
		},
		{
			name: "env value over 32 KiB",
			task: task("t", "ns", func(t *v1alpha1.Task) {
				t.Spec.Env = []*v1alpha1.EnvVar{{Name: "BIG", Value: strings.Repeat("a", maxEnvValueSize+1)}}
			}),
			wantErr: "spec.env[0].value (BIG): 32769 bytes exceeds the limit of 32768 bytes",
		},
		{
			name: "config over 16 KiB as JSON",
			task: task("t", "ns", func(tk *v1alpha1.Task) {
				cfg, err := structpb.NewStruct(map[string]any{"pad": strings.Repeat("a", maxTaskConfigSize)})
				require.NoError(t, err)
				tk.Spec.Config = cfg
			}),
			wantErr: "spec.config: ",
		},
		{
			name: "whole task over 31 KiB",
			task: task("t", "ns", func(t *v1alpha1.Task) {
				for i := range 8 {
					t.Spec.Env = append(t.Spec.Env, &v1alpha1.EnvVar{
						Name:  "PAD_" + string(rune('A'+i)),
						Value: strings.Repeat("a", 4<<10),
					})
				}
			}),
			wantErr: "task: encoded launch configuration is ",
		},
		{
			name: "max-size env value overflows the whole-task limit",
			task: task("t", "ns", func(t *v1alpha1.Task) {
				t.Spec.Env = []*v1alpha1.EnvVar{{Name: "AT_LIMIT", Value: strings.Repeat("a", maxEnvValueSize)}}
			}),
			wantErr: "task: encoded launch configuration is ",
		},
		{
			name:    "invalid metadata name",
			task:    task("Multica", "ns"),
			wantErr: "metadata.name: invalid value",
		},
		{
			name:    "invalid metadata atespace",
			task:    task("t", "default/x"),
			wantErr: "metadata.atespace: invalid value",
		},
	}
	for _, tc := range rejections {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateTaskSpec(tc.task)
			require.Error(t, err)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}

	t.Run("30 KiB task fits", func(t *testing.T) {
		tk := task("t", "ns", func(tk *v1alpha1.Task) {
			tk.Spec.Env = []*v1alpha1.EnvVar{{Name: "LARGE", Value: strings.Repeat("a", 30<<10)}}
		})
		require.NoError(t, ValidateTaskSpec(tk))
	})
}
