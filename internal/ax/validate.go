package ax

import (
	"errors"
	"fmt"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// AX's documented task size limits.
const (
	maxEnvValueSize   = 32 << 10
	maxTaskConfigSize = 16 << 10
	// maxTaskYAMLSize caps the task as encoded into the runner's AX_TASK_YAML
	// env var, leaving 1 KiB for fields the control plane fills in later.
	maxTaskYAMLSize = maxEnvValueSize - 1<<10
)

// ValidateTaskSpec reports the first problem that would make ax-server reject
// the task, plus the bridge's own rule that an explicit command is always set.
func ValidateTaskSpec(t *v1alpha1.Task) error {
	if err := validateObjectMeta(t.GetMetadata()); err != nil {
		return err
	}
	if len(t.GetSpec().GetCommands()) == 0 {
		return errors.New("spec.commands: required: the bridge always sets an explicit command")
	}
	for i, cmd := range t.GetSpec().GetCommands() {
		if cmd == "" {
			return fmt.Errorf("spec.commands[%d]: must not be empty", i)
		}
	}
	for i, env := range t.GetSpec().GetEnv() {
		if len(env.GetValue()) > maxEnvValueSize {
			return fmt.Errorf("spec.env[%d].value (%s): %d bytes exceeds the limit of %d bytes", i, env.GetName(), len(env.GetValue()), maxEnvValueSize)
		}
	}
	if err := validateTaskConfig(t.GetSpec().GetConfig()); err != nil {
		return err
	}
	return validateTaskSize(t)
}

// validateObjectMeta checks the name and, when set, the atespace (the server
// defaults an empty one).
func validateObjectMeta(meta *v1alpha1.ObjectMeta) error {
	if err := ValidateTaskName(meta.GetName()); err != nil {
		return fmt.Errorf("metadata.name: invalid value %q: %w", meta.GetName(), err)
	}
	if atespace := meta.GetAtespace(); atespace != "" {
		if err := ValidateTaskName(atespace); err != nil {
			return fmt.Errorf("metadata.atespace: invalid value %q: %w", atespace, err)
		}
	}
	return nil
}

func validateTaskConfig(config *structpb.Struct) error {
	if config == nil {
		return nil
	}
	data, err := protojson.Marshal(config)
	if err != nil {
		return fmt.Errorf("spec.config: %w", err)
	}
	if len(data) > maxTaskConfigSize {
		return fmt.Errorf("spec.config: %d bytes exceeds the limit of %d bytes", len(data), maxTaskConfigSize)
	}
	return nil
}

// validateTaskSize bounds the task's encoded launch configuration. AX measures
// the YAML encoding; JSON is used here because it is never smaller, so the
// check is conservative.
func validateTaskSize(t *v1alpha1.Task) error {
	launch := proto.Clone(t).(*v1alpha1.Task)
	launch.Status = nil
	data, err := protojson.Marshal(launch)
	if err != nil {
		return fmt.Errorf("encoding task: %w", err)
	}
	if len(data) > maxTaskYAMLSize {
		return fmt.Errorf("task: encoded launch configuration is %d bytes, which exceeds the limit of %d bytes", len(data), maxTaskYAMLSize)
	}
	return nil
}
