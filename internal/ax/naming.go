package ax

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// maxNameLength is the RFC 1123 label limit AX enforces on names and
// atespaces.
const maxNameLength = 63

// nameHashLen is how many sha256 hex characters suffix a shortened name.
const nameHashLen = 8

// labelRegexp is the lowercase RFC 1123 label pattern ax-server validates
// metadata.name and metadata.atespace against.
var labelRegexp = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// ValidateTaskName reports whether name is a valid AX resource name (a
// lowercase RFC 1123 label). It applies to task names, gateway names and
// atespaces alike.
func ValidateTaskName(name string) error {
	switch {
	case name == "":
		return errors.New("must not be empty")
	case len(name) > maxNameLength || !labelRegexp.MatchString(name):
		return fmt.Errorf("must be a lowercase RFC 1123 label: at most %d lowercase alphanumeric characters or '-', starting and ending with an alphanumeric character", maxNameLength)
	}
	return nil
}

// RuntimeKey is the task-name fragment of one registered runtime. Multica
// keys runtimes on the workspace, the bridge name (through the daemon ID) and
// the provider, so two runtimes sharing an atespace never share a task, its
// gateway or its token Secret.
func RuntimeKey(workspaceID, bridgeName, provider string) string {
	sum := sha256.Sum256([]byte(workspaceID + "\n" + bridgeName + "\n" + provider))
	return hex.EncodeToString(sum[:])[:nameHashLen]
}

// TaskName derives the deterministic Task name
// "multica-<runtime>-<entityType>-<entityID>". Invalid input is rejected
// rather than sanitized, since normalizing could map two entities onto one
// task. An over-long name is truncated and suffixed with a hash of the full
// name so distinct inputs stay distinct.
func TaskName(runtime, entityType, entityID string) (string, error) {
	if runtime == "" || entityType == "" || entityID == "" {
		return "", errors.New("ax: task name needs a non-empty runtime, entity type and entity ID")
	}
	name := "multica-" + runtime + "-" + entityType + "-" + entityID
	if !labelRegexp.MatchString(runtime) || !labelRegexp.MatchString(entityType) || !labelRegexp.MatchString(entityID) {
		return "", fmt.Errorf("ax: task name %q must consist of lowercase alphanumeric characters or '-', with no fragment starting or ending with '-'", name)
	}
	if len(name) <= maxNameLength {
		return name, nil
	}
	sum := sha256.Sum256([]byte(name))
	base := strings.TrimRight(name[:maxNameLength-nameHashLen-1], "-")
	return base + "-" + hex.EncodeToString(sum[:])[:nameHashLen], nil
}
