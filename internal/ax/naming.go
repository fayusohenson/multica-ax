package ax

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/fayusohenson/multica-ax/internal/identity"
)

// maxNameLength is the RFC 1123 label limit AX enforces on names and
// atespaces.
const maxNameLength = 63

// labelRegexp is the lowercase RFC 1123 label pattern ax-server validates
// metadata.name and metadata.atespace against.
var labelRegexp = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// ValidateName reports whether name is a valid AX resource name (a
// lowercase RFC 1123 label). It applies to task names, gateway names and
// atespaces alike.
func ValidateName(name string) error {
	switch {
	case name == "":
		return errors.New("must not be empty")
	case len(name) > maxNameLength || !labelRegexp.MatchString(name):
		return fmt.Errorf("must be a lowercase RFC 1123 label: at most %d lowercase alphanumeric characters or '-', starting and ending with an alphanumeric character", maxNameLength)
	}
	return nil
}

// TaskNamePrefix is the prefix TaskName gives every task of runtime. An
// over-long name keeps it as long as the runtime is short, as a RuntimeKey is.
func TaskNamePrefix(runtime string) string { return "multica-" + runtime + "-" }

// TaskName derives the deterministic Task name
// "multica-<runtime>-<entityType>-<entityID>". Invalid input is rejected
// rather than sanitized, since normalizing could map two entities onto one
// task. An over-long name is truncated and suffixed with a hash of the full
// name so distinct inputs stay distinct.
func TaskName(runtime, entityType, entityID string) (string, error) {
	if runtime == "" || entityType == "" || entityID == "" {
		return "", errors.New("ax: task name needs a non-empty runtime, entity type and entity ID")
	}
	name := TaskNamePrefix(runtime) + entityType + "-" + entityID
	if !labelRegexp.MatchString(runtime) || !labelRegexp.MatchString(entityType) || !labelRegexp.MatchString(entityID) {
		return "", fmt.Errorf("ax: task name %q must consist of lowercase alphanumeric characters or '-', with no fragment starting or ending with '-'", name)
	}
	if len(name) <= maxNameLength {
		return name, nil
	}
	return identity.ShortName(name, identity.HashSuffix(name), maxNameLength, "-"), nil
}
