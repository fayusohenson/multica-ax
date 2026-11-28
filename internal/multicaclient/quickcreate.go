package multicaclient

import (
	"fmt"
	"regexp"
	"time"
)

var (
	uuidRe = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	// Multica issue prefixes are 1-10 of A-Z0-9.
	identifierRe = regexp.MustCompile(`^[A-Z0-9]{1,10}-[0-9]+$`)
)

// validateQuickCreate rejects claim fields the quick-create prompt
// interpolates unless they have Multica's own formats.
func validateQuickCreate(t Task) error {
	for name, id := range map[string]string{"agent_id": t.AgentID, "workspace_id": t.WorkspaceID} {
		if !uuidRe.MatchString(id) {
			return fmt.Errorf("quick-create %s %q is not a UUID", name, id)
		}
	}
	for name, id := range map[string]string{"project_id": t.ProjectID, "parent_issue_id": t.ParentIssueID, "squad_id": t.SquadID} {
		if id != "" && !uuidRe.MatchString(id) {
			return fmt.Errorf("quick-create %s %q is not a UUID", name, id)
		}
	}
	switch t.QuickCreatePriority {
	case "", "urgent", "high", "medium", "low":
	default:
		return fmt.Errorf("quick-create priority %q is not urgent, high, medium or low", t.QuickCreatePriority)
	}
	if d := t.QuickCreateDueDate; d != "" {
		if _, err := time.Parse(time.DateOnly, d); err != nil {
			return fmt.Errorf("quick-create due date %q is not YYYY-MM-DD", d)
		}
	}
	if id := t.ParentIssueIdentifier; id != "" && !identifierRe.MatchString(id) {
		return fmt.Errorf("quick-create parent issue identifier %q is malformed", id)
	}
	return nil
}

// IsUUID reports whether s is a UUID.
func IsUUID(s string) bool { return uuidRe.MatchString(s) }

// IsIssueIdentifier reports whether s is a well-formed issue identifier such as MUL-42.
func IsIssueIdentifier(s string) bool { return identifierRe.MatchString(s) }
