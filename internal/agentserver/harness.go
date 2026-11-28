package agentserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"syscall"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

// Turn is a prompt to run.
type Turn struct {
	SessionID string
	// State is what the harness returned for the previous turn; empty on the
	// first turn of a session.
	State   string
	Prompt  string
	Agent   string
	Workdir string
	Config  agentapi.RunConfig
	// SkillDirs hold one subdirectory with a SKILL.md per skill, highest
	// precedence first; a directory may not exist.
	SkillDirs []string
	// SkillsRevision changes whenever the session's skill files do.
	SkillsRevision string
}

// Harness runs turns of one agent CLI.
type Harness interface {
	// Check reports why the harness could not run cfg, so a bad config fails
	// when it is set rather than on the next turn.
	Check(cfg agentapi.RunConfig) error
	// Run executes t, emitting events as they happen, and returns the state
	// to pass to the next turn. It must return promptly once ctx is
	// cancelled. The server adds the terminal event when Run emits none.
	Run(ctx context.Context, t Turn, emit func(agentapi.Event)) (state string, err error)
}

// SignalGroup signals every process in p's group. A group that is already
// gone reports os.ErrProcessDone, which exec.Cmd.Cancel tolerates.
func SignalGroup(p *os.Process, sig syscall.Signal) error {
	if p == nil {
		return os.ErrProcessDone
	}
	err := syscall.Kill(-p.Pid, sig)
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}

// CompactJSON falls back to the trimmed input when raw is not valid JSON.
func CompactJSON(raw json.RawMessage) string {
	var buf bytes.Buffer
	if json.Compact(&buf, raw) != nil {
		return strings.TrimSpace(string(raw))
	}
	return buf.String()
}
