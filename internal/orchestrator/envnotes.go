package orchestrator

import (
	"strings"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// envNotes returns the prompt paragraph that makes the sandbox tooling, the
// network preset and the Multica CLI discoverable. Chat and quick-create runs
// get none.
func envNotes(p config.Profile, kind string) string {
	switch kind {
	case multicaclient.KindIssue, multicaclient.KindSquad, multicaclient.KindAutopilot, multicaclient.KindDoc:
	default:
		return ""
	}
	var b strings.Builder
	b.WriteString("Sandbox notes: the workspace has git, gh, the multica CLI, and Node.js, Python and Go preinstalled (additional tool versions: `mise use <tool>@<version>`).")
	switch strings.ToLower(strings.TrimSpace(p.NetworkProfile)) {
	case "", config.NetworkProfileDeveloper:
		b.WriteString(" Package registries (npm, PyPI, Go proxy, crates.io, RubyGems), the Debian repositories and GitHub are reachable.")
	case config.NetworkProfileLocked:
		// Registries are unreachable, so promise none.
	}
	if kind == multicaclient.KindAutopilot || kind == multicaclient.KindDoc {
		b.WriteString(" Your Multica credentials are injected automatically for the multica CLI, so never ask for a token.")
	} else {
		b.WriteString(" You may call the Multica API with the multica CLI to comment on this issue or update its status; your Multica credentials are injected automatically, so never ask for a token.")
	}
	return b.String()
}

// taskTurnPrompt composes a task turn's prompt. HandleTask and the crash
// retry share it so a retried turn carries the same context.
func (o *Orchestrator) taskTurnPrompt(profile config.Profile, task multicaclient.Task) string {
	prompt := multicaclient.ComposePrompt(task)
	if notes := envNotes(profile, task.Kind); notes != "" {
		prompt += "\n\n" + notes
	}
	return prompt
}
