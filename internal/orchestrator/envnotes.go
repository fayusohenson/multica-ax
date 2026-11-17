package orchestrator

import (
	"strings"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
)

// BuildEnvNotes returns the run-prompt paragraph that makes the actor's
// out-of-the-box tooling discoverable: the image's baked toolchain, the
// network preset, and the Multica API callback path. Without it the tooling
// exists but no one finds it. Issue and squad runs get the notes (both act
// on an issue the CLI can update); chat runs get none (there is no issue to
// act on). An empty result contributes no prompt block.
func BuildEnvNotes(p config.Profile, kind string) string {
	if kind != multicaclient.KindIssue && kind != multicaclient.KindSquad {
		return ""
	}
	var b strings.Builder
	b.WriteString("Sandbox notes: the workspace has git, gh, the multica CLI, and Node.js, Python and Go preinstalled (additional tool versions: `mise use <tool>@<version>`).")
	switch strings.ToLower(strings.TrimSpace(p.NetworkProfile)) {
	case "", config.NetworkProfileDeveloper:
		b.WriteString(" Package registries (npm, PyPI, Go proxy, crates.io, RubyGems), the Debian repositories and GitHub are reachable.")
	case config.NetworkProfileLocked:
		// Credential-rules-only egress: registries are not reachable, so
		// the notes must not promise them.
	}
	b.WriteString(" You may call the Multica API with the multica CLI to comment on this issue or update its status; your Multica credentials are injected automatically, so never ask for a token.")
	return b.String()
}

// taskTurnPrompt composes the prompt for a turn that starts or retries a
// task: the composed task content plus the environment-notes block. Both
// HandleTask and the crash-retry path go through this, so a replayed turn
// carries the same context as the original submission.
func (o *Orchestrator) taskTurnPrompt(profile config.Profile, task multicaclient.Task) string {
	prompt := multicaclient.ComposePrompt(task)
	if notes := BuildEnvNotes(profile, task.Kind); notes != "" {
		prompt += "\n\n" + notes
	}
	return prompt
}

// liveProfile resolves a named profile from the live config, for paths that
// hold a run rather than a claim (crash recovery). A name that no longer
// resolves returns the zero profile: the notes degrade to the toolchain line
// instead of failing a recovery.
func (o *Orchestrator) liveProfile(name string) config.Profile {
	live := o.Cfg
	if reloaded := o.liveCfg.Load(); reloaded != nil {
		live = *reloaded
	}
	return live.Profiles[name]
}
