// Package orchestrator drives one Multica run from claim to completion. This
// file implements per-run agent materialization: the claimed agent's skills
// and MCP servers are written into the actor workspace and pointed at
// through the bridge's owned keys of <workdir>/opencode.json. OpenCode
// watches its config files and hot-reloads, so a written skill set or MCP
// server takes effect without a server restart.
//
// Actors are reused across runs (per issue/chat session), and different runs
// may claim different agents, so the owned keys are REWRITTEN every run — a
// previous agent's skills and MCP servers must never survive into the next
// agent's turn. Skill directories rotate between two fixed names because the
// OpenCode fs API has no delete: stale directories stay on disk but are not
// scanned once the config points elsewhere.
package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
)

const (
	// agentConfigPath is the bridge's owned OpenCode project config file,
	// relative to the actor workspace.
	agentConfigPath = "opencode.json"
	// bakedSkillsDir is the image-baked skills directory the base actor
	// image carries (/opt/multica/skills/<name>/SKILL.md): multica CLI and
	// sandbox-environment usage notes. Listed after the rotating per-run
	// directory so a workspace skill wins a name collision — the run's
	// agent-configured skills are the more specific source.
	bakedSkillsDir = "/opt/multica/skills"
	// skillsDirPrefix names the two rotating skill directories (relative to
	// the workspace). The manifest inside each lists the skill names of the
	// last run that used it.
	skillsDirPrefix = ".multica-skills-"
	// skillsManifestName lists the skill directory names the last run wrote.
	skillsManifestName = ".multica-manifest.json"
	// maxSkillBundleBytes bounds one skill bundle download.
	maxSkillBundleBytes = 20 << 20
)

// materializeAgentConfig writes the claimed agent's skills and MCP servers
// into the actor workspace and updates the owned config keys. It returns the
// notices to surface in the run prompt (dropped MCP servers, skipped
// bundles) and an error when materialization itself failed.
func (o *Orchestrator) materializeAgentConfig(ctx context.Context, task multicaclient.Task, sess provider.Session, p config.Profile) (notices []string, err error) {
	// Config update: read the current project config (absent on a fresh
	// actor), replace only the owned keys, write back. Other keys — which
	// the agent itself may have written — are preserved.
	current := map[string]any{}
	data, err := sess.FileContent(ctx, agentConfigPath)
	switch {
	case err == nil:
		if err := json.Unmarshal(data, &current); err != nil {
			// An unreadable previous config is replaced wholesale: the file
			// is bridge-owned and a torn write from a previous run must not
			// wedge every future run.
			o.logger.Warn("actor opencode.json is not valid JSON; replacing", "actor", taskRunActor(task), "error", err)
			current = map[string]any{}
		}
	case errors.Is(err, provider.ErrFileUnavailable):
		// Fresh workspace: no config yet.
	default:
		return nil, fmt.Errorf("orchestrator: read actor config: %w", err)
	}

	servers, mcpNotices, err := agentMCPServers(task.AgentMCPConfig, p)
	if err != nil {
		return nil, err
	}
	notices = append(notices, mcpNotices...)

	// Operator-declared MCP servers (profile mcp_servers) overlay the
	// agent-configured ones: on a name collision the operator entry wins,
	// because the operator owns the trusted tool surface. They are written
	// unconditionally — no allowlist filter applies; declaring a server here
	// IS the allowlisting.
	for _, name := range slices.Sorted(maps.Keys(p.MCPServers)) {
		entry, err := json.Marshal(mcpServer{Type: "remote", URL: strings.TrimSpace(p.MCPServers[name].URL)})
		if err != nil {
			return nil, fmt.Errorf("orchestrator: encode operator mcp server %q: %w", name, err)
		}
		servers[name] = entry
	}
	// A credentialed host's entries carry a placeholder header instead of
	// real credential material: the gateway discards the placeholder and
	// injects the Secret's value in flight (the model provider's apiKey
	// pattern). Hosts covered by mcp_share_model_host need none — OpenCode's
	// provider config already sends a valid Authorization shape there.
	injectMCPPlaceholders(servers, p)
	current["mcp"] = servers

	// The operator's per-profile OpenCode config fragment merges first, so
	// the bridge-owned keys below win over it by write order. Top-level
	// REPLACE, no deep merge: an operator setting `permissions` replaces any
	// prior value wholesale — the predictable behavior for policy-shaped
	// fragments. Keys the agent itself wrote survive except those the
	// fragment overrides. Decode failure is defensive (config validation
	// guarantees a valid object): warn and skip rather than wedge
	// materialization. Iterating keys in sorted order keeps the merged
	// output deterministic.
	if len(p.AgentConfig) > 0 {
		var fragment map[string]json.RawMessage
		if err := json.Unmarshal(p.AgentConfig, &fragment); err != nil || fragment == nil {
			o.logger.Warn("profile agent_config is not a JSON object; skipping the merge",
				"actor", taskRunActor(task), "error", err)
		} else {
			for _, key := range slices.Sorted(maps.Keys(fragment)) {
				var value any
				if err := json.Unmarshal(fragment[key], &value); err != nil {
					o.logger.Warn("profile agent_config key is not valid JSON; skipping it",
						"actor", taskRunActor(task), "key", key, "error", err)
					continue
				}
				current[key] = value
			}
		}
	}

	skillDir, skillNotices, err := o.materializeSkills(ctx, task, sess)
	if err != nil {
		return nil, err
	}
	notices = append(notices, skillNotices...)
	current["skills"] = []string{skillDir, bakedSkillsDir}

	encoded, err := json.Marshal(current)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: encode actor config: %w", err)
	}
	if err := sess.WriteFile(ctx, agentConfigPath, encoded); err != nil {
		return nil, fmt.Errorf("orchestrator: write actor config: %w", err)
	}
	return notices, nil
}

// materializeSkills resolves and writes the claim's skill bundles into the
// rotating skill directory and refreshes the manifest. Inline bundles are
// written as-is; hash-only refs are downloaded (one request per ref, bounded
// per bundle).
func (o *Orchestrator) materializeSkills(ctx context.Context, task multicaclient.Task, sess provider.Session) (skillDir string, notices []string, err error) {
	skills := slices.Clone(task.AgentSkills)
	for _, ref := range task.AgentSkillRefs {
		rctx, cancel := context.WithTimeout(ctx, skillBundleTimeout(ref.SizeBytes))
		bundle, resolveErr := o.Multica.ResolveSkillBundle(rctx, task, ref)
		cancel()
		if resolveErr != nil {
			notices = append(notices, fmt.Sprintf("skill %q skipped: %v", ref.Name, resolveErr))
			continue
		}
		if bundle.Source != ref.Source || bundle.ID != ref.ID {
			return "", nil, fmt.Errorf("orchestrator: resolve skill bundle returned skill %q (source %s), requested %q (source %s)",
				bundle.ID, bundle.Source, ref.ID, ref.Source)
		}
		skills = append(skills, bundle)
	}

	skillDir = skillsDirPrefix + skillSideFor(task.RunID)
	dir := skillDir

	// Neutralize the skills the previous run left in THIS directory (the
	// other side is already unscanned): their SKILL.md files are emptied, so
	// OpenCode's parser skips them. The manifest lists those names. A missing
	// manifest means nothing was written into this directory yet (fresh
	// workspace); anything else is logged, not swallowed — a silent
	// neutralization failure would resurface the previous agent's skills in
	// this run with no trace.
	manifestData, readErr := sess.FileContent(ctx, path.Join(dir, skillsManifestName))
	switch {
	case readErr == nil:
	case errors.Is(readErr, provider.ErrFileUnavailable):
		// Fresh workspace: this side was never written.
	default:
		o.logger.Warn("cannot read the skill manifest; previous skills in the directory may resurface",
			"dir", dir, "error", readErr)
	}
	if readErr == nil {
		var manifest struct {
			Skills []string `json:"skills"`
		}
		if err := json.Unmarshal(manifestData, &manifest); err != nil {
			o.logger.Warn("the skill manifest is unreadable; previous skills in the directory may resurface",
				"dir", dir, "error", err)
		}
		for _, name := range manifest.Skills {
			if err := sess.WriteFile(ctx, path.Join(dir, name, "SKILL.md"), nil); err != nil {
				o.logger.Warn("failed to neutralize a stale skill; it may resurface in this run",
					"dir", dir, "skill", name, "error", err)
			}
		}
	}

	written := make([]string, 0, len(skills))
	for _, skill := range skills {
		name, ok := sanitizeSkillName(skill.Name)
		if !ok {
			notices = append(notices, fmt.Sprintf("skill %q skipped: unusable name", skill.Name))
			continue
		}
		content := []byte(skill.Content)
		if len(content) > maxSkillBundleBytes {
			notices = append(notices, fmt.Sprintf("skill %q skipped: bundle too large", skill.Name))
			continue
		}
		if err := sess.WriteFile(ctx, path.Join(dir, name, "SKILL.md"), content); err != nil {
			return "", nil, fmt.Errorf("orchestrator: write skill %q: %w", name, err)
		}
		for _, file := range skill.Files {
			filePath, ok := sanitizeSkillFilePath(file.Path)
			if !ok {
				notices = append(notices, fmt.Sprintf("skill %q file %q skipped: unsafe path", name, file.Path))
				continue
			}
			if file.SHA256 != "" {
				if sum := sha256.Sum256([]byte(file.Content)); hex.EncodeToString(sum[:]) != strings.ToLower(file.SHA256) {
					notices = append(notices, fmt.Sprintf("skill %q file %q skipped: digest mismatch", name, file.Path))
					continue
				}
			}
			if err := sess.WriteFile(ctx, path.Join(dir, name, filePath), []byte(file.Content)); err != nil {
				return "", nil, fmt.Errorf("orchestrator: write skill %q file %q: %w", name, file.Path, err)
			}
		}
		written = append(written, name)
	}

	manifest, err := json.Marshal(map[string]any{"skills": written})
	if err != nil {
		return "", nil, fmt.Errorf("orchestrator: encode skill manifest: %w", err)
	}
	if err := sess.WriteFile(ctx, path.Join(dir, skillsManifestName), manifest); err != nil {
		return "", nil, fmt.Errorf("orchestrator: write skill manifest: %w", err)
	}
	return skillDir, notices, nil
}

// skillBundleTimeout scales the download deadline to the declared size,
// mirroring the reference daemon's resolve budget: 10 seconds plus one
// second per megabyte, capped at two minutes.
func skillBundleTimeout(sizeBytes int64) time.Duration {
	seconds := int64(10)
	if sizeBytes > 0 {
		seconds += sizeBytes / (1 << 20)
	}
	if seconds > 120 {
		seconds = 120
	}
	return time.Duration(seconds) * time.Second
}

// skillSideFor picks the rotating skill directory for a run: the parity of
// the run ID's hash. Two consecutive runs therefore use different sides, so
// the previous run's files stop being scanned.
func skillSideFor(runID string) string {
	sum := sha256.Sum256([]byte(runID))
	if sum[0]&1 == 1 {
		return "b"
	}
	return "a"
}

var unsafePath = regexp.MustCompile(`[^a-zA-Z0-9._/-]`)

// sanitizeSkillName reduces a skill name to a single safe path segment.
// Spaces become dashes (skill names are free-form in Multica); everything
// outside [a-z0-9-] is rejected rather than sanitized away.
func sanitizeSkillName(name string) (string, bool) {
	name = strings.ToLower(strings.TrimSpace(name))
	name = strings.ReplaceAll(name, " ", "-")
	if name == "" || len(name) > 64 || unsafePath.MatchString(name) ||
		strings.ContainsAny(name, "/\\") || strings.Contains(name, "..") || strings.HasPrefix(name, ".") {
		return "", false
	}
	return name, true
}

// sanitizeSkillFilePath reduces a bundle file path to a safe relative path
// inside the skill directory. Directory structure is preserved; everything
// outside [a-z0-9._/-] is rejected rather than sanitized.
func sanitizeSkillFilePath(p string) (string, bool) {
	p = strings.TrimPrefix(p, "./")
	if p == "" || strings.HasPrefix(p, "/") || len(p) > 256 {
		return "", false
	}
	clean := path.Clean(p)
	if clean == "." || strings.HasPrefix(clean, "..") || unsafePath.MatchString(clean) {
		return "", false
	}
	return clean, true
}

// taskRunActor returns the actor name a task maps to, for logging only.
func taskRunActor(task multicaclient.Task) string {
	switch task.Kind {
	case multicaclient.KindChat:
		return "chat-" + task.ChatSessionID
	case multicaclient.KindSquad:
		return "squad-" + task.TaskID
	default:
		return "issue-" + task.IssueID
	}
}
