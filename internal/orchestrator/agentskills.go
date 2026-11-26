package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// Per-run agent materialization. Tasks are reused across runs that may claim
// different agents, so the agent's skills and MCP servers are applied before
// every run; the harness writes them into its native config. The file API
// has no delete, so skill directories rotate between two names and the
// inactive one is simply not listed.
const (
	// bakedSkillsDir holds the image's built-in skills. It is listed after the
	// per-run directory so the agent's own skills win a name collision.
	bakedSkillsDir      = "/opt/multica/skills"
	skillsDirPrefix     = ".multica-skills-"
	skillsManifestName  = ".multica-manifest.json"
	maxSkillBundleBytes = 20 << 20
)

// materializeAgentConfig writes the claimed agent's skills into the
// workspace and applies its MCP servers, skills, the profile's agent_config
// and the claim's thinking level and, on Codex, service tier to the
// session. It returns notices for dropped servers and
// skipped skills.
func (o *Orchestrator) materializeAgentConfig(ctx context.Context, task multicaclient.Task, sess provider.Session, p config.Profile) ([]string, error) {
	servers, notices, err := agentMCPServers(task.AgentMCPConfig, p)
	if err != nil {
		return nil, err
	}
	// Operator-declared servers win name collisions and bypass the allowlist:
	// declaring one is the allowlisting.
	for name, server := range p.MCPServers {
		servers[name] = mcpServer{Type: "remote", URL: strings.TrimSpace(server.URL)}
	}
	injectMCPPlaceholders(servers, p)

	skillDir, skillNotices, err := o.materializeSkills(ctx, task, sess)
	if err != nil {
		return nil, err
	}
	notices = append(notices, skillNotices...)

	cfg := provider.RunConfig{
		MCPServers: make(map[string]provider.MCPServer, len(servers)),
		SkillDirs:  []string{path.Join(workspaceDir, skillDir), bakedSkillsDir},
		Settings:   p.AgentConfig,
		WebTools:   p.WebTools,
	}
	cfg.ThinkingLevel, cfg.ServiceTier = reasoningConfig(task, p)
	for name, entry := range servers {
		cfg.MCPServers[name] = provider.MCPServer{
			Type:    entry.Type,
			URL:     entry.URL,
			Headers: entry.Headers,
			Command: entry.Command,
			Env:     entry.Environment,
		}
	}
	if err := sess.Configure(ctx, cfg); err != nil {
		return nil, fmt.Errorf("orchestrator: configure session: %w", err)
	}
	return notices, nil
}

// materializeSkills writes the claim's skill bundles (inline ones as-is,
// hash-only refs downloaded) into this run's skill directory and rewrites its
// manifest. It returns the directory and notices for skipped skills.
func (o *Orchestrator) materializeSkills(ctx context.Context, task multicaclient.Task, sess provider.Session) (string, []string, error) {
	var notices []string
	skills := slices.Clone(task.AgentSkills)
	for _, ref := range task.AgentSkillRefs {
		rctx, cancel := context.WithTimeout(ctx, skillBundleTimeout(ref.SizeBytes))
		bundle, err := o.multica.ResolveSkillBundle(rctx, task, ref)
		cancel()
		if err != nil {
			notices = append(notices, fmt.Sprintf("skill %q skipped: %v", ref.Name, err))
			continue
		}
		if bundle.Source != ref.Source || bundle.ID != ref.ID {
			return "", nil, fmt.Errorf("orchestrator: resolve skill bundle returned skill %q (source %s), requested %q (source %s)",
				bundle.ID, bundle.Source, ref.ID, ref.Source)
		}
		skills = append(skills, bundle)
	}

	dir := skillsDirPrefix + skillSideFor(task.RunID)
	o.neutralizeStaleSkills(ctx, sess, dir)

	written := make([]string, 0, len(skills))
	for _, skill := range skills {
		name, ok := sanitizeSkillName(skill.Name)
		if !ok {
			notices = append(notices, fmt.Sprintf("skill %q skipped: unusable name", skill.Name))
			continue
		}
		if len(skill.Content) > maxSkillBundleBytes {
			notices = append(notices, fmt.Sprintf("skill %q skipped: bundle too large", skill.Name))
			continue
		}
		if err := sess.WriteFile(ctx, path.Join(dir, name, "SKILL.md"), []byte(skill.Content)); err != nil {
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
	return dir, notices, nil
}

// neutralizeStaleSkills empties the SKILL.md of every skill the previous run
// left in dir, so OpenCode skips them. Failures are logged, never swallowed:
// a silent failure would resurface the previous agent's skills.
func (o *Orchestrator) neutralizeStaleSkills(ctx context.Context, sess provider.Session, dir string) {
	data, err := sess.FileContent(ctx, path.Join(dir, skillsManifestName))
	if errors.Is(err, provider.ErrFileUnavailable) {
		return
	}
	if err != nil {
		o.logger.Warn("cannot read the skill manifest; previous skills in the directory may resurface",
			"dir", dir, "error", err)
		return
	}
	var manifest struct {
		Skills []string `json:"skills"`
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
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

// skillBundleTimeout mirrors the reference daemon's download budget: 10s plus
// 1s per MiB, capped at two minutes.
func skillBundleTimeout(sizeBytes int64) time.Duration {
	seconds := int64(10) + max(sizeBytes, 0)/(1<<20)
	return time.Duration(min(seconds, 120)) * time.Second
}

// skillSideFor picks a run's skill directory by the parity of its ID's hash,
// so consecutive runs usually alternate sides.
func skillSideFor(runID string) string {
	sum := sha256.Sum256([]byte(runID))
	if sum[0]&1 == 1 {
		return "b"
	}
	return "a"
}

var unsafePath = regexp.MustCompile(`[^a-zA-Z0-9._/-]`)

// sanitizeSkillName reduces a free-form skill name to one safe path segment.
// Spaces become dashes; anything else unsafe is rejected, not rewritten.
func sanitizeSkillName(name string) (string, bool) {
	name = strings.ReplaceAll(strings.ToLower(strings.TrimSpace(name)), " ", "-")
	if name == "" || len(name) > 64 || unsafePath.MatchString(name) ||
		strings.ContainsAny(name, "/\\") || strings.Contains(name, "..") || strings.HasPrefix(name, ".") {
		return "", false
	}
	return name, true
}

// sanitizeSkillFilePath validates a bundle file path as a clean relative path
// inside the skill directory; unsafe paths are rejected, not rewritten.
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
