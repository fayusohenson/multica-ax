package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// Per-run agent materialization. Tasks are reused across runs that may claim
// different agents, so the agent's skills and MCP servers are replaced before
// every run; the harness writes them into its native config.
const maxSkillBundleBytes = 20 << 20

// materializeAgentConfig replaces the session's skills with the claimed
// agent's and applies the run's config to the session. It returns notices
// for dropped servers and skipped skills.
func (o *Orchestrator) materializeAgentConfig(ctx context.Context, task multicaclient.Task, sess Session, rs runSpec) ([]string, error) {
	p := rs.profile
	servers, notices, err := agentMCPServers(task.AgentMCPConfig, p, rs.gw.Owners)
	if err != nil {
		return nil, err
	}
	// Operator-declared servers win name collisions and bypass the allowlist:
	// declaring one is the allowlisting.
	for name, server := range p.MCPServers {
		servers[name] = agentapi.MCPServer{Type: agentapi.MCPRemote, URL: strings.TrimSpace(server.URL)}
	}
	injectMCPPlaceholders(servers, rs.gw)

	skillNotices, err := o.materializeSkills(ctx, task, sess)
	if err != nil {
		return nil, err
	}
	notices = append(notices, skillNotices...)

	cfg := agentapi.RunConfig{
		MCPServers: servers,
		Settings:   p.AgentConfig[rs.harness],
		WebTools:   p.WebTools,
		Endpoint:   rs.model.runEndpoint(),
	}
	cfg.ThinkingLevel, cfg.ServiceTier = reasoningConfig(task, rs.harness)
	if err := sess.Configure(ctx, cfg); err != nil {
		return nil, fmt.Errorf("orchestrator: configure session: %w", err)
	}
	return notices, nil
}

// prepareSkills downloads the claim's hash-only skill refs into AgentSkills.
// Multica serves bundles only while the task is preparing, so it runs before
// StartTask; a ref that fails becomes a notice, not a failed task.
func (o *Orchestrator) prepareSkills(ctx context.Context, task *multicaclient.Task) {
	for _, ref := range task.AgentSkillRefs {
		rctx, cancel := context.WithTimeout(ctx, skillBundleTimeout(ref.SizeBytes))
		bundle, err := o.multica.ResolveSkillBundle(rctx, *task, ref)
		cancel()
		if err == nil && (bundle.Source != ref.Source || bundle.ID != ref.ID) {
			err = fmt.Errorf("server returned skill %q (source %s), requested %q (source %s)",
				bundle.ID, bundle.Source, ref.ID, ref.Source)
		}
		if err != nil {
			task.SkillNotices = append(task.SkillNotices, fmt.Sprintf("skill %q skipped: %v", ref.Name, err))
			continue
		}
		task.AgentSkills = append(slices.Clone(task.AgentSkills), bundle)
	}
	task.AgentSkillRefs = nil
}

// materializeSkills replaces the session's skills with the claim's resolved
// bundles. It returns notices for skipped skills.
func (o *Orchestrator) materializeSkills(ctx context.Context, task multicaclient.Task, sess Session) ([]string, error) {
	notices := slices.Clone(task.SkillNotices)
	skills := task.AgentSkills

	if err := sess.ClearSkills(ctx); err != nil {
		return nil, fmt.Errorf("orchestrator: clear skills: %w", err)
	}
	slugs := resolveSkillSlugs(skills)
	for i, skill := range skills {
		name := slugs[i]
		if len(skill.Content) > maxSkillBundleBytes {
			notices = append(notices, fmt.Sprintf("skill %q skipped: bundle too large", skill.Name))
			continue
		}
		if err := sess.WriteSkillFile(ctx, name, "SKILL.md", []byte(ensureSkillFrontmatter(skill.Content, name, skill.Description))); err != nil {
			return nil, fmt.Errorf("orchestrator: write skill %q: %w", name, err)
		}
		for _, file := range skill.Files {
			filePath, ok := sanitizeSkillFilePath(file.Path)
			if !ok {
				notices = append(notices, fmt.Sprintf("skill %q file %q skipped: unsafe path", name, file.Path))
				continue
			}
			if strings.EqualFold(filePath, "SKILL.md") {
				continue
			}
			if file.SHA256 != "" {
				if sum := sha256.Sum256([]byte(file.Content)); hex.EncodeToString(sum[:]) != strings.TrimPrefix(strings.ToLower(file.SHA256), "sha256:") {
					notices = append(notices, fmt.Sprintf("skill %q file %q skipped: digest mismatch", name, file.Path))
					continue
				}
			}
			if err := sess.WriteSkillFile(ctx, name, filePath, []byte(file.Content)); err != nil {
				return nil, fmt.Errorf("orchestrator: write skill %q file %q: %w", name, file.Path, err)
			}
		}
	}
	return notices, nil
}

// skillBundleTimeout mirrors the reference daemon's download budget: 10s plus
// 1s per MiB, capped at two minutes.
func skillBundleTimeout(sizeBytes int64) time.Duration {
	seconds := int64(10) + max(sizeBytes, 0)/(1<<20)
	return time.Duration(min(seconds, 120)) * time.Second
}

var unsafePath = regexp.MustCompile(`[^a-zA-Z0-9._/-]`)

var nonAlphaNum = regexp.MustCompile(`[^a-z0-9]+`)

const maxSkillSlugLen = 64

var imageSkillNames = []string{"environment", "multica"}

func sanitizeSkillName(name string) string {
	s := nonAlphaNum.ReplaceAllString(strings.ToLower(strings.TrimSpace(name)), "-")
	s = strings.Trim(s, "-")
	if len(s) > maxSkillSlugLen {
		s = strings.Trim(s[:maxSkillSlugLen], "-")
	}
	if s == "" {
		s = "skill"
	}
	return s
}

func skillSlugCandidate(base string, attempt int) string {
	switch attempt {
	case 0:
		return base
	case 1:
		return base + "-multica"
	}
	return fmt.Sprintf("%s-multica-%d", base, attempt)
}

func resolveSkillSlugs(skills []multicaclient.Skill) []string {
	taken := make(map[string]struct{}, len(skills)+len(imageSkillNames))
	for _, n := range imageSkillNames {
		taken[n] = struct{}{}
	}
	slugs := make([]string, len(skills))
	for i, skill := range skills {
		base := sanitizeSkillName(skill.Name)
		slug := base
		for attempt := 1; ; attempt++ {
			if _, clash := taken[slug]; !clash {
				break
			}
			slug = skillSlugCandidate(base, attempt)
		}
		taken[slug] = struct{}{}
		slugs[i] = slug
	}
	return slugs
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
