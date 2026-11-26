package multicaclient

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"net/url"
)

// skillWire mirrors the server's AgentSkillData.
type skillWire struct {
	ID          string          `json:"id"`
	Source      string          `json:"source"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Hash        string          `json:"hash"`
	SizeBytes   int64           `json:"size_bytes"`
	Content     string          `json:"content"`
	Files       []skillFileWire `json:"files"`
}

type skillFileWire struct {
	Path    string `json:"path"`
	Content string `json:"content"`
	SHA256  string `json:"sha256"`
}

// skillRefWire mirrors the server's AgentSkillRefData.
type skillRefWire struct {
	ID        string             `json:"id"`
	Source    string             `json:"source"`
	Name      string             `json:"name"`
	Hash      string             `json:"hash"`
	SizeBytes int64              `json:"size_bytes"`
	Files     []skillFileRefWire `json:"files"`
}

type skillFileRefWire struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

func decodeSkills(wires []skillWire) []Skill {
	if len(wires) == 0 {
		return nil
	}
	out := make([]Skill, 0, len(wires))
	for _, w := range wires {
		skill := Skill{
			ID:          w.ID,
			Source:      w.Source,
			Name:        w.Name,
			Description: w.Description,
			Hash:        w.Hash,
			SizeBytes:   w.SizeBytes,
			Content:     w.Content,
		}
		for _, f := range w.Files {
			skill.Files = append(skill.Files, SkillFile(f))
		}
		out = append(out, skill)
	}
	return out
}

func decodeSkillRefs(wires []skillRefWire) []SkillRef {
	if len(wires) == 0 {
		return nil
	}
	out := make([]SkillRef, 0, len(wires))
	for _, w := range wires {
		ref := SkillRef{
			ID:        w.ID,
			Source:    w.Source,
			Name:      w.Name,
			Hash:      w.Hash,
			SizeBytes: w.SizeBytes,
		}
		for _, f := range w.Files {
			ref.Files = append(ref.Files, SkillFileRef(f))
		}
		out = append(out, ref)
	}
	return out
}

// ResolveSkillBundle serves the agent's current bundle, which may be newer than
// the claim-time ref; the caller validates identity and file digests.
func (c *client) ResolveSkillBundle(ctx context.Context, task Task, ref SkillRef) (Skill, error) {
	body := map[string]any{
		"skills": []map[string]any{{
			"id":         ref.ID,
			"source":     ref.Source,
			"name":       ref.Name,
			"hash":       ref.Hash,
			"size_bytes": ref.SizeBytes,
		}},
	}
	var out struct {
		Skills []skillWire `json:"skills"`
	}
	path := fmt.Sprintf("/api/daemon/runtimes/%s/tasks/%s/skill-bundles/resolve",
		url.PathEscape(cmp.Or(task.RuntimeID, c.RuntimeID())), url.PathEscape(task.TaskID))
	if err := c.do(ctx, http.MethodPost, path, "", body, &out); err != nil {
		return Skill{}, fmt.Errorf("multica: resolve skill bundle: %w", err)
	}
	if len(out.Skills) != 1 {
		return Skill{}, fmt.Errorf("multica: resolve skill bundle: got %d bundles for one ref", len(out.Skills))
	}
	return decodeSkills(out.Skills)[0], nil
}

// ModelEntry is one model in the runtime's catalog; ID is the "provider/model"
// reference a claim may carry.
type ModelEntry struct {
	ID       string           `json:"id"`
	Label    string           `json:"label"`
	Default  bool             `json:"default,omitempty"`
	Thinking *ThinkingCatalog `json:"thinking,omitempty"`
	// ServiceTiers are offered only by the codex provider.
	ServiceTiers []ServiceTier `json:"service_tiers,omitempty"`
}

// ThinkingCatalog lists the thinking levels a model accepts.
type ThinkingCatalog struct {
	SupportedLevels []ThinkingLevel `json:"supported_levels"`
	DefaultLevel    string          `json:"default_level,omitempty"`
}

// ThinkingLevel is one selectable thinking level.
type ThinkingLevel struct {
	Value       string `json:"value"`
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}

// ServiceTier is one selectable service tier.
type ServiceTier struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

func (c *client) ReportModelList(ctx context.Context, runtimeID, requestID string, models []ModelEntry, supported bool, errMsg string) error {
	payload := map[string]any{"status": "completed", "supported": supported}
	switch {
	case errMsg != "":
		payload["status"] = "failed"
		payload["error"] = errMsg
	case models == nil:
		payload["models"] = []ModelEntry{}
	default:
		payload["models"] = models
	}
	path := fmt.Sprintf("/api/daemon/runtimes/%s/models/%s/result",
		url.PathEscape(runtimeID), url.PathEscape(requestID))
	return c.do(ctx, http.MethodPost, path, "", payload, nil)
}
