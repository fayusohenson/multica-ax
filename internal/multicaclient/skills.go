// Package multicaclient implements the Multica daemon protocol client used by
// the substrate runtime. This file carries the skill-bundle and model-catalog
// protocol: wire shapes for the claim payload's agent skills, the
// skill-bundle resolve download, and the model list report the runtime
// answers with.
package multicaclient

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
)

// skillWire mirrors server/internal/service AgentSkillData.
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

// skillRefWire mirrors server/internal/service AgentSkillRefData.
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

// ResolveSkillBundle downloads one skill bundle for a claimed task
// (POST /api/daemon/runtimes/{rt}/tasks/{id}/skill-bundles/resolve). The
// server serves the agent's current bundle, which may be newer than the
// claim-time ref; the caller validates source/id and file digests.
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
		url.PathEscape(task.RuntimeID), url.PathEscape(task.TaskID))
	if err := c.do(ctx, http.MethodPost, path, "", body, &out); err != nil {
		return Skill{}, fmt.Errorf("multica: resolve skill bundle: %w", err)
	}
	skills := decodeSkills(out.Skills)
	if len(skills) != 1 {
		return Skill{}, fmt.Errorf("multica: resolve skill bundle: got %d bundles for one ref", len(skills))
	}
	return skills[0], nil
}

// ModelEntry is one model in the runtime's catalog report. ID is the model
// reference the runtime accepts on a claim (the OpenCode model ref).
type ModelEntry struct {
	ID      string `json:"id"`
	Label   string `json:"label"`
	Default bool   `json:"default,omitempty"`
}

// ReportModelList answers a pending model-list request. supported reports
// whether the runtime honors per-agent model selection; a failed report
// carries errMsg instead of models.
func (c *client) ReportModelList(ctx context.Context, runtimeID, requestID string, models []ModelEntry, supported bool, errMsg string) error {
	payload := map[string]any{"status": "completed", "supported": supported}
	if errMsg != "" {
		payload = map[string]any{"status": "failed", "supported": supported, "error": errMsg}
	} else {
		wire := make([]map[string]any, 0, len(models))
		for _, m := range models {
			entry := map[string]any{"id": m.ID, "label": m.Label}
			if m.Default {
				entry["default"] = true
			}
			wire = append(wire, entry)
		}
		payload["models"] = wire
	}
	path := fmt.Sprintf("/api/daemon/runtimes/%s/models/%s/result",
		url.PathEscape(runtimeID), url.PathEscape(requestID))
	return c.do(ctx, http.MethodPost, path, "", payload, nil)
}
