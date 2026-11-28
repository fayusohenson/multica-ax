package orchestrator

import (
	"bytes"
	"strings"

	"gopkg.in/yaml.v3"
)

func ensureSkillFrontmatter(content, name, description string) string {
	if strings.TrimSpace(description) == "" {
		description = name
	}
	front, body, found := splitFrontmatter(content)
	var doc yaml.Node
	if found && yaml.Unmarshal([]byte(front), &doc) == nil {
		if len(doc.Content) == 0 {
			doc = yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{{Kind: yaml.MappingNode}}}
		}
		if m := doc.Content[0]; m.Kind == yaml.MappingNode {
			setScalar(m, "name", name, true)
			setScalar(m, "description", description, false)
			if out, err := encodeFrontmatter(&doc); err == nil {
				return out + body
			}
		}
	}
	if !found {
		body = content
	}
	m := &yaml.Node{Kind: yaml.MappingNode}
	setScalar(m, "name", name, true)
	setScalar(m, "description", description, true)
	out, err := encodeFrontmatter(&yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{m}})
	if err != nil {
		return content
	}
	return out + body
}

func splitFrontmatter(content string) (front, body string, found bool) {
	rest := strings.TrimPrefix(content, "\ufeff")
	first, rest, ok := strings.Cut(rest, "\n")
	if !ok || strings.TrimRight(first, " \t\r") != "---" {
		return "", "", false
	}
	var front0 strings.Builder
	for rest != "" {
		var line string
		line, rest, _ = strings.Cut(rest, "\n")
		if strings.TrimRight(line, " \t\r") == "---" {
			return front0.String(), rest, true
		}
		front0.WriteString(line + "\n")
	}
	return "", "", false
}

func setScalar(m *yaml.Node, key, value string, overwrite bool) {
	val := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value != key {
			continue
		}
		cur := m.Content[i+1]
		if overwrite || cur.Kind != yaml.ScalarNode || cur.Tag != "!!str" || strings.TrimSpace(cur.Value) == "" {
			m.Content[i+1] = val
		}
		return
	}
	m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, val)
}

func encodeFrontmatter(doc *yaml.Node) (string, error) {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(doc); err != nil {
		return "", err
	}
	if err := enc.Close(); err != nil {
		return "", err
	}
	return "---\n" + buf.String() + "---\n", nil
}
