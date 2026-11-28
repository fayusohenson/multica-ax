package orchestrator

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEnsureSkillFrontmatter(t *testing.T) {
	tests := []struct {
		name, content, skill, desc, want string
	}{
		{"none", "Body\n", "review", "Reviews code", "---\nname: review\ndescription: Reviews code\n---\nBody\n"},
		{"empty description falls back to name", "Body", "review", " ", "---\nname: review\ndescription: review\n---\nBody"},
		{"different name replaced", "---\nname: Other\ndescription: keep\n---\nBody", "review", "ignored", "---\nname: review\ndescription: keep\n---\nBody"},
		{"missing description filled", "---\nname: review\n---\nBody", "review", "From record", "---\nname: review\ndescription: From record\n---\nBody"},
		{"blank description filled", "---\nname: review\ndescription: \"\"\n---\nBody", "review", "From record", "---\nname: review\ndescription: From record\n---\nBody"},
		{"non-string description replaced", "---\ndescription: [a]\n---\nBody", "review", "From record", "---\ndescription: From record\nname: review\n---\nBody"},
		{"invalid yaml stripped", "---\nname: [oops\n---\nBody", "review", "Desc", "---\nname: review\ndescription: Desc\n---\nBody"},
		{"colon quoted", "Body", "review", "Use: carefully # now", "---\nname: review\ndescription: 'Use: carefully # now'\n---\nBody"},
		{"other keys preserved", "---\nname: x\nallowed-tools: [Read, Grep]\nmetadata:\n  a: 1\n---\nBody", "review", "D", "---\nname: review\nallowed-tools: [Read, Grep]\nmetadata:\n  a: 1\ndescription: D\n---\nBody"},
		{"unclosed treated as body", "---\nname: x\nBody", "review", "D", "---\nname: review\ndescription: D\n---\n---\nname: x\nBody"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, ensureSkillFrontmatter(tt.content, tt.skill, tt.desc))
		})
	}
}
