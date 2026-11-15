package multicaclient

import (
	"strings"
	"testing"
)

func TestComposePromptSquadCarriesLeaderBridgeNote(t *testing.T) {
	tk := Task{
		Kind:                  "squad",
		IssueIdentifier:       "MUL-1",
		IssueTitle:            "Ship the feature",
		TriggerCommentContent: "please coordinate",
	}
	p := ComposePrompt(tk)

	for _, want := range []string{
		"OUTCOME: action | no_action | failed",
		"REASON:",
		"no Multica CLI",
		"Never run `multica` commands",
		"the bridge performs the delegation comment and the evaluation record",
		"Do not change code or open pull requests",
	} {
		if !strings.Contains(p, want) {
			t.Fatalf("squad prompt missing %q:\n%s", want, p)
		}
	}

	// The bridge note is appended even to pre-composed prompts (R23).
	pre := ComposePrompt(Task{Kind: "squad", Prompt: "precomposed"})
	if !strings.HasPrefix(pre, "precomposed") {
		t.Fatalf("precomposed squad prompt lost its content: %q", pre)
	}
	if !strings.Contains(pre, "OUTCOME: action | no_action | failed") {
		t.Fatalf("precomposed squad prompt missing bridge note: %q", pre)
	}
}

func TestComposePromptChatDoesNotListRawAttachmentNames(t *testing.T) {
	name := "evil`](https://evil.example)\nsecond-line.pdf"
	p := ComposePrompt(Task{
		Kind:        "chat",
		ChatMessage: "hello",
		Attachments: []AttachmentRef{{ID: "pdf", Filename: name, NeedsMetadata: true}},
	})

	// The chat message itself is present in the prompt.
	if !strings.Contains(p, "hello") {
		t.Fatalf("chat prompt missing the user message:\n%s", p)
	}
	for _, banned := range []string{
		"Message attachments:",
		"evil`](https://evil.example)",
		name,
		"second-line.pdf",
	} {
		if strings.Contains(p, banned) {
			t.Fatalf("chat prompt leaked raw attachment data %q:\n%s", banned, p)
		}
	}
	if strings.Contains(p, "\nsecond-line") {
		t.Fatalf("chat prompt contains an unsanitized attachment newline:\n%s", p)
	}
}

func TestComposePromptIssueAndChatHaveNoLeaderNote(t *testing.T) {
	for _, tk := range []Task{
		{Kind: "issue", IssueIdentifier: "MUL-1", IssueTitle: "Fix it"},
		{Kind: "chat", ChatMessage: "hello"},
		{Kind: "", IssueIdentifier: "MUL-2"},
	} {
		p := ComposePrompt(tk)
		for _, banned := range []string{
			"OUTCOME: action | no_action | failed",
			"REASON:",
			"no Multica CLI",
		} {
			if strings.Contains(p, banned) {
				t.Fatalf("kind %q prompt must not contain %q:\n%s", tk.Kind, banned, p)
			}
		}
	}
}

func TestBranchName(t *testing.T) {
	for _, tc := range []struct{ identifier, title, want string }{
		{"MUL-42", "Fix the login bug", "multica/mul-42-fix-the-login-bug"},
		{"MUL-7", "Fix: Login → SSO!", "multica/mul-7-fix-login-sso"},
		{"MUL-7", "修复登录", "multica/mul-7"},
		{"MUL-7", strings.Repeat("long title ", 10), "multica/mul-7-long-title-long-title-long-title-long"},
	} {
		if got := branchName(tc.identifier, tc.title); got != tc.want {
			t.Fatalf("branchName(%q, %q) = %q, want %q", tc.identifier, tc.title, got, tc.want)
		}
	}
}

func TestComposePromptRunAndBranchConventions(t *testing.T) {
	p := ComposePrompt(Task{
		RunID:           "run-1",
		Kind:            "issue",
		IssueIdentifier: "MUL-42",
		IssueTitle:      "Fix the login bug",
	})
	for _, want := range []string{
		"\nRun: run-1\n",
		"multica/mul-42-fix-the-login-bug",
		`"MUL-42: "`,
		"never the default branch",
		"Multica links the pull request to this issue",
	} {
		if !strings.Contains(p, want) {
			t.Fatalf("issue prompt missing %q:\n%s", want, p)
		}
	}

	chat := ComposePrompt(Task{RunID: "run-2", Kind: "chat", ChatMessage: "hi"})
	if !strings.Contains(chat, "\nRun: run-2\n") {
		t.Fatalf("chat prompt missing the Run line:\n%s", chat)
	}
	if strings.Contains(chat, "pull request") {
		t.Fatalf("chat prompt must not carry branch conventions:\n%s", chat)
	}

	squad := ComposePrompt(Task{
		RunID: "run-3", Kind: "squad", IssueIdentifier: "MUL-3", IssueTitle: "Coordinate",
	})
	if !strings.Contains(squad, "\nRun: run-3\n") {
		t.Fatalf("squad prompt missing the Run line:\n%s", squad)
	}
	if strings.Contains(squad, "pull request whose title starts with") {
		t.Fatalf("squad prompt must not carry branch conventions:\n%s", squad)
	}
}

func TestDecodeTaskRejectsNonTaskCredential(t *testing.T) {
	for _, token := range []string{"", "ghp_not-a-task-token", "bearer mat_x"} {
		raw := []byte(`{"id":"run-1","auth_token":"` + token + `"}`)
		if _, err := decodeTask(raw); err == nil {
			t.Fatalf("decodeTask accepted auth_token %q", token)
		}
	}
	raw := []byte(`{"id":"run-1","auth_token":"mat_valid"}`)
	task, err := decodeTask(raw)
	if err != nil {
		t.Fatalf("decodeTask rejected a mat_ token: %v", err)
	}
	if task.AuthToken != "mat_valid" {
		t.Fatalf("AuthToken = %q", task.AuthToken)
	}
}
