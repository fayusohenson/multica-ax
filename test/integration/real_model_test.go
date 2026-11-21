//go:build integration

package integration

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

// The TestRealModel* tests run the core issue scenario against a production
// harness image and a real model, so they are opt-in and CI's skip check
// ignores them. They need INTEGRATION_REAL_MODELS=1, the image (kind-up's
// .state/.claude-code-image and .state/.codex-image, or
// INTEGRATION_CLAUDE_CODE_IMAGE and INTEGRATION_CODEX_IMAGE) and the model key
// (ANTHROPIC_API_KEY, OPENAI_API_KEY).
//
// INTEGRATION_CLAUDE_CODE_MODEL and INTEGRATION_CODEX_MODEL override the
// models. The key is stored in the profile's model Secret, which the egress
// gateway injects; it never enters the sandbox.

type realModelHarness struct {
	harness, imageEnv, imageState, keyEnv, modelEnv, defaultModel, modelProvider string
}

func TestRealModelClaudeCode(t *testing.T) {
	runRealModel(t, realModelHarness{
		harness:       config.HarnessClaudeCode,
		imageEnv:      "INTEGRATION_CLAUDE_CODE_IMAGE",
		imageState:    ".claude-code-image",
		keyEnv:        "ANTHROPIC_API_KEY",
		modelEnv:      "INTEGRATION_CLAUDE_CODE_MODEL",
		defaultModel:  "anthropic/claude-sonnet-4-5",
		modelProvider: "anthropic",
	})
}

func TestRealModelCodex(t *testing.T) {
	runRealModel(t, realModelHarness{
		harness:       config.HarnessCodex,
		imageEnv:      "INTEGRATION_CODEX_IMAGE",
		imageState:    ".codex-image",
		keyEnv:        "OPENAI_API_KEY",
		modelEnv:      "INTEGRATION_CODEX_MODEL",
		defaultModel:  "openai/gpt-5",
		modelProvider: "openai",
	})
}

// runRealModel checks an issue run end to end: a done run, a non-empty
// completion and transcript, and the issue moved to in_review.
func runRealModel(t *testing.T, h realModelHarness) {
	if os.Getenv("INTEGRATION_REAL_MODELS") != "1" {
		t.Skip("set INTEGRATION_REAL_MODELS=1 to run the real-model harness tests")
	}
	image := stateImage(t, h.imageEnv, h.imageState)
	if image == "" {
		t.Skipf("%s image digest unknown; run `mise run kind-up` or set %s", h.harness, h.imageEnv)
	}
	// Past both opt-ins a missing key is a misconfiguration, not a skip.
	key := strings.TrimSpace(os.Getenv(h.keyEnv))
	if key == "" {
		t.Fatalf("%s is required for the %s harness test", h.keyEnv, h.harness)
	}

	profileName := "real-" + h.harness
	profile := config.Profile{Harness: h.harness, Model: envOr(h.modelEnv, h.defaultModel), ModelProvider: h.modelProvider}
	imageFor := func(*testing.T, *cluster) taskImage {
		return taskImage{image: image, memoryMB: 2048, cpuMillis: 2000}
	}
	rf := startRun(t, imageFor, profileName, profile, h.harness+"-"+randomSuffix(t)[:6])
	m := rf.multicaServer

	ref := kube.ModelCredentialRef(rf.cfg.Credentials.Namespace, profileName)
	creds := kube.NewK8sCredentials(rf.cluster.client)
	if err := creds.EnsureSecret(rf.ctx, ref.Namespace, ref.Secret, ref.Key, key); err != nil {
		t.Fatalf("store the model key: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = creds.DeleteSecret(ctx, ref.Namespace, ref.Secret)
	})

	if err := rf.handle(t); err != nil {
		t.Fatalf("HandleTask: %v (multica calls: %s)", err, m.summary())
	}
	if run := rf.run(t); run.Status != "done" {
		t.Fatalf("run status = %q, want done (multica calls: %s)", run.Status, m.summary())
	}
	if strings.TrimSpace(m.completeOutput()) == "" {
		t.Fatalf("completion output is empty (transcripts: %v)", m.transcripts())
	}
	if len(m.transcripts()) == 0 {
		t.Fatal("no transcript messages were posted")
	}
	if seq := m.statusSequence(); strings.Join(seq, ",") != "in_progress,in_review" {
		t.Fatalf("issue statuses = %v, want [in_progress in_review]", seq)
	}
	waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, "SUSPENDED", 60*time.Second)
}
