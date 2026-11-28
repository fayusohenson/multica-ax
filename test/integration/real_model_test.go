//go:build integration

package integration

import (
	"cmp"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

// The TestRealModel* tests run the core issue scenario against a production
// task image and a real model, so they are opt-in and CI's skip check
// ignores them. They need INTEGRATION_REAL_MODELS=1, the task image (kind-up's
// .state/.task-image, or INTEGRATION_TASK_IMAGE) and the model key
// (ANTHROPIC_API_KEY, OPENAI_API_KEY).
//
// INTEGRATION_MODEL_GATEWAY (a bare https hostname) with
// INTEGRATION_MODEL_GATEWAY_KEY routes both through one gateway instead;
// INTEGRATION_CLAUDE_CODE_MODEL_GATEWAY and INTEGRATION_CODEX_MODEL_GATEWAY (each
// with an optional _KEY) set one harness's gateway.
// A real model gets a 15-minute run deadline (INTEGRATION_REAL_MODEL_DEADLINE).
// INTEGRATION_CLAUDE_CODE_MODEL and INTEGRATION_CODEX_MODEL override the
// model ids. The key is stored in the endpoint's Secret, which the egress
// gateway injects; it never enters the sandbox.

type realModelHarness struct {
	harness, keyEnv, modelEnv, gatewayEnv, defaultModel string
	endpoint                                            config.ModelEndpoint
}

func TestRealModelClaudeCode(t *testing.T) {
	runRealModel(t, realModelHarness{
		harness:      agentapi.HarnessClaudeCode,
		keyEnv:       "ANTHROPIC_API_KEY",
		modelEnv:     "INTEGRATION_CLAUDE_CODE_MODEL",
		gatewayEnv:   "INTEGRATION_CLAUDE_CODE_MODEL_GATEWAY",
		defaultModel: "claude-sonnet-4-5",
		endpoint:     config.ModelEndpoint{Type: agentapi.EndpointAnthropic},
	})
}

func TestRealModelCodex(t *testing.T) {
	runRealModel(t, realModelHarness{
		harness:      agentapi.HarnessCodex,
		keyEnv:       "OPENAI_API_KEY",
		modelEnv:     "INTEGRATION_CODEX_MODEL",
		gatewayEnv:   "INTEGRATION_CODEX_MODEL_GATEWAY",
		defaultModel: "gpt-5",
		endpoint:     config.ModelEndpoint{Type: agentapi.EndpointOpenAIResponses},
	})
}

// runRealModel checks an issue run end to end: a done run, a non-empty
// completion and transcript, and the issue moved to in_review.
func runRealModel(t *testing.T, h realModelHarness) {
	if os.Getenv("INTEGRATION_REAL_MODELS") != "1" {
		t.Skip("set INTEGRATION_REAL_MODELS=1 to run the real-model harness tests")
	}
	image := stateImage(t, "INTEGRATION_TASK_IMAGE", ".task-image")
	if image == "" {
		t.Skip("task image digest unknown; run `mise run kind-up` or set INTEGRATION_TASK_IMAGE")
	}
	// A gateway such as a LiteLLM proxy replaces the provider and key; a
	// harness's own gateway and key win over the shared ones.
	if gateway := cmp.Or(strings.TrimSpace(os.Getenv(h.gatewayEnv)), strings.TrimSpace(os.Getenv("INTEGRATION_MODEL_GATEWAY"))); gateway != "" {
		h.endpoint.BaseURL, h.keyEnv = "https://"+gateway, "INTEGRATION_MODEL_GATEWAY_KEY"
		if h.endpoint.Type == agentapi.EndpointOpenAIResponses {
			h.endpoint.BaseURL += "/v1"
		}
		if os.Getenv(h.gatewayEnv+"_KEY") != "" {
			h.keyEnv = h.gatewayEnv + "_KEY"
		}
	}
	// Past both opt-ins a missing key is a misconfiguration, not a skip.
	key := strings.TrimSpace(os.Getenv(h.keyEnv))
	if key == "" {
		t.Fatalf("%s is required for the %s harness test", h.keyEnv, h.harness)
	}

	profileName := "real-" + h.harness
	const endpoint = "real"
	model := envOr(h.modelEnv, h.defaultModel)
	profile := config.Profile{ModelEndpoints: []string{endpoint}, Harnesses: []string{h.harness}, DefaultModel: endpoint + "/" + model}
	imageFor := func(*testing.T, *cluster) taskImage {
		return taskImage{image: image, memoryMB: 2048, cpuMillis: 2000}
	}
	deadline := 15 * time.Minute
	if raw := os.Getenv("INTEGRATION_REAL_MODEL_DEADLINE"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil {
			t.Fatalf("INTEGRATION_REAL_MODEL_DEADLINE: %v", err)
		}
		deadline = d
	}
	rf := startRun(t, imageFor, profileName, profile, h.harness+"-"+randomSuffix(t)[:6],
		func(cfg *config.Config) {
			cfg.AX.RunDeadline = deadline
			cfg.Endpoints[endpoint] = h.endpoint
		})
	m := rf.multicaServer

	ref := config.EndpointCredentialRef(rf.cfg.Credentials.Namespace, endpoint)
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
