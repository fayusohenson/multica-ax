package substrate

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
)

func templateWithGolden(golden *ateapi.GoldenSnapshotStatus) *ateapi.ActorTemplate {
	return &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: "opencode"},
		Status:   &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: golden},
	}
}

// WaitForTemplateReady returns immediately when the golden snapshot is built.
func TestWaitForTemplateReady_GoldenTag(t *testing.T) {
	a, fc := newTestAdapter(t)
	fc.templateForGet = func() *ateapi.ActorTemplate {
		return templateWithGolden(&ateapi.GoldenSnapshotStatus{
			GoldenTag: &ateapi.ObjectRef{Atespace: "multica", Name: "opencode-golden"},
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, a.WaitForTemplateReady(ctx, "opencode", 5*time.Second))
}

// A template that opted out of the golden snapshot needs no wait.
func TestWaitForTemplateReady_Disabled(t *testing.T) {
	a, fc := newTestAdapter(t)
	fc.templateForGet = func() *ateapi.ActorTemplate {
		return &ateapi.ActorTemplate{
			Metadata:       &ateapi.ResourceMetadata{Atespace: "multica", Name: "opencode"},
			SnapshotConfig: &ateapi.SnapshotConfig{GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED}},
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, a.WaitForTemplateReady(ctx, "opencode", 5*time.Second))
}

// A terminal build error fails the wait fast, without waiting for the budget.
func TestWaitForTemplateReady_BuildError(t *testing.T) {
	a, fc := newTestAdapter(t)
	fc.templateForGet = func() *ateapi.ActorTemplate {
		return templateWithGolden(&ateapi.GoldenSnapshotStatus{ErrorMessage: "BootFailed: no kernel"})
	}

	start := time.Now()
	err := a.WaitForTemplateReady(context.Background(), "opencode", time.Minute)
	require.Error(t, err)
	require.ErrorContains(t, err, "BootFailed")
	require.Less(t, time.Since(start), 10*time.Second, "a terminal build error is not retried")
}

// The timeout is bounded and names the last read error, if any.
func TestWaitForTemplateReady_Timeout(t *testing.T) {
	a, fc := newTestAdapter(t)
	reads := 0
	fc.templateForGet = func() *ateapi.ActorTemplate {
		reads++
		return templateWithGolden(nil) // compiling, no tag yet
	}

	err := a.WaitForTemplateReady(context.Background(), "opencode", 250*time.Millisecond)
	require.Error(t, err)
	require.ErrorContains(t, err, "timed out waiting for template")
	require.GreaterOrEqual(t, reads, 1)
}

// A read failure inside the wait rides along in the timeout error.
func TestWaitForTemplateReady_TransientReadError(t *testing.T) {
	a, fc := newTestAdapter(t)
	fc.templateForGet = func() *ateapi.ActorTemplate { return nil } // NotFound

	err := a.WaitForTemplateReady(context.Background(), "opencode", 250*time.Millisecond)
	require.Error(t, err)
	require.ErrorContains(t, err, "timed out waiting")
	require.ErrorContains(t, err, "not found")
}

// A cancelled context ends the wait with the context error, not a timeout.
func TestWaitForTemplateReady_ContextCancelled(t *testing.T) {
	a, fc := newTestAdapter(t)
	fc.templateForGet = func() *ateapi.ActorTemplate { return templateWithGolden(nil) }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.WaitForTemplateReady(ctx, "opencode", time.Minute) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}
