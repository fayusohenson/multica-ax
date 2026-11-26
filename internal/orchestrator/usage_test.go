package orchestrator

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// usageConfig is testConfig with a ModelProvider for bare model ids.
func usageConfig() config.Config {
	cfg := testConfig()
	p := cfg.Profiles["default"]
	p.ModelProvider = "Anthropic"
	cfg.Profiles["default"] = p
	return cfg
}

func (f *fakeMultica) usageSnapshot() []usageReport {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]usageReport(nil), f.usageReports...)
}

func TestStreamLoop_CapturesTurnEndUsage(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	r := streamingRun(t, h, issueTask(), "")
	usage := []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 10, OutputTokens: 5}}

	h.prov.sess.events = []provider.Event{
		msg("1", "done"),
		{ID: "2", Kind: provider.EventTurnEnd, Usage: usage},
	}
	turn := &turnState{Cursor: r.EventCursor}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))
	require.Equal(t, usage, r.Usage)
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, usage, got.Usage, "usage is journaled with the terminal write")
	require.Equal(t, "2", got.EventCursor)
	require.Equal(t, statusFinalizing, got.Status)
	require.True(t, got.TurnCompleted)
	require.Empty(t, h.mc.usageSnapshot(), "finalize, not streamLoop, reports a completed turn")
}

// A turn_end replayed after a crash that followed its terminal write is
// skipped, so its usage is journaled and reported once.
func TestStreamLoop_ReplayedTurnEndCountsUsageOnce(t *testing.T) {
	h := newHarness(t, usageConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "")
	usage := []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 10, OutputTokens: 5}}
	end := provider.Event{ID: "2", Kind: provider.EventTurnEnd, Text: "done", Usage: usage}
	h.prov.sess.eventScripts = [][]provider.Event{{msg("1", "done"), end}, {msg("1", "done"), end, turnEnd("3")}}
	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor}))

	// The crash left the run finalizing; a replay from the journaled cursor
	// (here forced back to streaming) skips the committed turn_end.
	require.NoError(t, h.store.UpdateRun(context.Background(), r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		return nil
	}))
	r, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor}))
	require.Equal(t, usage, r.Usage)

	require.NoError(t, orch.finalize(context.Background(), &r, task, h.prov.sess, &turnState{FinalText: r.FinalText}))
	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 10, OutputTokens: 5},
	}, reports[0].entries)
}

// A replayed error event at or below the journaled cursor adds no usage.
func TestStreamLoop_ReplayedErrorCountsUsageOnce(t *testing.T) {
	h := newHarness(t, usageConfig())
	orch := h.orchestrator(newRecAX())
	r := streamingRun(t, h, issueTask(), "")
	usage := []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 7}}
	h.prov.sess.events = []provider.Event{{ID: "2", Kind: provider.EventError, Text: "model exploded", Usage: usage}}

	require.Error(t, orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor}))
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "2", got.EventCursor, "the cursor moves onto the error with its usage")
	require.Error(t, orch.streamLoop(context.Background(), &got, h.prov.sess, &turnState{Cursor: got.EventCursor}))
	got, err = h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, usage, got.Usage)
}

// A failed turn reports its usage once, when HandleTask fails the run.
func TestHandleTask_ErrorEventReportsUsage(t *testing.T) {
	h := newHarness(t, usageConfig())
	orch := h.orchestrator(newRecAX())
	task := repoless(issueTask())
	usage := []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 7, CacheReadTokens: 3}}

	h.prov.sess.events = []provider.Event{
		msg("1", "working"),
		{ID: "2", Kind: provider.EventError, Text: "model exploded", Usage: usage},
	}

	require.ErrorContains(t, orch.HandleTask(context.Background(), task), "model exploded")
	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Equal(t, usage, got.Usage)

	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, "task-1", reports[0].task.TaskID)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 7, CacheReadTokens: 3},
	}, reports[0].entries)
}

// An interrupted turn is still billed for the tokens it used.
func TestStreamLoop_CancelledTurnReportsUsage(t *testing.T) {
	h := newHarness(t, usageConfig())
	orch := h.orchestrator(newRecAX())
	r := streamingRun(t, h, issueTask(), "")
	h.mc.setTaskStatus("cancelled")
	usage := []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 4, OutputTokens: 2}}

	h.prov.sess.events = []provider.Event{
		msg("1", "working"),
		{ID: "2", Kind: provider.EventError, Text: "user", Cancelled: true, Usage: usage},
	}
	turn := &turnState{Cursor: r.EventCursor}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, turn)
	require.ErrorIs(t, err, errRunCancelled)
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, usage, got.Usage)

	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 4, OutputTokens: 2},
	}, reports[0].entries)
}

func TestFinalize_ReportsMappedUsage(t *testing.T) {
	h := newHarness(t, usageConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "")
	r.Usage = []provider.Usage{
		{Model: "OpenAI/gpt-5", InputTokens: 1, OutputTokens: 2, CostUSDTicks: 9},
		{Model: "claude-sonnet-4-5", InputTokens: 10, CacheWriteTokens: 4},
		{Model: "claude-sonnet-4-5", OutputTokens: 6, CacheReadTokens: 2},
		{Model: "idle-model"},
	}
	turn := &turnState{FinalText: "done"}

	require.NoError(t, orch.finalize(context.Background(), &r, task, h.prov.sess, turn))

	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "openai", Model: "gpt-5", InputTokens: 1, OutputTokens: 2, CostUSDTicks: 9},
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 10, OutputTokens: 6, CacheReadTokens: 2, CacheWriteTokens: 4},
	}, reports[0].entries)
	require.Len(t, h.mc.completions, 1)
}

func TestFinalize_UsageReportFailureDoesNotFailRun(t *testing.T) {
	h := newHarness(t, usageConfig())
	h.mc.usageErr = errors.New("usage endpoint down")
	orch := h.orchestrator(newRecAX())
	task := repoless(issueTask())

	h.prov.sess.events = []provider.Event{
		msg("1", "done"),
		{ID: "2", Kind: provider.EventTurnEnd, Usage: []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 1}}},
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))
	require.Len(t, h.mc.usageSnapshot(), 1)
	require.Len(t, h.mc.completions, 1)
	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
}

func TestFinalize_NoUsageMakesNoCall(t *testing.T) {
	h := newHarness(t, usageConfig())
	orch := h.orchestrator(newRecAX())
	task := repoless(issueTask())

	h.prov.sess.events = []provider.Event{msg("1", "done"), turnEnd("2")}

	require.NoError(t, orch.HandleTask(context.Background(), task))
	require.Empty(t, h.mc.usageSnapshot())
	require.Len(t, h.mc.completions, 1)
}

func TestUsageEntries_EmptyModelFallsBackToProfile(t *testing.T) {
	usage := []provider.Usage{{InputTokens: 3}}
	require.Equal(t, []multicaclient.UsageEntry{{Provider: "openai", Model: "gpt-5", InputTokens: 3}},
		usageEntries(usage, config.Profile{Model: "OpenAI/gpt-5"}))
	require.Equal(t, []multicaclient.UsageEntry{{Provider: "anthropic", Model: "claude-x", InputTokens: 3}},
		usageEntries(usage, config.Profile{Model: "claude-x", ModelProvider: "Anthropic"}))
	require.Empty(t, usageEntries(usage, config.Profile{ModelProvider: "anthropic"}), "no model at all is skipped")
}

func TestUsageEntries_StripsVariantAndMapsFamily(t *testing.T) {
	usage := []provider.Usage{{InputTokens: 3}}
	require.Equal(t, []multicaclient.UsageEntry{{Provider: "anthropic", Model: "claude-x", InputTokens: 3}},
		usageEntries(usage, config.Profile{Model: "anthropic/claude-x#high"}))
	require.Equal(t, []multicaclient.UsageEntry{{Provider: "anthropic", Model: "claude-x", InputTokens: 3}},
		usageEntries(usage, config.Profile{Model: "claude-x#high", ModelProvider: "anthropic-vertex"}))
	require.Equal(t, []multicaclient.UsageEntry{{Provider: "llm.example.com", Model: "qwen-3", InputTokens: 3}},
		usageEntries(usage, config.Profile{Model: "qwen-3", ModelProvider: "LLM.Example.com"}), "a gateway profile reports its hostname")
}

// A remote termination reports the run's journaled usage once.
func TestReconcile_RemoteTerminationReportsUsage(t *testing.T) {
	h := newHarness(t, usageConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())
	leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.Usage = []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 4, OutputTokens: 2}}
	})
	h.mc.setTaskStatus("cancelled")

	require.NoError(t, orch.Reconcile(context.Background()))

	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 4, OutputTokens: 2},
	}, reports[0].entries)
	require.Empty(t, h.mc.completionSnapshot())
}

// Multica adds each terminal report to its usage metrics, so a restart that
// completes a run whose finalize already reported does not report again.
func TestFinalizeThenRestartReportsUsageOnce(t *testing.T) {
	h := newHarness(t, usageConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())
	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.FinalText = "done"
		rr.Usage = []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 4, OutputTokens: 2}}
		rr.Payload = sanitizedPayload(t, task)
	})
	require.NoError(t, orch.finalize(context.Background(), &r, task, h.prov.sess, &turnState{FinalText: "done"}))
	// The done mark is lost, so the restart completes the run again.
	updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusFinalizing
		return nil
	})

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Len(t, h.mc.completionSnapshot(), 2)
	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.False(t, reports[0].snapshot)
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.True(t, got.UsageReported)
}

// A failed run whose failure write was lost is failed again by the restart
// without a second usage report.
func TestFailedRunReconciledReportsUsageOnce(t *testing.T) {
	h := newHarness(t, usageConfig())
	orch := h.orchestrator(newRecAX())
	task := repoless(issueTask())
	h.prov.sess.events = []provider.Event{
		msg("1", "working"),
		{ID: "2", Kind: provider.EventError, Text: "model exploded", Usage: []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 7}}},
	}
	require.ErrorContains(t, orch.HandleTask(context.Background(), task), "model exploded")
	updateRun(t, h, task.RunID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		return nil
	})
	h.prov.attachErr = provider.ErrSessionGone

	require.Error(t, orch.Reconcile(context.Background()))

	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.False(t, reports[0].snapshot)
}
