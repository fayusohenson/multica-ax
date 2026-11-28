package multicaclient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReportUsage(t *testing.T) {
	fx, c := newTestClient(t)
	ctx := context.Background()
	task := Task{TaskID: "task-1"}

	require.NoError(t, c.ReportUsage(ctx, task, []UsageEntry{{
		Provider: "anthropic", Model: "claude-sonnet-4-5",
		InputTokens: 10, OutputTokens: 20, CacheReadTokens: 3, CacheWriteTokens: 4,
	}}))
	require.NoError(t, c.ReportUsage(ctx, Task{TaskID: "task-2"}, nil), "empty usage is a no-op")

	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, map[string]any{"usage": []any{map[string]any{
		"provider": "anthropic", "model": "claude-sonnet-4-5",
		"input_tokens": float64(10), "output_tokens": float64(20),
		"cache_read_tokens": float64(3), "cache_write_tokens": float64(4),
	}}}, fx.taskBodies["task-1/usage"], "no cost_usd_ticks: the server prices the tokens")
	require.NotContains(t, fx.taskBodies, "task-2/usage")
}
