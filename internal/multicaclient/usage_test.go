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
		InputTokens: 10, OutputTokens: 20, CacheReadTokens: 3, CacheWriteTokens: 4, CostUSDTicks: 5,
	}}, false))
	require.NoError(t, c.ReportUsage(ctx, Task{TaskID: "task-2"}, nil, false), "empty usage is a no-op")
	require.NoError(t, c.ReportUsage(ctx, Task{TaskID: "task-3"}, []UsageEntry{{Provider: "openai", Model: "gpt-5"}}, true))

	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, map[string]any{"usage": []any{map[string]any{
		"provider": "anthropic", "model": "claude-sonnet-4-5",
		"input_tokens": float64(10), "output_tokens": float64(20),
		"cache_read_tokens": float64(3), "cache_write_tokens": float64(4), "cost_usd_ticks": float64(5),
	}}}, fx.taskBodies["task-1/usage"])
	require.NotContains(t, fx.taskBodies, "task-2/usage")
	require.Equal(t, true, fx.taskBodies["task-3/usage"]["snapshot"], "a snapshot report says so on the wire")
}
