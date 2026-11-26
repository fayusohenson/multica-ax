package multicaclient

import "context"

// UsageEntry is one model's token usage for a task. CostUSDTicks is in 1e-10
// USD; 0 lets the server price it from its rate table.
type UsageEntry struct {
	Provider         string `json:"provider"`
	Model            string `json:"model"`
	InputTokens      int64  `json:"input_tokens"`
	OutputTokens     int64  `json:"output_tokens"`
	CacheReadTokens  int64  `json:"cache_read_tokens"`
	CacheWriteTokens int64  `json:"cache_write_tokens"`
	CostUSDTicks     int64  `json:"cost_usd_ticks"`
}

// ReportUsage records the task's per-model usage. The server upserts its row
// by (task, provider, model), but also adds every report without snapshot to
// its usage metrics, so a run's terminal report must be sent at most once; a
// snapshot only updates the row.
func (c *client) ReportUsage(ctx context.Context, task Task, usage []UsageEntry, snapshot bool) error {
	if len(usage) == 0 {
		return nil
	}
	body := map[string]any{"usage": usage}
	if snapshot {
		body["snapshot"] = true
	}
	return c.taskDo(ctx, task, "/usage", body)
}
