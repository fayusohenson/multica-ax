package multicaclient

import "context"

// UsageEntry is one model's token usage for a task; the server prices it.
type UsageEntry struct {
	Provider         string `json:"provider"`
	Model            string `json:"model"`
	InputTokens      int64  `json:"input_tokens"`
	OutputTokens     int64  `json:"output_tokens"`
	CacheReadTokens  int64  `json:"cache_read_tokens"`
	CacheWriteTokens int64  `json:"cache_write_tokens"`
}

// ReportUsage records the task's per-model usage. The server upserts its row
// by (task, provider, model), but also adds every report to its usage
// metrics, so a run's report must be sent at most once.
func (c *client) ReportUsage(ctx context.Context, task Task, usage []UsageEntry) error {
	if len(usage) == 0 {
		return nil
	}
	return c.taskDo(ctx, task, "/usage", map[string]any{"usage": usage})
}
