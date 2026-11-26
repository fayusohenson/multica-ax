package orchestrator

import (
	"cmp"
	"context"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// usageReportTimeout bounds the best-effort usage report.
const usageReportTimeout = 10 * time.Second

// usageEntries maps a turn's usage to Multica entries, one per (provider,
// model). An entry without a model is the profile's Model. A "provider/model"
// id names its vendor; a bare id gets the profile's provider family, or its
// gateway hostname. A "#variant" suffix is dropped. Entries without tokens or
// any model are dropped.
func usageEntries(usage []provider.Usage, p config.Profile) []multicaclient.UsageEntry {
	var out []multicaclient.UsageEntry
	index := map[[2]string]int{}
	for _, u := range usage {
		if u.InputTokens == 0 && u.OutputTokens == 0 && u.CacheReadTokens == 0 && u.CacheWriteTokens == 0 {
			continue
		}
		name := cmp.Or(u.Model, p.Model)
		if name == "" {
			continue
		}
		vendor, model, ok := config.SplitModelRef(name)
		if !ok {
			model, _, _ = strings.Cut(name, "#")
			vendor = cmp.Or(p.ModelFamily(), p.ModelProvider)
		}
		key := [2]string{strings.ToLower(vendor), model}
		i, seen := index[key]
		if !seen {
			i = len(out)
			index[key] = i
			out = append(out, multicaclient.UsageEntry{Provider: key[0], Model: key[1]})
		}
		e := &out[i]
		e.InputTokens += u.InputTokens
		e.OutputTokens += u.OutputTokens
		e.CacheReadTokens += u.CacheReadTokens
		e.CacheWriteTokens += u.CacheWriteTokens
		e.CostUSDTicks += u.CostUSDTicks
	}
	return out
}

// reportUsage sends the run's cumulative usage as its terminal report,
// best-effort on a detached context, so a cancelled run still reports and a
// failure never fails the run. Multica adds every terminal report to its usage
// metrics, so a run whose report already landed is not reported again.
func (o *Orchestrator) reportUsage(ctx context.Context, r *journal.Run, task multicaclient.Task, usage []provider.Usage) {
	if r.UsageReported {
		return
	}
	entries := usageEntries(usage, o.liveConfig().Profiles[r.Profile])
	if len(entries) == 0 {
		return
	}
	uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), usageReportTimeout)
	defer cancel()
	if err := o.multica.ReportUsage(uctx, task, entries, false); err != nil {
		o.logger.Warn("report usage failed", "run", r.ID, "error", err)
		return
	}
	r.UsageReported = true
	if err := o.store.UpdateRun(uctx, r.ID, func(rr *journal.Run) error {
		rr.UsageReported = true
		return nil
	}); err != nil {
		o.logger.Warn("record usage report failed", "run", r.ID, "error", err)
	}
}
