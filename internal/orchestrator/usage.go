package orchestrator

import (
	"cmp"
	"context"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

const usageReportTimeout = 10 * time.Second

// usageEntries maps a turn's usage to Multica entries, one per (provider,
// model). An entry without a model takes the run's; the run's "endpoint/"
// prefix (OpenCode reports it) is dropped, a "vendor/model" id names its
// vendor, a bare id gets the run's. "#variant" suffixes are dropped.
func usageEntries(usage []agentapi.Usage, endpoint, runModel, vendor string) []multicaclient.UsageEntry {
	var out []multicaclient.UsageEntry
	index := map[[2]string]int{}
	for _, u := range usage {
		if u.InputTokens == 0 && u.OutputTokens == 0 && u.CacheReadTokens == 0 && u.CacheWriteTokens == 0 {
			continue
		}
		name := cmp.Or(strings.TrimPrefix(u.Model, endpoint+"/"), runModel)
		name = config.StripVariant(name)
		if name == "" {
			continue
		}
		provider, model := vendor, name
		if ref, ok := config.ParseModelRef(name); ok {
			provider, model = ref.Endpoint, ref.Model
		}
		key := [2]string{strings.ToLower(provider), model}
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
	}
	return out
}

// endpointVendor is the provider Multica prices a bare model id under: the
// API family, or an OpenAI-compatible gateway's hostname.
func endpointVendor(e config.ModelEndpoint) string {
	switch e.Type {
	case agentapi.EndpointAnthropic:
		return "anthropic"
	case agentapi.EndpointGoogle:
		return "google"
	case agentapi.EndpointOpenAIResponses, agentapi.EndpointOpenAIChat:
		if host := e.Host(); host != "api.openai.com" {
			return host
		}
		return "openai"
	}
	return ""
}

// reportUsage sends the run's cumulative usage as its terminal report,
// best-effort on a detached context, so a cancelled run still reports and a
// failure never fails the run. Multica adds every terminal report to its usage
// metrics, so a run whose report already landed is not reported again.
func (o *Orchestrator) reportUsage(ctx context.Context, r *journal.Run) {
	if r.UsageReported {
		return
	}
	entries := usageEntries(r.Usage, r.Endpoint, r.Model, r.Vendor)
	if len(entries) == 0 {
		return
	}
	uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), usageReportTimeout)
	defer cancel()
	if err := o.multica.ReportUsage(uctx, runTask(r), entries); err != nil {
		o.logger.Warn("report usage failed", "run", r.ID, "error", err)
		return
	}
	if err := o.update(uctx, r, func(rr *journal.Run) error {
		rr.UsageReported = true
		return nil
	}); err != nil {
		r.UsageReported = true
		o.logger.Warn("record usage report failed", "run", r.ID, "error", err)
	}
}
