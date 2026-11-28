package orchestrator

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// ModelCatalog serves each model endpoint's discovered catalog.
type ModelCatalog interface {
	Models(endpoint string) (models []config.EndpointModel, known bool)
	Wait(ctx context.Context, endpoint string) (models []config.EndpointModel, known bool)
	// Err is the endpoint's last discovery failure, sanitized; "" if none.
	Err(endpoint string) string
}

// catalogWait bounds a claim's wait for a cold catalog.
const catalogWait = 4 * time.Second

func (o *Orchestrator) reportModelList(ctx context.Context, runtimeID, requestID string) {
	hctx, hcancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer hcancel()
	models, errMsg := o.modelCatalog(runtimeID)
	if err := o.multica.ReportModelList(hctx, runtimeID, requestID, models, errMsg); err != nil {
		o.logger.Warn("model list report failed", "runtime_id", runtimeID, "request", requestID, "error", err)
	}
}

// modelCatalog lists runtimeID's known models as "endpoint/model", always
// including the default. It never waits for discovery.
func (o *Orchestrator) modelCatalog(runtimeID string) ([]multicaclient.ModelEntry, string) {
	live := o.liveConfig()
	name, harness, ok := o.runtimeProfile(runtimeID)
	if !ok {
		return nil, "the runtime's profile is not configured"
	}
	caps, _ := agentapi.HarnessCapabilities(harness)
	thinking := &multicaclient.ThinkingCatalog{}
	for _, level := range caps.ThinkingLevels {
		thinking.SupportedLevels = append(thinking.SupportedLevels, multicaclient.ThinkingLevel{Value: level, Label: thinkingLabel(level)})
	}
	var tiers []multicaclient.ServiceTier
	for _, id := range caps.ServiceTiers {
		tiers = append(tiers, multicaclient.ServiceTier{ID: id, Name: serviceTierNames[id]})
	}
	def := live.DefaultModelFor(name, harness)
	var models []multicaclient.ModelEntry
	var failures []string
	eps := live.EndpointsFor(name, harness)
	label := func(ep, model string) string {
		if len(eps) < 2 {
			return model
		}
		return model + " · " + endpointFace(live, eps, ep)
	}
	for _, ep := range eps {
		list, known := o.endpointModels(live, ep)
		if !known {
			failures = appendDiscoveryErr(failures, o.discoveryErr(ep))
		}
		for _, m := range list {
			if !caps.AcceptsModelID(m.ID) {
				continue
			}
			id := config.ModelRef{Endpoint: ep, Model: m.ID}.String()
			models = append(models, multicaclient.ModelEntry{
				ID: id, Label: label(ep, cmp.Or(m.Label, m.ID)), Provider: ep, Default: id == def,
				Thinking: thinking, ServiceTiers: tiers,
			})
		}
	}
	if ref, err := live.ResolveModel(name, harness, def); err == nil &&
		!slices.ContainsFunc(models, func(m multicaclient.ModelEntry) bool { return m.Default }) {
		models = slices.Insert(models, 0, multicaclient.ModelEntry{
			ID: ref.String(), Label: label(ref.Endpoint, ref.Model), Provider: ref.Endpoint, Default: true, Thinking: thinking, ServiceTiers: tiers,
		})
	}
	if len(models) == 0 {
		if len(failures) > 0 {
			return nil, "model discovery failed: " + strings.Join(failures, "; ") + "; set models or default_model"
		}
		return nil, "the runtime's models are still being discovered; try again shortly"
	}
	if !slices.ContainsFunc(models, func(m multicaclient.ModelEntry) bool { return m.Default }) {
		models[0].Default = true
	}
	return models, ""
}

// endpointFace names an endpoint in a model label: its API type, or the
// endpoint name when another compatible endpoint shares that type.
func endpointFace(live config.Config, eps []string, ep string) string {
	typ := live.Endpoints[ep].Type
	if n := countFunc(eps, func(e string) bool { return live.Endpoints[e].Type == typ }); n > 1 {
		return ep
	}
	switch typ {
	case agentapi.EndpointAnthropic:
		return "Anthropic API"
	case agentapi.EndpointOpenAIResponses:
		return "OpenAI Responses API"
	case agentapi.EndpointOpenAIChat:
		return "OpenAI Chat API"
	case agentapi.EndpointGoogle:
		return "Google API"
	}
	return ep
}

func countFunc(s []string, f func(string) bool) int {
	n := 0
	for _, v := range s {
		if f(v) {
			n++
		}
	}
	return n
}

func appendDiscoveryErr(failures []string, msg string) []string {
	if msg == "" {
		return failures
	}
	return append(failures, msg)
}

// endpointModels reports known=false until discovery has a list.
func (o *Orchestrator) endpointModels(live config.Config, endpoint string) ([]config.EndpointModel, bool) {
	if o.models != nil {
		return o.models.Models(endpoint)
	}
	static := live.Endpoints[endpoint].Models
	return static, len(static) > 0
}

func (o *Orchestrator) waitEndpointModels(ctx context.Context, live config.Config, endpoint string) ([]config.EndpointModel, bool) {
	if o.models != nil {
		return o.models.Wait(ctx, endpoint)
	}
	return o.endpointModels(live, endpoint)
}

func (o *Orchestrator) discoveryErr(endpoint string) string {
	if o.models == nil {
		return ""
	}
	return o.models.Err(endpoint)
}

type runModel struct {
	config.ModelRef
	ep config.ModelEndpoint
}

func (m runModel) runEndpoint() *agentapi.Endpoint {
	header, _ := m.ep.AuthHeader()
	return &agentapi.Endpoint{Name: m.Endpoint, Type: m.ep.Type, BaseURL: m.ep.EffectiveBaseURL(), AuthHeader: header, Model: m.Model}
}

// resolveRunModel picks the claim's model if offered, else the default with a
// notice. A catalog still cold after a bounded wait accepts any model.
func (o *Orchestrator) resolveRunModel(ctx context.Context, live config.Config, profile, harness, ref string) (runModel, string, error) {
	wctx, cancel := context.WithTimeout(ctx, catalogWait)
	defer cancel()
	var notice string
	if ref = strings.TrimSpace(ref); ref != "" {
		m, err := o.offeredModel(wctx, live, profile, harness, ref)
		if err == nil {
			return m, "", nil
		}
		if m, ok := o.bareModel(wctx, live, profile, harness, ref); ok {
			return m, "", nil
		}
		notice = fmt.Sprintf("model %q is not offered by this runtime; the default model is used", ref)
	}
	def := live.DefaultModelFor(profile, harness)
	m, err := live.ResolveModel(profile, harness, def)
	if err != nil {
		return runModel{}, "", fmt.Errorf("orchestrator: default model: %w", err)
	}
	return runModel{ModelRef: m, ep: live.Endpoints[m.Endpoint]}, notice, nil
}

func (o *Orchestrator) offeredModel(ctx context.Context, live config.Config, profile, harness, ref string) (runModel, error) {
	resolved, err := live.ResolveModel(profile, harness, ref)
	if err != nil {
		return runModel{}, err
	}
	m := runModel{ModelRef: resolved, ep: live.Endpoints[resolved.Endpoint]}
	if m.String() == live.DefaultModelFor(profile, harness) {
		return m, nil
	}
	if list, known := o.waitEndpointModels(ctx, live, m.Endpoint); known && !slices.ContainsFunc(list, func(e config.EndpointModel) bool { return e.ID == m.Model }) {
		return runModel{}, fmt.Errorf("endpoint %q does not list model %q", m.Endpoint, m.Model)
	}
	return m, nil
}

// bareModel maps an unprefixed model id (agents configured before endpoints)
// to the first compatible endpoint listing it.
func (o *Orchestrator) bareModel(ctx context.Context, live config.Config, profile, harness, id string) (runModel, bool) {
	if ref, ok := config.ParseModelRef(id); ok && slices.Contains(live.Profiles[profile].ModelEndpoints, ref.Endpoint) {
		return runModel{}, false
	}
	if caps, _ := agentapi.HarnessCapabilities(harness); !caps.AcceptsModelID(id) {
		return runModel{}, false
	}
	for _, ep := range live.EndpointsFor(profile, harness) {
		list, known := o.waitEndpointModels(ctx, live, ep)
		if known && slices.ContainsFunc(list, func(m config.EndpointModel) bool { return m.ID == id }) {
			return runModel{ModelRef: config.ModelRef{Endpoint: ep, Model: id}, ep: live.Endpoints[ep]}, true
		}
	}
	return runModel{}, false
}

func thinkingLabel(level string) string {
	if level == "xhigh" {
		return "Extra high"
	}
	return strings.ToUpper(level[:1]) + level[1:]
}

var serviceTierNames = map[string]string{"priority": "Fast", "default": "Standard"}

// reasoningConfig is the claim's thinking level and service tier as the run
// applies them: only values the harness accepts, the tier only on a harness
// with service tiers.
func reasoningConfig(task multicaclient.Task, harness string) (thinking, tier string) {
	caps, _ := agentapi.HarnessCapabilities(harness)
	if caps.AcceptsThinkingLevel(task.ThinkingLevel) {
		thinking = task.ThinkingLevel
	}
	if len(caps.ServiceTiers) > 0 && agentapi.IsConfigWord(task.ServiceTier) {
		tier = task.ServiceTier
	}
	return thinking, tier
}

// unsupportedFeatureNotices names the claim's features the run ignores.
func unsupportedFeatureNotices(task multicaclient.Task, harness string) []string {
	var notices []string
	if task.PluginHookTools {
		notices = append(notices, "plugin hook tools are not available on this runtime")
	}
	if task.RemoteMCPConnections {
		notices = append(notices, "remote MCP connections are not available on this runtime")
	}
	if task.CustomEnv {
		notices = append(notices, "the agent's custom environment variables are not passed on this runtime; declare credentials as agent credentials for egress")
	}
	if task.CustomArgs {
		notices = append(notices, "the agent's custom CLI arguments are not passed on this runtime")
	}
	thinking, tier := reasoningConfig(task, harness)
	if task.ThinkingLevel != "" && thinking == "" {
		notices = append(notices, fmt.Sprintf("thinking level %q is not supported by this runtime's harness; the default is used", task.ThinkingLevel))
	}
	switch caps, _ := agentapi.HarnessCapabilities(harness); {
	case task.ServiceTier == "" || tier != "":
	case len(caps.ServiceTiers) == 0:
		notices = append(notices, fmt.Sprintf("service tier %q is not supported on this runtime", task.ServiceTier))
	default:
		notices = append(notices, fmt.Sprintf("service tier %q is not a valid service tier; the default is used", task.ServiceTier))
	}
	return notices
}
