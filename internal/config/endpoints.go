package config

import (
	"cmp"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"unicode"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/egress"
)

// ModelEndpoint is one model API the bridge routes runs to. The gateway
// injects its credential; the sandbox only sees a placeholder.
type ModelEndpoint struct {
	Type string `json:"type"`
	// BaseURL defaults per type: anthropic without /v1, openai-* with /v1,
	// google with /v1beta. https only, without userinfo, query or fragment.
	BaseURL string       `json:"base_url,omitempty"`
	Auth    EndpointAuth `json:"auth"`
	// Models is a static catalog; when set the endpoint is never discovered.
	Models []EndpointModel `json:"models,omitempty"`
	// Include filters discovered model ids by path.Match globs ('*' does not match '/').
	Include []string `json:"include,omitempty"`
}

// EndpointAuth is the credential the gateway injects for an endpoint. Empty
// fields default per type, to EndpointCredentialRef's Secret and key.
type EndpointAuth struct {
	Header     string  `json:"header,omitempty"`
	Prefix     *string `json:"prefix,omitempty"`
	SecretName string  `json:"secret_name,omitempty"`
	SecretKey  string  `json:"secret_key,omitempty"`
}

// EndpointModel is a static catalog entry.
type EndpointModel struct {
	ID    string `json:"id"`
	Label string `json:"label,omitempty"`
}

// EffectiveBaseURL applies the type's default and drops a trailing slash.
func (e ModelEndpoint) EffectiveBaseURL() string {
	if u := strings.TrimRight(strings.TrimSpace(e.BaseURL), "/"); u != "" {
		return u
	}
	switch e.Type {
	case agentapi.EndpointAnthropic:
		return "https://api.anthropic.com"
	case agentapi.EndpointOpenAIResponses, agentapi.EndpointOpenAIChat:
		return "https://api.openai.com/v1"
	case agentapi.EndpointGoogle:
		return "https://generativelanguage.googleapis.com/v1beta"
	}
	return ""
}

// Host is the normalized hostname of the base URL.
func (e ModelEndpoint) Host() string {
	return URLHost(e.EffectiveBaseURL())
}

// AuthHeader is the header and value prefix the gateway replaces.
func (e ModelEndpoint) AuthHeader() (header, prefix string) {
	header = cmp.Or(strings.TrimSpace(e.Auth.Header), agentapi.DefaultAuthHeader(e.Type))
	return header, egress.AuthPrefix(header, e.Auth.Prefix, false)
}

func sameCredential(a, b CredentialSecret) bool {
	return strings.EqualFold(a.Header, b.Header) && a.Prefix == b.Prefix && a.Secret == b.Secret
}

// CompatibleWith reports whether harness can call the endpoint: its API type
// and the header the gateway replaces, where a harness limited to some headers
// sends Authorization only as a bearer token.
func (e ModelEndpoint) CompatibleWith(harness string) bool {
	caps, ok := agentapi.HarnessCapabilities(harness)
	header, prefix := e.AuthHeader()
	if !ok || !caps.Accepts(e.Type, header) {
		return false
	}
	return caps.AuthHeaders == nil || !strings.EqualFold(header, "Authorization") || prefix == "Bearer "
}

// multicaHarnesses is each harness's Multica display name and provider type,
// which picks Multica's model and thinking pickers.
var multicaHarnesses = map[string]struct{ label, provider string }{
	agentapi.HarnessOpenCode:   {"OpenCode", "opencode"},
	agentapi.HarnessClaudeCode: {"Claude Code", "claude"},
	agentapi.HarnessCodex:      {"Codex", "codex"},
}

// HarnessLabel is the Multica display name of harness.
func HarnessLabel(harness string) string {
	return cmp.Or(multicaHarnesses[harness].label, harness)
}

// HarnessProvider is the Multica provider type of harness.
func HarnessProvider(harness string) string {
	return cmp.Or(multicaHarnesses[harness].provider, harness)
}

// ProfileHarnesses is the profile's allowlist, else every harness with a
// compatible endpoint.
func (c Config) ProfileHarnesses(profile string) []string {
	p, ok := c.Profiles[profile]
	if !ok {
		return nil
	}
	if len(p.Harnesses) > 0 {
		out := slices.Clone(p.Harnesses)
		slices.Sort(out)
		return slices.Compact(out)
	}
	var out []string
	for _, h := range agentapi.Harnesses() {
		if len(c.EndpointsFor(profile, h)) > 0 {
			out = append(out, h)
		}
	}
	return out
}

// EndpointsFor is the profile's endpoints harness can use, in profile order.
func (c Config) EndpointsFor(profile, harness string) []string {
	var out []string
	for _, name := range c.Profiles[profile].ModelEndpoints {
		if e, ok := c.Endpoints[name]; ok && e.CompatibleWith(harness) {
			out = append(out, name)
		}
	}
	return out
}

// ModelRef is an "endpoint/model" reference, split on the first slash: model
// ids may contain slashes ("z-ai/glm-5").
type ModelRef struct {
	Endpoint string
	Model    string
}

// ParseModelRef requires both parts non-empty.
func ParseModelRef(s string) (ref ModelRef, ok bool) {
	endpoint, model, found := strings.Cut(s, "/")
	if !found || endpoint == "" || model == "" {
		return ModelRef{}, false
	}
	return ModelRef{Endpoint: endpoint, Model: model}, true
}

func (r ModelRef) String() string { return r.Endpoint + "/" + r.Model }

// StripVariant drops a "#variant" suffix.
func StripVariant(model string) string {
	model, _, _ = strings.Cut(model, "#")
	return model
}

// ResolveModel checks harness may use ref's endpoint and model id.
func (c Config) ResolveModel(profile, harness, ref string) (ModelRef, error) {
	m, ok := ParseModelRef(strings.TrimSpace(ref))
	if !ok {
		return ModelRef{}, fmt.Errorf("model %q is not endpoint/model", ref)
	}
	if caps, _ := agentapi.HarnessCapabilities(harness); !caps.AcceptsModelID(m.Model) {
		return ModelRef{}, fmt.Errorf("model %q: OpenCode reads '#' as a variant separator", ref)
	}
	if !slices.Contains(c.Profiles[profile].ModelEndpoints, m.Endpoint) {
		return ModelRef{}, fmt.Errorf("model %q: endpoint %q is not one of profile %q's model_endpoints", ref, m.Endpoint, profile)
	}
	if !slices.Contains(c.EndpointsFor(profile, harness), m.Endpoint) {
		return ModelRef{}, fmt.Errorf("model %q: endpoint %q is not compatible with harness %s", ref, m.Endpoint, harness)
	}
	return m, nil
}

// DefaultModelFor is default_models[harness], else a compatible
// default_model, else the first static model of the first compatible endpoint.
func (c Config) DefaultModelFor(profile, harness string) string {
	p := c.Profiles[profile]
	if m := p.DefaultModels[harness]; m != "" {
		return m
	}
	if _, err := c.ResolveModel(profile, harness, p.DefaultModel); err == nil {
		return p.DefaultModel
	}
	if eps := c.EndpointsFor(profile, harness); len(eps) > 0 {
		if models := c.Endpoints[eps[0]].Models; len(models) > 0 {
			return eps[0] + "/" + models[0].ID
		}
	}
	return ""
}

func (e ModelEndpoint) normalized() ModelEndpoint {
	e.Type = strings.ToLower(strings.TrimSpace(e.Type))
	e.BaseURL = strings.TrimSpace(e.BaseURL)
	e.Auth.Header = strings.TrimSpace(e.Auth.Header)
	e.Auth.SecretName = strings.TrimSpace(e.Auth.SecretName)
	e.Auth.SecretKey = strings.TrimSpace(e.Auth.SecretKey)
	for i := range e.Models {
		e.Models[i].ID = strings.TrimSpace(e.Models[i].ID)
		e.Models[i].Label = strings.TrimSpace(e.Models[i].Label)
	}
	return e
}

func validateEndpoint(name string, e ModelEndpoint) error {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("model_endpoints: endpoint %q %s", name, fmt.Sprintf(format, args...))
	}
	if !egress.IsDNSLabel(name) {
		return fmt.Errorf("model_endpoints: endpoint name %q must be a DNS label (lowercase alphanumerics and '-', at most 63)", name)
	}
	if types := agentapi.EndpointTypes(); !slices.Contains(types, e.Type) {
		return fail("type %q must be one of %s", e.Type, strings.Join(types, ", "))
	}
	if e.BaseURL != "" {
		if _, err := egress.CheckEndpointURL(e.BaseURL); err != nil {
			return fail("base_url: %v", err)
		}
		if e.Type == agentapi.EndpointAnthropic && strings.HasSuffix(e.EffectiveBaseURL(), "/v1") {
			return fail("base_url %q must not end in /v1: anthropic endpoints take the ANTHROPIC_BASE_URL form, and the harness appends /v1 itself", e.BaseURL)
		}
	}
	if e.Auth.Header != "" && !egress.IsHeaderName(e.Auth.Header) {
		return fail("auth.header %q is not a valid header name", e.Auth.Header)
	}
	if egress.IsReservedHeader(e.Auth.Header) {
		return fail("auth.header %q is reserved; use the header the provider authenticates with", e.Auth.Header)
	}
	if e.Auth.Prefix != nil && strings.ContainsFunc(*e.Auth.Prefix, func(r rune) bool { return r < 0x20 || r > 0x7e }) {
		return fail("auth.prefix must be printable ASCII")
	}
	if len(e.Models) > 0 && len(e.Include) > 0 {
		return fail("sets both models and include; include filters discovered models, which a static models list turns off")
	}
	seen := map[string]bool{}
	for i, m := range e.Models {
		if m.ID == "" {
			return fail("models[%d] has no id", i)
		}
		if err := agentapi.ValidateModel(m.ID); err != nil {
			return fail("models[%d]: %v", i, err)
		}
		if strings.ContainsFunc(m.Label, unicode.IsControl) {
			return fail("models[%d] %q label contains a control character", i, m.ID)
		}
		if strings.Contains(m.ID, "#") {
			return fail("models[%d] %q contains '#', which OpenCode reads as a variant separator", i, m.ID)
		}
		if seen[m.ID] {
			return fail("lists model %q twice", m.ID)
		}
		seen[m.ID] = true
	}
	for i, glob := range e.Include {
		if _, err := path.Match(glob, ""); glob == "" || err != nil {
			return fail("include[%d] %q is not a valid glob", i, glob)
		}
	}
	return nil
}

func (c *Config) validateProfileModels(name string, p Profile) error {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("provider_profiles: profile %q %s", name, fmt.Sprintf(format, args...))
	}
	if len(p.ModelEndpoints) == 0 {
		return fail("has no model_endpoints")
	}
	hosts := map[string]string{}
	for i, ep := range p.ModelEndpoints {
		e, ok := c.Endpoints[ep]
		if !ok {
			return fail("model_endpoints[%d] %q is not a declared model endpoint", i, ep)
		}
		if slices.Index(p.ModelEndpoints, ep) != i {
			return fail("lists model endpoint %q twice", ep)
		}
		if prev, ok := hosts[e.Host()]; ok {
			ns := c.Credentials.Namespace
			if !sameCredential(EndpointSecret(ns, prev, c.Endpoints[prev]), EndpointSecret(ns, ep, e)) {
				return fail("model endpoints %q and %q share host %q but not its credential; the gateway takes one credential rule per hostname, so give both the same auth header, prefix, secret_name and secret_key", prev, ep, e.Host())
			}
			continue
		}
		hosts[e.Host()] = ep
	}
	for _, h := range p.Harnesses {
		caps, ok := agentapi.HarnessCapabilities(h)
		if !ok {
			return fail("harness %q must be one of %s", h, strings.Join(agentapi.Harnesses(), ", "))
		}
		if len(c.EndpointsFor(name, h)) == 0 {
			return fail("harness %s has no compatible model endpoint (needs %s)", h, caps.Requirement())
		}
	}
	harnesses := c.ProfileHarnesses(name)
	if len(harnesses) == 0 {
		return fail("model_endpoints are compatible with no harness")
	}
	if p.DefaultModel != "" {
		m, ok := ParseModelRef(p.DefaultModel)
		if !ok {
			return fail("default_model %q is not endpoint/model", p.DefaultModel)
		}
		if !slices.Contains(p.ModelEndpoints, m.Endpoint) {
			return fail("default_model %q: endpoint %q is not one of the profile's model_endpoints", p.DefaultModel, m.Endpoint)
		}
	}
	for _, h := range slices.Sorted(maps.Keys(p.DefaultModels)) {
		if !slices.Contains(harnesses, h) {
			return fail("default_models key %q is not one of the profile's harnesses (%s)", h, strings.Join(harnesses, ", "))
		}
		if _, err := c.ResolveModel(name, h, p.DefaultModels[h]); err != nil {
			return fail("default_models[%s]: %v", h, err)
		}
	}
	// Discovery order is the provider's, so it gives no stable default.
	for _, h := range harnesses {
		if c.DefaultModelFor(name, h) == "" {
			first := c.EndpointsFor(name, h)[0]
			return fail("harness %s needs a default model: its first compatible endpoint %q discovers its models; set default_models[%s] or a default_model it may use, or give %q a static models list",
				h, first, h, first)
		}
	}
	for _, h := range slices.Sorted(maps.Keys(p.AgentConfig)) {
		if !slices.Contains(harnesses, h) {
			return fail("agent_config key %q is not one of the profile's harnesses (%s)", h, strings.Join(harnesses, ", "))
		}
		if err := validateAgentConfig(name, h, p.AgentConfig[h]); err != nil {
			return err
		}
	}
	if len(p.Agents) > 0 && !slices.ContainsFunc(harnesses, func(h string) bool {
		caps, _ := agentapi.HarnessCapabilities(h)
		return caps.NamedAgents
	}) {
		return fail("agents is only supported by the opencode harness, which the profile does not run")
	}
	return nil
}
