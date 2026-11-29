package agentapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"regexp"
	"slices"
	"strings"
)

// Agent harnesses.
const (
	HarnessOpenCode   = "opencode"
	HarnessClaudeCode = "claude-code"
	HarnessCodex      = "codex"
)

// Task environment the bridge sets and the agent server and image entrypoint read.
const (
	HarnessEnv = "MULTICA_AGENT_HARNESS"
	// GitAuthEnv lists the git hosts that get a credential rule, one
	// "host<TAB>header" line each. The gateway only replaces a header the
	// request carries, so the entrypoint gives git a placeholder of each.
	GitAuthEnv = "MULTICA_GIT_AUTH"
	// TokenEnv holds the task's Basic-auth token (see TaskToken).
	TokenEnv = "MULTICA_AGENT_SERVER_TOKEN"
)

// Task image layout.
const (
	// Port is the agent server's default listen port, which the bridge dials.
	Port       = 4096
	ServerPath = "/usr/local/bin/multica-agent-server"
	// EgressTrustBundle is the egress gateway's CA, projected by Substrate.
	EgressTrustBundle = "/run/ate/egress-trust-bundle/trust-bundle.pem"
)

// CredentialPlaceholder is the credential value the sandbox sends; the egress gateway replaces it.
const CredentialPlaceholder = "placeholder-injected-at-egress"

// Model endpoint API types.
const (
	EndpointAnthropic       = "anthropic"
	EndpointOpenAIResponses = "openai-responses"
	EndpointOpenAIChat      = "openai-chat"
	EndpointGoogle          = "google"
)

// MCP server types.
const (
	MCPLocal        = "local"
	MCPRemote       = "remote"
	MCPTransportSSE = "sse"
)

var (
	endpointTypes = []string{EndpointAnthropic, EndpointOpenAIResponses, EndpointOpenAIChat, EndpointGoogle}
	dnsLabel      = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	headerToken   = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
)

// EndpointTypes lists every model endpoint type.
func EndpointTypes() []string { return slices.Clone(endpointTypes) }

// DefaultAuthHeader is the header an endpoint type's API authenticates with.
func DefaultAuthHeader(endpointType string) string {
	switch endpointType {
	case EndpointAnthropic:
		return "x-api-key"
	case EndpointGoogle:
		return "x-goog-api-key"
	}
	return "Authorization"
}

// Capabilities is what a harness supports.
type Capabilities struct {
	EndpointTypes []string
	// AuthHeaders are the headers the harness CLI can send the credential
	// in, nil for any; Authorization only as a bearer token.
	AuthHeaders []string
	// ThinkingLevels are the levels the harness accepts; with anyThinkingLevel
	// they are only the ones offered, since OpenCode takes any variant its model defines.
	ThinkingLevels   []string
	anyThinkingLevel bool
	// ServiceTiers are the service tier ids offered, nil when the harness
	// has none; any config word passes through.
	ServiceTiers []string
	// AgentConfig reports whether RunConfig.Settings is applied;
	// ReservedConfigKeys are top-level keys the harness writes per run.
	AgentConfig        bool
	ReservedConfigKeys []string
	NamedAgents        bool
	// variantModels means the CLI model is "endpoint/model#variant".
	variantModels bool
}

var harnesses = map[string]Capabilities{
	HarnessOpenCode: {
		EndpointTypes:      endpointTypes,
		ThinkingLevels:     []string{"low", "medium", "high"},
		anyThinkingLevel:   true,
		AgentConfig:        true,
		ReservedConfigKeys: []string{"mcp", "skills"},
		NamedAgents:        true,
		variantModels:      true,
	},
	HarnessClaudeCode: {
		EndpointTypes:  []string{EndpointAnthropic},
		AuthHeaders:    []string{"x-api-key", "Authorization"},
		ThinkingLevels: []string{"low", "medium", "high", "xhigh", "max"},
		AgentConfig:    true,
	},
	HarnessCodex: {
		EndpointTypes:  []string{EndpointOpenAIResponses},
		AuthHeaders:    []string{"Authorization"},
		ThinkingLevels: []string{"minimal", "low", "medium", "high", "xhigh"},
		ServiceTiers:   []string{"priority", "default"},
	},
}

// Harnesses lists every harness, sorted.
func Harnesses() []string { return slices.Sorted(maps.Keys(harnesses)) }

// HarnessCapabilities reports false for an unknown harness.
func HarnessCapabilities(harness string) (caps Capabilities, ok bool) {
	caps, ok = harnesses[harness]
	return caps, ok
}

// Accepts reports whether the harness can call an endpoint of endpointType
// that authenticates with authHeader.
func (c Capabilities) Accepts(endpointType, authHeader string) bool {
	return slices.Contains(c.EndpointTypes, endpointType) &&
		(c.AuthHeaders == nil || slices.ContainsFunc(c.AuthHeaders, func(h string) bool { return strings.EqualFold(h, authHeader) }))
}

// AcceptsAnyEndpoint reports whether the harness calls every endpoint type
// with any auth header.
func (c Capabilities) AcceptsAnyEndpoint() bool {
	return len(c.EndpointTypes) == len(endpointTypes) && c.AuthHeaders == nil
}

// AcceptsThinkingLevel reports whether the harness accepts level.
func (c Capabilities) AcceptsThinkingLevel(level string) bool {
	if c.anyThinkingLevel {
		return IsConfigWord(level)
	}
	return slices.Contains(c.ThinkingLevels, level)
}

// AcceptsModelID reports whether the harness can name model id: one taking
// "endpoint/model#variant" reads '#' as its variant separator.
func (c Capabilities) AcceptsModelID(id string) bool {
	return !c.variantModels || !strings.Contains(id, "#")
}

// Requirement describes the endpoints the harness accepts.
func (c Capabilities) Requirement() string {
	if c.AcceptsAnyEndpoint() {
		return "any model endpoint"
	}
	headers := make([]string, 0, len(c.AuthHeaders))
	for _, h := range c.AuthHeaders {
		if strings.EqualFold(h, "Authorization") {
			h = "an Authorization bearer token"
		}
		headers = append(headers, h)
	}
	s := "an " + strings.Join(c.EndpointTypes, " or ") + " endpoint"
	if len(headers) > 0 {
		s += " authenticated by " + strings.Join(headers, " or ")
	}
	return s
}

// TaskToken derives a task's agent server token from the bridge's key, so a
// task's env grants access to that task alone.
func TaskToken(key, atespace, task string) string {
	m := hmac.New(sha256.New, []byte(key))
	m.Write([]byte(atespace + "/" + task))
	return hex.EncodeToString(m.Sum(nil))
}
