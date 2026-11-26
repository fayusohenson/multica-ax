// Package config loads and validates the bridge configuration from
// environment variables and a strict JSON config file.
package config

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

// Profile describes a Multica agent profile.
type Profile struct {
	// Harness selects the agent CLI: "opencode" (default), "claude-code" or
	// "codex".
	Harness string `json:"harness,omitempty"`
	// TaskImage overrides ax.task_image for this profile's tasks; it must
	// carry the harness's agent server.
	TaskImage     string   `json:"task_image,omitempty"`
	Model         string   `json:"model"`          // required; "provider/id" or a bare model id
	Agents        []string `json:"agents"`         // opencode agent names
	GitHosts      []string `json:"git_hosts"`      // default ["github.com","api.github.com"]
	ModelProvider string   `json:"model_provider"` // family name ("anthropic") or a custom hostname

	// GitAuth overrides the credential of git hosts, keyed by a GitHosts
	// entry: the header and prefix (default "Authorization: Basic ") and the
	// Secret (default multica-<profile>-git-<host>, key "token").
	GitAuth map[string]HostAuth `json:"git_auth,omitempty"`

	// ModelAuthHeader and ModelAuthPrefix override the provider's default
	// egress credential header and prefix.
	ModelAuthHeader string `json:"model_auth_header,omitempty"`
	ModelAuthPrefix string `json:"model_auth_prefix,omitempty"`

	// MCPHosts allowlists hosts agent-configured remote MCP servers may reach.
	MCPHosts []string `json:"mcp_hosts,omitempty"`
	// MCPLocal allows agent-configured local (command) MCP servers.
	MCPLocal bool `json:"mcp_local,omitempty"`
	// MCPServers are operator-owned remote MCP servers; their hosts are
	// implicitly allowlisted, and they win name collisions with agent servers.
	MCPServers map[string]MCPServer `json:"mcp_servers,omitempty"`
	// MCPAuth declares gateway-injected credentials, keyed by MCP host.
	MCPAuth map[string]HostAuth `json:"mcp_auth,omitempty"`
	// MCPShareModelHost lets MCP traffic to the model host ride the model rule.
	MCPShareModelHost bool `json:"mcp_share_model_host,omitempty"`

	// AgentConfig is a harness-native config fragment applied every run:
	// merged into opencode.json for OpenCode, passed as --settings for Claude
	// Code. Hygiene only, not a security boundary.
	AgentConfig json.RawMessage `json:"agent_config,omitempty"`

	// WebTools is "builtin" (default) or "off", which turns off the
	// harness's own URL-fetch and web-search tools, e.g. in favour of MCP ones.
	WebTools string `json:"web_tools,omitempty"`

	// Debug sets spec.debug on the profile's tasks, so cluster admins with
	// `ax ssh` access can open a shell in the sandbox.
	Debug bool `json:"debug,omitempty"`

	// RuntimeName is the Multica display name of the profile's runtime;
	// empty means "<harness label> (AX, <profile>)".
	RuntimeName string `json:"runtime_name,omitempty"`

	// NetworkProfile selects the pass-through egress preset: "developer"
	// (default) or "locked".
	NetworkProfile string `json:"network_profile,omitempty"`
	// AllowedHosts adds pass-through hosts on top of the preset.
	AllowedHosts []string `json:"allowed_hosts,omitempty"`
	// BlockedHosts removes hosts from the preset and from AllowedHosts.
	BlockedHosts []string `json:"blocked_hosts,omitempty"`

	// ExtraGatewayRules are raw ateapi.v1.EgressRule JSON objects appended to
	// the derived rules. They may not touch a host with a credentialed rule.
	ExtraGatewayRules []json.RawMessage `json:"extra_gateway_rules,omitempty"`
	// ExtraRules is the parsed form of ExtraGatewayRules, populated by Load.
	ExtraRules []*ateapipb.EgressRule `json:"-"`
}

// Agent harnesses.
const (
	HarnessOpenCode   = "opencode"
	HarnessClaudeCode = "claude-code"
	HarnessCodex      = "codex"
)

// Network profile presets.
const (
	NetworkProfileDeveloper = "developer"
	NetworkProfileLocked    = "locked"
)

// Web tools settings.
const (
	WebToolsBuiltin = "builtin"
	WebToolsOff     = agentapi.WebToolsOff
)

// DefaultBridgeName is the runtime name when multica.bridge_name is unset.
const DefaultBridgeName = "Multica AX"

// DefaultJournalPath is the sqlite journal when journal.path is unset.
const DefaultJournalPath = "/var/lib/multica-ax/journal.db"

// MCPServer is one operator-owned remote MCP server (https only).
type MCPServer struct {
	URL string `json:"url"`
}

// HostAuth declares a gateway-injected credential for one host (mcp_auth,
// git_auth). An empty Header means "Authorization" with the field's default
// prefix; SecretName and SecretKey override the deterministic Secret
// reference.
type HostAuth struct {
	Header     string `json:"header,omitempty"`
	Prefix     string `json:"prefix,omitempty"`
	SecretName string `json:"secret_name,omitempty"`
	SecretKey  string `json:"secret_key,omitempty"`
}

// HostCredential is an egress credential the gateway injects on requests to
// Host. An empty Header means "Authorization" with the "Bearer " prefix.
// SecretName and SecretKey override the deterministic Secret reference.
type HostCredential struct {
	Host       string `json:"host"`
	Header     string `json:"header,omitempty"`
	Prefix     string `json:"prefix,omitempty"`
	SecretName string `json:"secret_name,omitempty"`
	SecretKey  string `json:"secret_key,omitempty"`
}

// Binding holds agent-scoped credentials for a Multica agent ID.
type Binding struct {
	// Credentials apply only to runs of this agent.
	Credentials []HostCredential `json:"credentials,omitempty"`
}

// Config is the top-level runtime configuration.
type Config struct {
	Multica struct {
		ServerURL      string `json:"server_url"`
		Token          string `json:"token"`
		WorkspaceID    string `json:"workspace_id"`
		BridgeName     string `json:"bridge_name"`     // default "Multica AX"
		MaxConcurrency int    `json:"max_concurrency"` // default 3
	} `json:"multica"`
	AX struct {
		ServerEndpoint string        `json:"server_endpoint"` // AX_SERVER_ENDPOINT, host:port
		Atespace       string        `json:"atespace"`        // AX_ATESPACE
		TaskImage      string        `json:"task_image"`      // AX_TASK_IMAGE, digest-pinned
		TaskMemoryMB   int32         `json:"task_memory_mb"`  // default 2048
		TaskCPUMillis  int32         `json:"task_cpu_millis"` // default 2000
		TaskTTL        time.Duration `json:"task_ttl"`        // AX_TASK_TTL, default 168h
		RunDeadline    time.Duration `json:"run_deadline"`    // AX_RUN_DEADLINE, default 1h
	} `json:"ax"`
	Atenet struct {
		RouterEndpoint       string `json:"router_endpoint"`         // ATENET_ROUTER_ENDPOINT, http(s) URL
		RouterCAFile         string `json:"router_ca_file"`          // default: system roots
		RouterClientCertFile string `json:"router_client_cert_file"` // default: none
		RouterClientKeyFile  string `json:"router_client_key_file"`  // default: none
		RouterServerName     string `json:"router_server_name"`      // default: the endpoint host
	} `json:"atenet"`
	Credentials struct {
		Namespace          string `json:"namespace"`           // CREDENTIAL_NAMESPACE
		ProviderNamespace  string `json:"provider_namespace"`  // default "ate-system"
		ProviderDeployment string `json:"provider_deployment"` // default "k8s-credential-provider"
	} `json:"credentials"`
	Journal struct {
		Backend     string `json:"backend"` // "sqlite" (default) | "postgres"
		Path        string `json:"path"`    // default "/var/lib/multica-ax/journal.db"
		PostgresURL string `json:"postgres_url"`
	} `json:"journal"`
	// AgentServerPassword comes from MULTICA_AGENT_SERVER_PASSWORD only; it is
	// kept here so a reload can detect rotation.
	AgentServerPassword string             `json:"-"`
	Profiles            map[string]Profile `json:"provider_profiles"` // required
	Bindings            map[string]Binding `json:"agent_bindings"`
}

// fileConfig mirrors Config with string and pointer fields so unset JSON keys
// are distinguishable from zero values.
type fileConfig struct {
	Multica *struct {
		ServerURL      string          `json:"server_url"`
		Token          json.RawMessage `json:"token"`
		WorkspaceID    string          `json:"workspace_id"`
		BridgeName     string          `json:"bridge_name"`
		MaxConcurrency *int            `json:"max_concurrency"`
	} `json:"multica"`
	AX *struct {
		ServerEndpoint string `json:"server_endpoint"`
		Atespace       string `json:"atespace"`
		TaskImage      string `json:"task_image"`
		TaskMemoryMB   *int32 `json:"task_memory_mb"`
		TaskCPUMillis  *int32 `json:"task_cpu_millis"`
		TaskTTL        string `json:"task_ttl"`
		RunDeadline    string `json:"run_deadline"`
	} `json:"ax"`
	Atenet *struct {
		RouterEndpoint       string `json:"router_endpoint"`
		RouterCAFile         string `json:"router_ca_file"`
		RouterClientCertFile string `json:"router_client_cert_file"`
		RouterClientKeyFile  string `json:"router_client_key_file"`
		RouterServerName     string `json:"router_server_name"`
	} `json:"atenet"`
	Credentials *struct {
		Namespace          string `json:"namespace"`
		ProviderNamespace  string `json:"provider_namespace"`
		ProviderDeployment string `json:"provider_deployment"`
	} `json:"credentials"`
	Journal *struct {
		Backend     string          `json:"backend"`
		Path        string          `json:"path"`
		PostgresURL json.RawMessage `json:"postgres_url"`
	} `json:"journal"`
	Profiles map[string]Profile `json:"provider_profiles"`
	Bindings map[string]Binding `json:"agent_bindings"`
}

// topLevelKeys is the allowlist of top-level JSON config keys.
var topLevelKeys = map[string]bool{
	"multica":           true,
	"ax":                true,
	"atenet":            true,
	"credentials":       true,
	"journal":           true,
	"provider_profiles": true,
	"agent_bindings":    true,
}

var defaultGitHosts = []string{"github.com", "api.github.com"}

// digestPinned is the image reference form AX accepts: a repository pinned
// by a lowercase sha256 digest. The CRD patterns for task images repeat it.
var digestPinned = regexp.MustCompile(`^[^\s@]+@sha256:[0-9a-f]{64}$`)

// ValidDigest reports whether image is pinned as "<ref>@sha256:<64 lowercase
// hex>"; the server rejects uppercase digests.
func ValidDigest(image string) bool {
	return digestPinned.MatchString(image)
}

// maxAgentConfigBytes caps the agent_config fragment written into every run.
const maxAgentConfigBytes = 64 << 10

// agentConfigReservedKeys are opencode.json keys the bridge rewrites per run.
var agentConfigReservedKeys = []string{"mcp", "skills"}

func defaultConfig() Config {
	cfg := Config{}
	cfg.Multica.BridgeName = DefaultBridgeName
	cfg.Multica.MaxConcurrency = 3
	cfg.AX.TaskTTL = 168 * time.Hour
	cfg.AX.RunDeadline = time.Hour
	cfg.AX.TaskMemoryMB = 2048
	cfg.AX.TaskCPUMillis = 2000
	cfg.Credentials.ProviderNamespace = "ate-system"
	cfg.Credentials.ProviderDeployment = "k8s-credential-provider"
	cfg.Journal.Backend = "sqlite"
	cfg.Journal.Path = DefaultJournalPath
	cfg.Profiles = map[string]Profile{}
	cfg.Bindings = map[string]Binding{}
	return cfg
}

// Load builds the configuration from defaults, then env (KEY=VALUE pairs),
// then the optional JSON config file, and validates the result. Unknown JSON
// keys are rejected.
func Load(env []string, jsonConfig []byte) (Config, error) {
	cfg := defaultConfig()
	if err := cfg.applyEnv(env); err != nil {
		return Config{}, err
	}
	if len(jsonConfig) > 0 {
		if err := cfg.applyFile(jsonConfig); err != nil {
			return Config{}, err
		}
	}
	for name, p := range cfg.Profiles {
		cfg.Profiles[name] = p.normalized()
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c *Config) applyEnv(env []string) error {
	vars := make(map[string]string, len(env))
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			vars[k] = v
		}
	}

	strs := map[string]*string{
		"MULTICA_SERVER_URL":             &c.Multica.ServerURL,
		"MULTICA_TOKEN":                  &c.Multica.Token,
		"MULTICA_WORKSPACE_ID":           &c.Multica.WorkspaceID,
		"MULTICA_BRIDGE_NAME":            &c.Multica.BridgeName,
		"ATENET_ROUTER_ENDPOINT":         &c.Atenet.RouterEndpoint,
		"ATENET_ROUTER_CA_FILE":          &c.Atenet.RouterCAFile,
		"ATENET_ROUTER_CLIENT_CERT_FILE": &c.Atenet.RouterClientCertFile,
		"ATENET_ROUTER_CLIENT_KEY_FILE":  &c.Atenet.RouterClientKeyFile,
		"ATENET_ROUTER_SERVER_NAME":      &c.Atenet.RouterServerName,
		"CREDENTIAL_NAMESPACE":           &c.Credentials.Namespace,
		"CREDENTIAL_PROVIDER_NAMESPACE":  &c.Credentials.ProviderNamespace,
		"CREDENTIAL_PROVIDER_DEPLOYMENT": &c.Credentials.ProviderDeployment,
		"AX_TASK_IMAGE":                  &c.AX.TaskImage,
		"AX_SERVER_ENDPOINT":             &c.AX.ServerEndpoint,
		"AX_ATESPACE":                    &c.AX.Atespace,
		"JOURNAL_BACKEND":                &c.Journal.Backend,
		"JOURNAL_PATH":                   &c.Journal.Path,
		"JOURNAL_POSTGRES_URL":           &c.Journal.PostgresURL,
		"MULTICA_AGENT_SERVER_PASSWORD":  &c.AgentServerPassword,
	}
	// Empty variables are ignored: Helm often renders unset values as "".
	for key, dst := range strs {
		if v := vars[key]; v != "" {
			*dst = v
		}
	}

	if v := vars["MAX_CONCURRENCY"]; v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid MAX_CONCURRENCY %q: %w", v, err)
		}
		c.Multica.MaxConcurrency = n
	}
	for _, e := range []struct {
		key string
		dst *int32
	}{
		{"AX_TASK_MEMORY_MB", &c.AX.TaskMemoryMB},
		{"AX_TASK_CPU_MILLIS", &c.AX.TaskCPUMillis},
	} {
		if v := vars[e.key]; v != "" {
			n, err := strconv.ParseInt(v, 10, 32)
			if err != nil {
				return fmt.Errorf("invalid %s %q: %w", e.key, v, err)
			}
			*e.dst = int32(n)
		}
	}
	for _, e := range []struct {
		key string
		dst *time.Duration
	}{
		{"AX_TASK_TTL", &c.AX.TaskTTL},
		{"AX_RUN_DEADLINE", &c.AX.RunDeadline},
	} {
		if v := vars[e.key]; v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				return fmt.Errorf("invalid %s %q: %w", e.key, v, err)
			}
			*e.dst = d
		}
	}
	return nil
}

func (c *Config) applyFile(data []byte) error {
	// Check top-level keys first so an unknown key is reported regardless of
	// errors elsewhere in the document.
	var top map[string]json.RawMessage
	if err := json.NewDecoder(bytes.NewReader(data)).Decode(&top); err != nil {
		return err
	}
	if err := checkRemovedKeys(top); err != nil {
		return err
	}
	for k := range top {
		if !topLevelKeys[k] {
			return fmt.Errorf("unknown config key %q", k)
		}
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var fc fileConfig
	if err := dec.Decode(&fc); err != nil {
		return mapJSONError(err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("trailing data after JSON config")
	}

	// The file is usually a ConfigMap, so secrets are rejected even when
	// empty: their presence invites a real value pasted in later.
	if fc.Multica != nil && fc.Multica.Token != nil {
		return errors.New("multica.token is not allowed in the config file; set MULTICA_TOKEN in the environment")
	}
	if fc.Journal != nil && fc.Journal.PostgresURL != nil {
		return errors.New("journal.postgres_url is not allowed in the config file; set JOURNAL_POSTGRES_URL in the environment")
	}

	if m := fc.Multica; m != nil {
		override(&c.Multica.ServerURL, m.ServerURL)
		override(&c.Multica.WorkspaceID, m.WorkspaceID)
		override(&c.Multica.BridgeName, m.BridgeName)
		if m.MaxConcurrency != nil {
			c.Multica.MaxConcurrency = *m.MaxConcurrency
		}
	}
	if a := fc.Atenet; a != nil {
		override(&c.Atenet.RouterEndpoint, a.RouterEndpoint)
		override(&c.Atenet.RouterCAFile, a.RouterCAFile)
		override(&c.Atenet.RouterClientCertFile, a.RouterClientCertFile)
		override(&c.Atenet.RouterClientKeyFile, a.RouterClientKeyFile)
		override(&c.Atenet.RouterServerName, a.RouterServerName)
	}
	if cr := fc.Credentials; cr != nil {
		override(&c.Credentials.Namespace, cr.Namespace)
		override(&c.Credentials.ProviderNamespace, cr.ProviderNamespace)
		override(&c.Credentials.ProviderDeployment, cr.ProviderDeployment)
	}
	if ax := fc.AX; ax != nil {
		override(&c.AX.ServerEndpoint, ax.ServerEndpoint)
		override(&c.AX.Atespace, ax.Atespace)
		override(&c.AX.TaskImage, ax.TaskImage)
		if ax.TaskMemoryMB != nil {
			c.AX.TaskMemoryMB = *ax.TaskMemoryMB
		}
		if ax.TaskCPUMillis != nil {
			c.AX.TaskCPUMillis = *ax.TaskCPUMillis
		}
		if ax.TaskTTL != "" {
			d, err := time.ParseDuration(ax.TaskTTL)
			if err != nil {
				return fmt.Errorf("invalid duration for ax.task_ttl: %w", err)
			}
			c.AX.TaskTTL = d
		}
		if ax.RunDeadline != "" {
			d, err := time.ParseDuration(ax.RunDeadline)
			if err != nil {
				return fmt.Errorf("invalid duration for ax.run_deadline: %w", err)
			}
			c.AX.RunDeadline = d
		}
	}
	if j := fc.Journal; j != nil {
		override(&c.Journal.Backend, j.Backend)
		override(&c.Journal.Path, j.Path)
	}
	if fc.Profiles != nil {
		c.Profiles = fc.Profiles
	}
	if fc.Bindings != nil {
		c.Bindings = fc.Bindings
	}
	return nil
}

// checkRemovedKeys rejects a key dropped with the single legacy runtime,
// naming what replaced it. Malformed sections are left for the strict decode.
func checkRemovedKeys(top map[string]json.RawMessage) error {
	removed := func(key, replacement string) error {
		return fmt.Errorf("config key %q was removed: %s", key, replacement)
	}
	if _, ok := top["default_profile"]; ok {
		return removed("default_profile", "every claim runs with the profile of the runtime it arrived on")
	}
	var multica map[string]json.RawMessage
	if json.Unmarshal(top["multica"], &multica) == nil {
		for _, k := range []struct{ key, replacement string }{
			{"native_runtimes", "every profile always registers its own runtime"},
			{"legacy_runtime", "the single runtime is gone; bind agents to the runtime of their profile"},
			{"provider", "each runtime is typed by its profile's harness (opencode, claude, codex)"},
		} {
			if _, ok := multica[k.key]; ok {
				return removed("multica."+k.key, k.replacement)
			}
		}
	}
	var bindings map[string]map[string]json.RawMessage
	if json.Unmarshal(top["agent_bindings"], &bindings) == nil {
		for _, agentID := range slices.Sorted(maps.Keys(bindings)) {
			if _, ok := bindings[agentID]["profile"]; ok {
				return removed("agent_bindings."+agentID+".profile", "an agent runs with the profile of the runtime it is bound to")
			}
		}
	}
	return nil
}

// override sets *dst to v unless v is empty.
func override(dst *string, v string) {
	if v != "" {
		*dst = v
	}
}

// NormalizeHost lowercases and trims a hostname (or other case-insensitive
// identifier); hosts match case-insensitively on the wire.
func NormalizeHost(h string) string {
	return strings.ToLower(strings.TrimSpace(h))
}

// MulticaEgressHost returns the host of serverURL that tasks reach through
// an egress gateway rule. It is "", with the reason, when the host cannot be
// a rule: loopback and IP hosts resolve on the gateway itself, so a task
// cannot reach them through it.
func MulticaEgressHost(serverURL string) (host, reason string) {
	host = URLHost(serverURL)
	if host == "" {
		return "", "it has no parseable host"
	}
	if reason := deniedRuleHost(host, true); reason != "" {
		return "", reason
	}
	return host, ""
}

// MulticaEgressPort returns the port tasks reach the https serverURL on, or
// 0 for the default 443.
func MulticaEgressPort(serverURL string) int32 {
	u, err := url.Parse(strings.TrimSpace(serverURL))
	if err != nil {
		return 0
	}
	if p, err := strconv.ParseInt(u.Port(), 10, 32); err == nil && p != 443 {
		return int32(p)
	}
	return 0
}

// CheckServerURL checks a Multica server URL. The token it carries is a
// bearer credential, so it must be https; plain http is allowed only on
// loopback, for local development.
// Errors never echo userinfo or an unparseable URL.
func CheckServerURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("not a valid URL")
	}
	userinfo := u.User != nil
	u.User = nil
	if u.Host == "" || userinfo {
		return fmt.Errorf("%q is not an absolute URL with a host and no credentials", u)
	}
	if u.Scheme != "https" && (u.Scheme != "http" || !LoopbackHost(u.Hostname())) {
		return fmt.Errorf("%q must be https (http is only allowed on loopback)", u)
	}
	// The host and port become an egress gateway rule.
	if strings.HasSuffix(u.Hostname(), ".") {
		return fmt.Errorf("%q must not end its host with a dot", u)
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return fmt.Errorf("%q has an invalid port", u)
		}
	}
	return nil
}

// URLHost returns the normalized hostname (no port) of rawURL, or "" when it
// has none.
func URLHost(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	return NormalizeHost(u.Hostname())
}

// normalizeHosts normalizes every entry, keeping empty results so validate
// can reject them instead of silently dropping a typo.
func normalizeHosts(hosts []string) []string {
	if len(hosts) == 0 {
		return nil
	}
	out := make([]string, len(hosts))
	for i, h := range hosts {
		out[i] = NormalizeHost(h)
	}
	return out
}

// normalized applies defaults and canonicalizes host-valued fields.
func (p Profile) normalized() Profile {
	p.Harness = strings.ToLower(strings.TrimSpace(p.Harness))
	if p.Harness == "" {
		p.Harness = HarnessOpenCode
	}
	p.TaskImage = strings.TrimSpace(p.TaskImage)
	p.RuntimeName = strings.TrimSpace(p.RuntimeName)
	if p.GitHosts == nil {
		p.GitHosts = slices.Clone(defaultGitHosts)
	}
	for i, h := range p.GitHosts {
		p.GitHosts[i] = NormalizeHost(h)
	}
	// Unknown values are left as-is for validate to reject.
	switch strings.ToLower(strings.TrimSpace(p.NetworkProfile)) {
	case "", NetworkProfileDeveloper:
		p.NetworkProfile = NetworkProfileDeveloper
	case NetworkProfileLocked:
		p.NetworkProfile = NetworkProfileLocked
	}
	if w := strings.ToLower(strings.TrimSpace(p.WebTools)); w == "" || w == WebToolsBuiltin || w == WebToolsOff {
		p.WebTools = cmp.Or(w, WebToolsBuiltin)
	}
	p.MCPHosts = normalizeHosts(p.MCPHosts)
	p.AllowedHosts = normalizeHosts(p.AllowedHosts)
	p.BlockedHosts = normalizeHosts(p.BlockedHosts)
	// A JSON null decodes into a non-nil RawMessage; treat it as absent.
	if s := strings.TrimSpace(string(p.AgentConfig)); s == "" || s == "null" {
		p.AgentConfig = nil
	}
	p.MCPAuth = normalizeHostAuth(p.MCPAuth)
	p.GitAuth = normalizeHostAuth(p.GitAuth)
	return p
}

func normalizeHostAuth(in map[string]HostAuth) map[string]HostAuth {
	if len(in) == 0 {
		return in
	}
	out := make(map[string]HostAuth, len(in))
	for host, cred := range in {
		out[NormalizeHost(host)] = cred
	}
	return out
}

// validate checks the config.
func (c *Config) validate() error {
	if c.Multica.ServerURL == "" {
		return errors.New("missing required field MULTICA_SERVER_URL")
	}
	if err := CheckServerURL(c.Multica.ServerURL); err != nil {
		return fmt.Errorf("MULTICA_SERVER_URL: %w", err)
	}
	if c.Multica.Token == "" {
		return errors.New("missing required field MULTICA_TOKEN")
	}
	if c.Multica.MaxConcurrency <= 0 {
		return fmt.Errorf("multica.max_concurrency (MAX_CONCURRENCY) must be positive, got %d", c.Multica.MaxConcurrency)
	}
	if c.Multica.WorkspaceID == "" {
		return errors.New("missing required field MULTICA_WORKSPACE_ID")
	}
	if c.Atenet.RouterEndpoint == "" {
		return errors.New("missing required field ATENET_ROUTER_ENDPOINT")
	}
	if ru, err := url.Parse(c.Atenet.RouterEndpoint); err != nil || ru.Host == "" ||
		ru.Scheme != "http" && ru.Scheme != "https" {
		return fmt.Errorf("ATENET_ROUTER_ENDPOINT %q must be an absolute http or https URL with a host", c.Atenet.RouterEndpoint)
	}
	if c.Credentials.Namespace == "" {
		return errors.New("missing required field CREDENTIAL_NAMESPACE")
	}
	if c.AX.ServerEndpoint == "" {
		return errors.New("missing required field AX_SERVER_ENDPOINT")
	}
	target := c.AX.ServerEndpoint
	if scheme, rest, ok := strings.Cut(target, "://"); ok {
		if s := strings.ToLower(scheme); s != "https" && s != "http" && s != "grpc" {
			return fmt.Errorf("AX_SERVER_ENDPOINT %q scheme must be https, http or grpc", c.AX.ServerEndpoint)
		}
		target = rest
	}
	if strings.Contains(target, "/") {
		return fmt.Errorf("AX_SERVER_ENDPOINT %q must be a host:port gRPC endpoint without a URL path", c.AX.ServerEndpoint)
	}
	if _, _, err := net.SplitHostPort(target); err != nil {
		return fmt.Errorf("AX_SERVER_ENDPOINT %q must be a host:port gRPC endpoint", c.AX.ServerEndpoint)
	}
	if c.AX.Atespace == "" {
		return errors.New("missing required field AX_ATESPACE")
	}
	c.AX.TaskImage = strings.TrimSpace(c.AX.TaskImage)
	if c.AX.TaskImage == "" {
		return errors.New("missing required field AX_TASK_IMAGE")
	}
	if !ValidDigest(c.AX.TaskImage) {
		return fmt.Errorf("AX_TASK_IMAGE %q must be pinned by a sha256 digest (repo@sha256:<64 hex chars>)", c.AX.TaskImage)
	}
	if c.AX.TaskMemoryMB <= 0 {
		return fmt.Errorf("ax.task_memory_mb must be > 0, got %d", c.AX.TaskMemoryMB)
	}
	if c.AX.TaskCPUMillis <= 0 || c.AX.TaskCPUMillis > 999999 {
		return fmt.Errorf("ax.task_cpu_millis must be in (0, 999999], got %d", c.AX.TaskCPUMillis)
	}
	if c.AX.TaskTTL <= 0 {
		return fmt.Errorf("ax.task_ttl (AX_TASK_TTL) must be positive, got %s", c.AX.TaskTTL)
	}
	if c.AX.RunDeadline <= 0 {
		return fmt.Errorf("ax.run_deadline (AX_RUN_DEADLINE) must be positive, got %s", c.AX.RunDeadline)
	}
	if len(c.Profiles) == 0 {
		return errors.New("missing required field provider_profiles")
	}
	switch c.Journal.Backend {
	case "", "sqlite":
		if strings.TrimSpace(c.Journal.Path) == "" {
			return errors.New("missing required field journal.path (JOURNAL_PATH) when the journal backend is sqlite")
		}
	case "postgres":
		if strings.TrimSpace(c.Journal.PostgresURL) == "" {
			return errors.New("missing required field journal.postgres_url (JOURNAL_POSTGRES_URL) when the journal backend is postgres")
		}
	default:
		return fmt.Errorf("journal.backend %q must be \"\" (sqlite), sqlite, or postgres", c.Journal.Backend)
	}
	multicaHost, _ := MulticaEgressHost(c.Multica.ServerURL)
	for agentID, b := range c.Bindings {
		hosts := map[string]bool{}
		for i, cred := range b.Credentials {
			if isBlank(cred.Host) {
				return fmt.Errorf("agent_bindings: agent %q credential %d has no host", agentID, i)
			}
			host := NormalizeHost(cred.Host)
			if reason := deniedRuleHost(host, true); reason != "" {
				return fmt.Errorf("agent_bindings: agent %q credential host %q is not allowed: %s", agentID, cred.Host, reason)
			}
			if hosts[host] {
				return fmt.Errorf("agent_bindings: agent %q declares credentials for host %q twice; the gateway rejects two rules sharing a hostname", agentID, host)
			}
			if host == multicaHost {
				return fmt.Errorf("agent_bindings: agent %q credential host %q is the Multica server host, which carries the task token", agentID, host)
			}
			hosts[host] = true
		}
	}
	for name, p := range c.Profiles {
		rules, err := c.validateProfile(name, p)
		if err != nil {
			return err
		}
		p.ExtraRules = rules
		c.Profiles[name] = p
	}
	if _, _, err := c.OpenCodeGateways(); err != nil {
		return fmt.Errorf("provider_profiles: %w", err)
	}
	return nil
}

// validateProfile checks one normalized profile and returns its parsed extra
// gateway rules.
func (c *Config) validateProfile(name string, p Profile) ([]*ateapipb.EgressRule, error) {
	if p.Model == "" {
		return nil, fmt.Errorf("provider_profiles: profile %q has no model", name)
	}
	switch p.NetworkProfile {
	case "", NetworkProfileDeveloper, NetworkProfileLocked:
	default:
		return nil, fmt.Errorf("provider_profiles: profile %q network_profile %q must be developer or locked", name, p.NetworkProfile)
	}
	switch p.WebTools {
	case "", WebToolsBuiltin, WebToolsOff:
	default:
		return nil, fmt.Errorf("provider_profiles: profile %q web_tools %q must be builtin or off", name, p.WebTools)
	}
	// Every host becomes a gateway rule hostname; credentialed ones must name
	// one exact host. blocked_hosts only remove rules and are not checked.
	for _, hosts := range []struct {
		field        string
		hosts        []string
		credentialed bool
	}{
		{"git_hosts", p.GitHosts, true},
		{"mcp_hosts", p.MCPHosts, false},
		{"allowed_hosts", p.AllowedHosts, false},
	} {
		for i, host := range hosts.hosts {
			if host == "" {
				return nil, fmt.Errorf("provider_profiles: profile %q %s entry %d is empty", name, hosts.field, i)
			}
			if reason := deniedRuleHost(host, hosts.credentialed); reason != "" {
				return nil, fmt.Errorf("provider_profiles: profile %q %s entry %q is not allowed: %s", name, hosts.field, host, reason)
			}
		}
	}
	if i := slices.Index(p.BlockedHosts, ""); i >= 0 {
		return nil, fmt.Errorf("provider_profiles: profile %q blocked_hosts entry %d is empty", name, i)
	}
	for _, allowed := range p.AllowedHosts {
		if slices.Contains(p.BlockedHosts, allowed) {
			return nil, fmt.Errorf("provider_profiles: profile %q host %q is in both allowed_hosts and blocked_hosts", name, allowed)
		}
	}
	for host := range p.GitAuth {
		if !slices.Contains(p.GitHosts, host) {
			return nil, fmt.Errorf("provider_profiles: profile %q git_auth host %q is not in git_hosts", name, host)
		}
	}
	if err := validateModelProvider(name, p); err != nil {
		return nil, err
	}
	if err := validateHarness(name, p); err != nil {
		return nil, err
	}
	if err := validateAgentConfig(name, p.Harness, p.AgentConfig); err != nil {
		return nil, err
	}
	allowOnly, err := mcpAllowOnlyHosts(name, p)
	if err != nil {
		return nil, err
	}
	multicaHost, _ := MulticaEgressHost(c.Multica.ServerURL)
	credentialed, err := credentialedRuleSources(name, p, multicaHost)
	if err != nil {
		return nil, err
	}
	// The gateway rejects two rules sharing a hostname. An allow-only MCP host
	// is fine when a credential rule for it is not otherwise emitted.
	for host, what := range allowOnly {
		if _, ok := p.MCPAuth[host]; ok {
			continue
		}
		if p.MCPShareModelHost && host == p.ModelHost() {
			continue
		}
		if prev, ok := credentialed[host]; ok {
			return nil, fmt.Errorf("provider_profiles: profile %q egress rule for host %q is declared twice (%s and %s); the gateway rejects two rules sharing a hostname — cover the host with mcp_auth, or set mcp_share_model_host for the model provider's host",
				name, host, prev, what)
		}
	}
	rules, err := extraGatewayRules(name, p.ExtraGatewayRules, credentialed)
	if err != nil {
		return nil, err
	}
	// Extra rules are never overridden, so an agent's credential on one of
	// their hosts would fail every claim of that agent on this profile.
	for i, rule := range rules {
		for _, h := range EgressRuleHostnames(rule) {
			host := NormalizeHost(h)
			for _, agentID := range slices.Sorted(maps.Keys(c.Bindings)) {
				if slices.ContainsFunc(c.Bindings[agentID].Credentials, func(cred HostCredential) bool { return NormalizeHost(cred.Host) == host }) {
					return nil, fmt.Errorf("agent_bindings: agent %q credential host %q is selected by profile %q extra_gateway_rules[%d]; extra rules extend the rule set but never override a credential",
						agentID, host, name, i)
				}
			}
		}
	}
	return rules, nil
}

// validateModelProvider checks that model_provider derives a usable model
// egress rule: a built-in family or a bare gateway hostname.
func validateModelProvider(name string, p Profile) error {
	m := NormalizeHost(p.ModelProvider)
	if m == "" {
		return nil
	}
	if !strings.Contains(m, ".") {
		if p.ModelHost() == "" {
			return fmt.Errorf("provider_profiles: profile %q model_provider %q is neither a built-in provider family (anthropic, google, openai, openrouter, mistral) nor a gateway hostname", name, p.ModelProvider)
		}
		return nil
	}
	// A dotted model_provider becomes a literal rule hostname; anything but a
	// bare host would never match gateway traffic.
	if u, err := url.Parse("https://" + m); err != nil || u.Hostname() != m || u.Port() != "" {
		return fmt.Errorf("provider_profiles: profile %q model_provider %q must be a bare hostname (no scheme, port, or path) or a built-in provider family", name, p.ModelProvider)
	}
	if reason := deniedRuleHost(m, true); reason != "" {
		return fmt.Errorf("provider_profiles: profile %q model_provider %q is not allowed: %s", name, p.ModelProvider, reason)
	}
	return nil
}

// deniedRuleHost returns why host cannot be a derived egress rule's hostname,
// or "" if it can. The gateway refuses the hostnames deniedEgressHostname
// lists and allows a wildcard only on pass-through rules.
func deniedRuleHost(host string, credentialed bool) string {
	if reason := deniedEgressHostname(host); reason != "" {
		return reason
	}
	if err := checkHostnameWildcard(host); err != nil {
		return err.Error()
	}
	if credentialed && strings.HasPrefix(host, "*.") {
		return "a credential cannot be injected on a wildcard host; name each host that gets it"
	}
	return ""
}

// mcpAllowOnlyHosts validates the profile's MCP declarations and returns the
// hosts of its allow-only MCP sources (operator servers and mcp_hosts), each
// mapped to a description for error messages.
func mcpAllowOnlyHosts(profile string, p Profile) (map[string]string, error) {
	hosts := map[string]string{}
	for name, server := range p.MCPServers {
		if isBlank(name) {
			return nil, fmt.Errorf("provider_profiles: profile %q mcp_servers has an empty server name", profile)
		}
		u, err := url.Parse(strings.TrimSpace(server.URL))
		if err != nil || u.Host == "" || u.Scheme != "https" {
			return nil, fmt.Errorf("provider_profiles: profile %q mcp_servers entry %q has an unusable url %q (must be https)", profile, name, server.URL)
		}
		host := NormalizeHost(u.Hostname())
		if reason := deniedRuleHost(host, false); reason != "" {
			return nil, fmt.Errorf("provider_profiles: profile %q mcp_servers entry %q host %q is not allowed: %s", profile, name, host, reason)
		}
		if _, ok := hosts[host]; !ok {
			hosts[host] = fmt.Sprintf("mcp_servers entry %q", name)
		}
	}
	for host := range p.MCPAuth {
		if host == "" {
			return nil, fmt.Errorf("provider_profiles: profile %q mcp_auth has an empty host", profile)
		}
		if reason := deniedRuleHost(host, true); reason != "" {
			return nil, fmt.Errorf("provider_profiles: profile %q mcp_auth host %q is not allowed: %s", profile, host, reason)
		}
	}
	for _, host := range p.MCPHosts {
		if _, ok := hosts[host]; !ok {
			hosts[host] = "mcp_hosts"
		}
	}
	return hosts, nil
}

// validateHarness checks the fields whose meaning depends on the harness.
// Claude Code and Codex send a fixed credential header, so model_auth_header
// may only name one the CLI actually sends: the gateway leaves a request
// without the configured header untouched.
func validateHarness(name string, p Profile) error {
	if p.TaskImage != "" && !ValidDigest(p.TaskImage) {
		return fmt.Errorf("provider_profiles: profile %q task_image %q must be pinned by a sha256 digest", name, p.TaskImage)
	}
	custom := p.CustomModelHost() != ""
	header := strings.ToLower(strings.TrimSpace(p.ModelAuthHeader))
	switch p.Harness {
	case HarnessOpenCode:
		return nil
	case HarnessClaudeCode:
		if p.ModelFamily() != "anthropic" && !custom {
			return fmt.Errorf("provider_profiles: profile %q harness claude-code needs model_provider anthropic or an Anthropic-compatible gateway hostname", name)
		}
		if header != "" && header != "x-api-key" && (header != "authorization" || !custom) {
			return fmt.Errorf("provider_profiles: profile %q harness claude-code sends x-api-key, or a bearer Authorization to a gateway; model_auth_header %q is not supported", name, p.ModelAuthHeader)
		}
	case HarnessCodex:
		if !hasFamily(NormalizeHost(p.ModelProvider), "openai") && !custom {
			return fmt.Errorf("provider_profiles: profile %q harness codex needs model_provider openai or an OpenAI-compatible gateway hostname", name)
		}
		if header != "" && header != "authorization" {
			return fmt.Errorf("provider_profiles: profile %q harness codex authenticates with an Authorization bearer token; model_auth_header %q is not supported", name, p.ModelAuthHeader)
		}
		if len(p.AgentConfig) > 0 {
			return fmt.Errorf("provider_profiles: profile %q harness codex does not support agent_config", name)
		}
	default:
		return fmt.Errorf("provider_profiles: profile %q harness %q must be opencode, claude-code or codex", name, p.Harness)
	}
	if len(p.Agents) > 0 {
		return fmt.Errorf("provider_profiles: profile %q agents is only supported by the opencode harness", name)
	}
	return nil
}

// EffectiveHarness is the profile's harness; a blank one (a profile built in
// code rather than loaded) means OpenCode.
func (p Profile) EffectiveHarness() string {
	if p.Harness == "" {
		return HarnessOpenCode
	}
	return p.Harness
}

// NativeProvider is the Multica provider type native to the profile's
// harness, so Multica offers that provider's model and thinking pickers.
func (p Profile) NativeProvider() string {
	switch p.EffectiveHarness() {
	case HarnessClaudeCode:
		return "claude"
	case HarnessCodex:
		return "codex"
	default:
		return "opencode"
	}
}

// NativeRuntimeName is the display name of the native runtime of profile name.
func (p Profile) NativeRuntimeName(name string) string {
	if p.RuntimeName != "" {
		return p.RuntimeName
	}
	label := "OpenCode"
	switch p.EffectiveHarness() {
	case HarnessClaudeCode:
		label = "Claude Code"
	case HarnessCodex:
		label = "Codex"
	}
	return fmt.Sprintf("%s (AX, %s)", label, name)
}

// HarnessModel is the model reference the profile's harness expects: OpenCode
// takes "provider/id[#variant]" as is, the other harnesses take the bare id.
func (p Profile) HarnessModel(model string) string {
	if p.EffectiveHarness() == HarnessOpenCode {
		return model
	}
	if _, id, ok := strings.Cut(model, "/"); ok {
		return id
	}
	return model
}

// TaskImageFor is the task image for a profile: its own override, else
// ax.task_image.
func (c Config) TaskImageFor(p Profile) string {
	if p.TaskImage != "" {
		return p.TaskImage
	}
	return c.AX.TaskImage
}

// validateAgentConfig checks a raw agent_config fragment: absent or null is
// fine, otherwise it must be a bounded JSON object without reserved keys.
// OpenCode's own keys are not checked; its schema moves independently.
func validateAgentConfig(profile, harness string, raw json.RawMessage) error {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	if len(trimmed) > maxAgentConfigBytes {
		return fmt.Errorf("provider_profiles: profile %q agent_config exceeds %d bytes", profile, maxAgentConfigBytes)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return fmt.Errorf("provider_profiles: profile %q agent_config must be a JSON object", profile)
	}
	if harness != HarnessOpenCode {
		return nil
	}
	for _, reserved := range agentConfigReservedKeys {
		if _, ok := object[reserved]; ok {
			return fmt.Errorf("provider_profiles: profile %q agent_config sets reserved key %q: bridge-owned, written per run", profile, reserved)
		}
	}
	return nil
}

// OpenCodeGateway is one custom gateway projected into OpenCode's provider
// config, keyed by the OpenCode provider key of the models routed through it.
type OpenCodeGateway struct {
	// Profile is the first profile (by name) that contributed the gateway.
	Profile string
	BaseURL string
	// Models are the bare model ids, sorted.
	Models []string
}

// OpenCodeGateways collects the custom gateways of every OpenCode profile,
// merged by provider key so a claim may pick any model the runtime offers.
// Built-in providers contribute nothing (the image carries their env). The
// warnings describe profiles that cannot be projected; the error reports one
// provider key routed through two gateways, which Load rejects.
func (c Config) OpenCodeGateways() (map[string]OpenCodeGateway, []string, error) {
	gateways := map[string]OpenCodeGateway{}
	var warnings []string
	for _, name := range slices.Sorted(maps.Keys(c.Profiles)) {
		p := c.Profiles[name]
		host := p.CustomModelHost()
		if p.EffectiveHarness() != HarnessOpenCode || host == "" {
			continue
		}
		if family := p.ModelAuthFamily(); family != "" {
			warnings = append(warnings, fmt.Sprintf(
				"profile %q: custom %s host %q cannot be projected into the OpenCode provider config; "+
					"the model route needs a built-in host or an openai-compatible gateway", name, family, host))
			continue
		}
		providerKey, modelKey, ok := SplitModelRef(p.Model)
		if !ok {
			warnings = append(warnings, fmt.Sprintf("profile %q: model reference %q is not provider/id[#variant]", name, p.Model))
			continue
		}
		baseURL := OpenAICompatibleBaseURL(host)
		gw, seen := gateways[providerKey]
		if !seen {
			gateways[providerKey] = OpenCodeGateway{Profile: name, BaseURL: baseURL, Models: []string{modelKey}}
			continue
		}
		if gw.BaseURL != baseURL {
			return nil, nil, fmt.Errorf(
				"profile %q disagrees with profile %q on gateway for OpenCode provider %q: %s vs %s "+
					"(the OpenCode provider config merges provider blocks across every live profile, so one provider key must name one gateway)",
				name, gw.Profile, providerKey, gw.BaseURL, baseURL)
		}
		if !slices.Contains(gw.Models, modelKey) {
			gw.Models = append(gw.Models, modelKey)
			slices.Sort(gw.Models)
			gateways[providerKey] = gw
		}
	}
	return gateways, warnings, nil
}

// OpenAICompatibleBaseURL is the API base of a custom gateway host; every
// openai-compatible gateway the bridge targets serves its API under /v1.
func OpenAICompatibleBaseURL(host string) string {
	return "https://" + host + "/v1"
}

// SplitModelRef splits an OpenCode "provider/id[#variant]" model reference on
// the first slash into its provider key and model id (variant stripped).
func SplitModelRef(model string) (providerKey, modelKey string, ok bool) {
	providerKey, rest, found := strings.Cut(model, "/")
	modelKey, _, _ = strings.Cut(rest, "#")
	if !found || providerKey == "" || modelKey == "" || strings.Contains(providerKey, "#") {
		return "", "", false
	}
	return providerKey, modelKey, true
}

// CustomModelHost is ModelProvider as a gateway hostname: its normalized
// value when dotted, else "" for a built-in family or an unset provider.
func (p Profile) CustomModelHost() string {
	if m := NormalizeHost(p.ModelProvider); strings.Contains(m, ".") {
		return m
	}
	return ""
}

// ModelHost maps ModelProvider to its API hostname. A dotted value is a
// literal hostname; known families accept "<family>" and "<family>-...". An
// unknown undotted value yields "".
func (p Profile) ModelHost() string {
	if host := p.CustomModelHost(); host != "" {
		return host
	}
	m := NormalizeHost(p.ModelProvider)
	switch p.ModelFamily() {
	case "anthropic":
		return "api.anthropic.com"
	case "google":
		return "generativelanguage.googleapis.com"
	}
	switch {
	case hasFamily(m, "openai"):
		return "api.openai.com"
	case hasFamily(m, "openrouter"):
		return "openrouter.ai"
	case hasFamily(m, "mistral"):
		return "api.mistral.ai"
	default:
		return ""
	}
}

// ModelFamily reports the provider family of ModelProvider: "anthropic",
// "google", or "" for every other (openai-compatible) provider.
func (p Profile) ModelFamily() string {
	m := NormalizeHost(p.ModelProvider)
	switch {
	case hasFamily(m, "anthropic"):
		return "anthropic"
	case hasFamily(m, "google"), hasFamily(m, "gemini"):
		return "google"
	default:
		return ""
	}
}

// ModelAuthFamily reports which dedicated auth header the model provider
// uses after ModelAuthHeader overrides: "anthropic" (x-api-key), "google"
// (x-goog-api-key), or "" for Authorization/Bearer. Header names are
// case-insensitive.
func (p Profile) ModelAuthFamily() string {
	switch strings.ToLower(strings.TrimSpace(p.ModelAuthHeader)) {
	case "":
		return p.ModelFamily()
	case "x-api-key":
		return "anthropic"
	case "x-goog-api-key":
		return "google"
	default:
		return ""
	}
}

func hasFamily(provider, family string) bool {
	return provider == family || strings.HasPrefix(provider, family+"-")
}

// AuthHeader applies the credential header defaults shared by MCP and
// agent-scoped credentials: no header means "Authorization" with a "Bearer "
// prefix unless a prefix is given; a named header is sent with prefix as is.
func AuthHeader(header, prefix string) (string, string) {
	if header == "" {
		return "Authorization", cmp.Or(prefix, "Bearer ")
	}
	return header, prefix
}

// AuthHeader is the header and value prefix the gateway replaces for c.
func (c HostAuth) AuthHeader() (header, prefix string) {
	return AuthHeader(c.Header, c.Prefix)
}

// GitAuthHeader is the header and value prefix the gateway replaces for a
// git host: "Authorization: Basic " unless git_auth overrides it.
func (p Profile) GitAuthHeader(host string) (header, prefix string) {
	c := p.GitAuth[host]
	if c.Header == "" {
		return "Authorization", cmp.Or(c.Prefix, "Basic ")
	}
	return c.Header, c.Prefix
}

// AuthHeader is the header and value prefix the gateway replaces for c.
func (c HostCredential) AuthHeader() (header, prefix string) {
	return AuthHeader(c.Header, c.Prefix)
}

func isBlank(s string) bool {
	return strings.TrimSpace(s) == ""
}

// LoopbackHost reports whether host is localhost, a localhost subdomain
// (RFC 6761) or a loopback IP.
func LoopbackHost(host string) bool {
	host = strings.ToLower(host)
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// mapJSONError rewrites encoding/json's `json: unknown field "x"` error into
// the canonical unknown-key error and passes other errors through.
func mapJSONError(err error) error {
	if _, key, found := strings.Cut(err.Error(), `unknown field "`); found {
		if key, _, _ := strings.Cut(key, `"`); key != "" {
			return fmt.Errorf("unknown config key %q", key)
		}
	}
	return err
}
