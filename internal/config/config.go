// Package config loads and validates the bridge configuration.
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
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/loopback"
	"github.com/fayusohenson/multica-ax/internal/workerpod"
)

// Profile describes a Multica agent profile.
type Profile struct {
	// DisplayName titles the profile's Multica host; default the profile name.
	DisplayName string `json:"display_name,omitempty"`
	// TaskImage overrides ax.task_image for this profile's tasks; it must
	// carry the agent servers of the profile's harnesses.
	TaskImage      string   `json:"task_image,omitempty"`
	ModelEndpoints []string `json:"model_endpoints"`
	// Harnesses allowlists runtimes to register; empty means every compatible harness.
	Harnesses []string `json:"harnesses,omitempty"`
	// DefaultModel ("endpoint/model") applies to each harness that may use its
	// endpoint; DefaultModels overrides it per harness.
	DefaultModel  string            `json:"default_model,omitempty"`
	DefaultModels map[string]string `json:"default_models,omitempty"`
	Agents        []string          `json:"agents"`    // opencode agent names
	GitHosts      []string          `json:"git_hosts"` // default ["github.com","api.github.com"]

	// GitAuth overrides the credential of git hosts, keyed by a GitHosts
	// entry: the header and prefix (default "Authorization: Basic ") and the
	// Secret (default multica-<profile>-git-<host>, key "token").
	GitAuth map[string]HostAuth `json:"git_auth,omitempty"`

	// MCPHosts allowlists hosts agent-configured remote MCP servers may reach.
	MCPHosts []string `json:"mcp_hosts,omitempty"`
	// MCPLocal allows agent-configured local (command) MCP servers.
	MCPLocal bool `json:"mcp_local,omitempty"`
	// MCPServers' hosts are implicitly allowlisted, and they win name
	// collisions with agent-configured servers.
	MCPServers map[string]MCPServer `json:"mcp_servers,omitempty"`
	// MCPAuth is keyed by MCP host.
	MCPAuth map[string]HostAuth `json:"mcp_auth,omitempty"`
	// MCPShareModelHost lets MCP traffic to a model endpoint's host ride its rule.
	MCPShareModelHost bool `json:"mcp_share_model_host,omitempty"`

	// AgentConfig is a harness-native config fragment per harness, applied
	// every run. Hygiene only, not a security boundary.
	AgentConfig map[string]json.RawMessage `json:"agent_config,omitempty"`

	// WebTools is "builtin" (default) or "off", which turns off the
	// harness's own URL-fetch and web-search tools, e.g. in favour of MCP ones.
	WebTools string `json:"web_tools,omitempty"`

	// Debug sets spec.debug on the profile's tasks, so cluster admins with
	// `ax ssh` access can open a shell in the sandbox.
	Debug bool `json:"debug,omitempty"`

	// NetworkProfile selects the pass-through egress preset: "developer"
	// (default) or "locked".
	NetworkProfile string   `json:"network_profile,omitempty"`
	AllowedHosts   []string `json:"allowed_hosts,omitempty"`
	// BlockedHosts also removes hosts from AllowedHosts.
	BlockedHosts []string `json:"blocked_hosts,omitempty"`

	// ExtraGatewayRules are raw ateapi.v1.EgressRule JSON objects appended to
	// the derived rules. They may not touch a host with a credentialed rule.
	ExtraGatewayRules []json.RawMessage      `json:"extra_gateway_rules,omitempty"`
	ExtraRules        []*ateapipb.EgressRule `json:"-"`
}

// TaskShape is p without the settings each run applies itself, so changing
// them keeps a created task: web tools, default models, model endpoints (their
// hosts reach the task as gateway rules), the harness allowlist and other
// harnesses' agent_config.
func (p Profile) TaskShape(harness string) Profile {
	p.WebTools = ""
	p.DefaultModel, p.DefaultModels = "", nil
	p.ModelEndpoints, p.Harnesses = nil, nil
	if fragment, ok := p.AgentConfig[harness]; ok {
		p.AgentConfig = map[string]json.RawMessage{harness: fragment}
	} else {
		p.AgentConfig = nil
	}
	return p
}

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
const DefaultJournalPath = workerpod.JournalPath

// MCPServer is an operator-owned remote MCP server (https only).
type MCPServer struct {
	URL string `json:"url"`
}

// HostAuth declares a gateway-injected credential for one host (mcp_auth,
// git_auth). An empty Header means "Authorization"; a nil Prefix defaults per
// egress.AuthPrefix. SecretName and SecretKey override the deterministic
// Secret reference.
type HostAuth struct {
	Header     string  `json:"header,omitempty"`
	Prefix     *string `json:"prefix,omitempty"`
	SecretName string  `json:"secret_name,omitempty"`
	SecretKey  string  `json:"secret_key,omitempty"`
}

// HostCredential is injected on requests to Host, defaulted like HostAuth.
type HostCredential struct {
	Host       string  `json:"host"`
	Header     string  `json:"header,omitempty"`
	Prefix     *string `json:"prefix,omitempty"`
	SecretName string  `json:"secret_name,omitempty"`
	SecretKey  string  `json:"secret_key,omitempty"`
}

// Binding holds agent-scoped credentials for a Multica agent ID.
type Binding struct {
	Credentials []HostCredential `json:"credentials,omitempty"`
}

// Config is the runtime configuration; fields lists each scalar's JSON path,
// environment variable and default.
type Config struct {
	Multica struct {
		ServerURL      string `json:"server_url"`
		Token          string `json:"token"`
		WorkspaceID    string `json:"workspace_id"`
		BridgeName     string `json:"bridge_name"`
		MaxConcurrency int    `json:"max_concurrency"`
	} `json:"multica"`
	AX struct {
		ServerEndpoint string `json:"server_endpoint"` // host:port
		// Target and TLS are parsed from ServerEndpoint.
		Target        string        `json:"-"`
		TLS           bool          `json:"-"`
		Atespace      string        `json:"atespace"`
		TaskImage     string        `json:"task_image"` // digest-pinned
		TaskMemoryMB  int32         `json:"task_memory_mb"`
		TaskCPUMillis int32         `json:"task_cpu_millis"`
		TaskTTL       time.Duration `json:"task_ttl"`
		RunDeadline   time.Duration `json:"run_deadline"`
		// APICAFile and APITokenFile are the TLS roots and bearer token for
		// an https:// server endpoint.
		APICAFile    string `json:"-"`
		APITokenFile string `json:"-"`
	} `json:"ax"`
	Atenet struct {
		RouterEndpoint string `json:"router_endpoint"` // http(s) URL
		// RouterConnect is the CONNECT-TLS tunnel's host:port.
		RouterConnect        string `json:"-"`
		RouterCAFile         string `json:"router_ca_file"`
		RouterClientCertFile string `json:"router_client_cert_file"`
		RouterClientKeyFile  string `json:"router_client_key_file"`
		RouterServerName     string `json:"router_server_name"`
	} `json:"atenet"`
	Credentials struct {
		Namespace          string `json:"namespace"`
		ProviderNamespace  string `json:"provider_namespace"`
		ProviderDeployment string `json:"provider_deployment"`
	} `json:"credentials"`
	Journal struct {
		Backend     string `json:"backend"` // "sqlite" | "postgres"
		Path        string `json:"path"`
		PostgresURL string `json:"postgres_url"`
	} `json:"journal"`
	// BridgeNamespace is set, by the operator, only when the credential
	// namespace is shared: every credential Secret must then opt in to it.
	BridgeNamespace string `json:"-"`
	// AgentServerKey derives each task's token and is kept so a reload can detect rotation.
	AgentServerKey string                   `json:"-"`
	Endpoints      map[string]ModelEndpoint `json:"model_endpoints"`
	Profiles       map[string]Profile       `json:"provider_profiles"` // required
	Bindings       map[string]Binding       `json:"agent_bindings"`
}

// Environment variables for the scalar settings.
const (
	EnvServerURL            = "MULTICA_SERVER_URL"
	EnvToken                = "MULTICA_TOKEN"
	EnvWorkspaceID          = "MULTICA_WORKSPACE_ID"
	EnvBridgeName           = "MULTICA_BRIDGE_NAME"
	EnvMaxConcurrency       = "MAX_CONCURRENCY"
	EnvAXServerEndpoint     = "AX_SERVER_ENDPOINT"
	EnvAXAtespace           = "AX_ATESPACE"
	EnvAXTaskImage          = "AX_TASK_IMAGE"
	EnvAXTaskMemoryMB       = "AX_TASK_MEMORY_MB"
	EnvAXTaskCPUMillis      = "AX_TASK_CPU_MILLIS"
	EnvAXTaskTTL            = "AX_TASK_TTL"
	EnvAXRunDeadline        = "AX_RUN_DEADLINE"
	EnvAXAPICAFile          = "AX_API_CA_FILE"
	EnvAXAPITokenFile       = "AX_API_TOKEN_FILE"
	EnvRouterEndpoint       = "ATENET_ROUTER_ENDPOINT"
	EnvRouterCAFile         = "ATENET_ROUTER_CA_FILE"
	EnvRouterClientCertFile = "ATENET_ROUTER_CLIENT_CERT_FILE"
	EnvRouterClientKeyFile  = "ATENET_ROUTER_CLIENT_KEY_FILE"
	EnvRouterServerName     = "ATENET_ROUTER_SERVER_NAME"
	EnvCredentialNamespace  = "CREDENTIAL_NAMESPACE"
	EnvProviderNamespace    = "CREDENTIAL_PROVIDER_NAMESPACE"
	EnvProviderDeployment   = "CREDENTIAL_PROVIDER_DEPLOYMENT"
	EnvBridgeNamespace      = "BRIDGE_NAMESPACE"
	EnvJournalBackend       = "JOURNAL_BACKEND"
	EnvJournalPath          = "JOURNAL_PATH"
	EnvJournalPostgresURL   = "JOURNAL_POSTGRES_URL"
	EnvAgentServerKey       = "MULTICA_AGENT_SERVER_KEY"
)

// MinAgentServerKeyLen is the shortest agent server key, in bytes.
const MinAgentServerKeyLen = 32

// field is one scalar setting. path is "" when it is environment-only;
// envOnly keeps a secret out of the file even though it has a path.
type field struct {
	path       string
	env        string
	def        string
	envOnly    bool
	reloadable bool
	ptr        func(*Config) any // *string, *int, *int32 or *time.Duration
}

var fields = []field{
	{path: "multica.server_url", env: EnvServerURL, ptr: func(c *Config) any { return &c.Multica.ServerURL }},
	{path: "multica.token", env: EnvToken, envOnly: true, ptr: func(c *Config) any { return &c.Multica.Token }},
	{path: "multica.workspace_id", env: EnvWorkspaceID, ptr: func(c *Config) any { return &c.Multica.WorkspaceID }},
	{path: "multica.bridge_name", env: EnvBridgeName, def: DefaultBridgeName, ptr: func(c *Config) any { return &c.Multica.BridgeName }},
	{path: "multica.max_concurrency", env: EnvMaxConcurrency, def: "3", ptr: func(c *Config) any { return &c.Multica.MaxConcurrency }},
	{path: "ax.server_endpoint", env: EnvAXServerEndpoint, ptr: func(c *Config) any { return &c.AX.ServerEndpoint }},
	{path: "ax.atespace", env: EnvAXAtespace, ptr: func(c *Config) any { return &c.AX.Atespace }},
	{path: "ax.task_image", env: EnvAXTaskImage, ptr: func(c *Config) any { return &c.AX.TaskImage }},
	{path: "ax.task_memory_mb", env: EnvAXTaskMemoryMB, def: "2048", ptr: func(c *Config) any { return &c.AX.TaskMemoryMB }},
	{path: "ax.task_cpu_millis", env: EnvAXTaskCPUMillis, def: "2000", ptr: func(c *Config) any { return &c.AX.TaskCPUMillis }},
	{path: "ax.task_ttl", env: EnvAXTaskTTL, def: "168h", ptr: func(c *Config) any { return &c.AX.TaskTTL }},
	{path: "ax.run_deadline", env: EnvAXRunDeadline, def: "1h", ptr: func(c *Config) any { return &c.AX.RunDeadline }},
	{env: EnvAXAPICAFile, ptr: func(c *Config) any { return &c.AX.APICAFile }},
	{env: EnvAXAPITokenFile, ptr: func(c *Config) any { return &c.AX.APITokenFile }},
	// The router dial settings are read each time a task's tunnel is built.
	{path: "atenet.router_endpoint", env: EnvRouterEndpoint, ptr: func(c *Config) any { return &c.Atenet.RouterEndpoint }},
	{path: "atenet.router_ca_file", env: EnvRouterCAFile, ptr: func(c *Config) any { return &c.Atenet.RouterCAFile }},
	{path: "atenet.router_client_cert_file", env: EnvRouterClientCertFile, ptr: func(c *Config) any { return &c.Atenet.RouterClientCertFile }},
	{path: "atenet.router_client_key_file", env: EnvRouterClientKeyFile, ptr: func(c *Config) any { return &c.Atenet.RouterClientKeyFile }},
	{path: "atenet.router_server_name", env: EnvRouterServerName, ptr: func(c *Config) any { return &c.Atenet.RouterServerName }},
	{path: "credentials.namespace", env: EnvCredentialNamespace, ptr: func(c *Config) any { return &c.Credentials.Namespace }},
	// Only setup reads the provider's location.
	{path: "credentials.provider_namespace", env: EnvProviderNamespace, def: workerpod.CredentialProviderNamespace, reloadable: true, ptr: func(c *Config) any { return &c.Credentials.ProviderNamespace }},
	{path: "credentials.provider_deployment", env: EnvProviderDeployment, def: workerpod.CredentialProviderDeployment, reloadable: true, ptr: func(c *Config) any { return &c.Credentials.ProviderDeployment }},
	{env: EnvBridgeNamespace, ptr: func(c *Config) any { return &c.BridgeNamespace }},
	{path: "journal.backend", env: EnvJournalBackend, def: "sqlite", ptr: func(c *Config) any { return &c.Journal.Backend }},
	{path: "journal.path", env: EnvJournalPath, def: DefaultJournalPath, ptr: func(c *Config) any { return &c.Journal.Path }},
	{path: "journal.postgres_url", env: EnvJournalPostgresURL, envOnly: true, ptr: func(c *Config) any { return &c.Journal.PostgresURL }},
	{env: EnvAgentServerKey, ptr: func(c *Config) any { return &c.AgentServerKey }},
}

type fileConfig struct {
	Endpoints map[string]ModelEndpoint `json:"model_endpoints"`
	Profiles  map[string]Profile       `json:"provider_profiles"`
	Bindings  map[string]Binding       `json:"agent_bindings"`
}

var mapSections = []string{"model_endpoints", "provider_profiles", "agent_bindings"}

var topLevelKeys = func() map[string]bool {
	keys := map[string]bool{}
	for _, k := range mapSections {
		keys[k] = true
	}
	for _, f := range fields {
		if section, _, ok := strings.Cut(f.path, "."); ok {
			keys[section] = true
		}
	}
	return keys
}()

var defaultGitHosts = []string{"github.com", "api.github.com"}

// digestPinned is the image reference form AX accepts: a repository pinned
// by a lowercase sha256 digest. The CRD patterns for task images repeat it.
var digestPinned = regexp.MustCompile(`^[^\s@]+@sha256:[0-9a-f]{64}$`)

// ValidDigest reports whether image is digest-pinned; the server rejects
// uppercase digests.
func ValidDigest(image string) bool {
	return digestPinned.MatchString(image)
}

const maxDisplayName = 100

const maxAgentConfigBytes = 64 << 10

// Defaults is the configuration before env and file apply.
func Defaults() Config {
	cfg := Config{
		Endpoints: map[string]ModelEndpoint{},
		Profiles:  map[string]Profile{},
		Bindings:  map[string]Binding{},
	}
	for _, f := range fields {
		if f.def != "" {
			if err := setEnv(f, f.ptr(&cfg), f.def); err != nil {
				panic(err)
			}
		}
	}
	return cfg
}

// Load applies env (KEY=VALUE pairs), then the optional JSON config file, over
// the defaults and validates the result.
func Load(env []string, jsonConfig []byte) (Config, error) {
	cfg := Defaults()
	if err := cfg.applyEnv(env); err != nil {
		return Config{}, err
	}
	if len(jsonConfig) > 0 {
		if err := cfg.applyFile(jsonConfig); err != nil {
			return Config{}, err
		}
	}
	cfg.BridgeNamespace = strings.TrimSpace(cfg.BridgeNamespace)
	cfg.AgentServerKey = strings.TrimSpace(cfg.AgentServerKey)
	for name, e := range cfg.Endpoints {
		cfg.Endpoints[name] = e.normalized()
	}
	for name, p := range cfg.Profiles {
		p = p.normalized()
		p.DisplayName = cmp.Or(p.DisplayName, name)
		cfg.Profiles[name] = p
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// RestartRequiredChanges lists the changed fields only a restart applies: the
// JSON path, or "env:<NAME>" for an environment-only setting.
func RestartRequiredChanges(old, next Config) []string {
	var changed []string
	for _, f := range fields {
		if f.reloadable || reflect.ValueOf(f.ptr(&old)).Elem().Interface() == reflect.ValueOf(f.ptr(&next)).Elem().Interface() {
			continue
		}
		changed = append(changed, cmp.Or(f.path, "env:"+f.env))
	}
	slices.Sort(changed)
	return changed
}

// WithReloadable returns c with next's reloadable settings.
func (c Config) WithReloadable(next Config) Config {
	c.Endpoints, c.Profiles, c.Bindings = next.Endpoints, next.Profiles, next.Bindings
	for _, f := range fields {
		if f.reloadable {
			reflect.ValueOf(f.ptr(&c)).Elem().Set(reflect.ValueOf(f.ptr(&next)).Elem())
		}
	}
	return c
}

func (c *Config) applyEnv(env []string) error {
	vars := make(map[string]string, len(env))
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			vars[k] = v
		}
	}
	for _, f := range fields {
		// Empty variables are ignored: Helm often renders unset values as "".
		if v := vars[f.env]; v != "" {
			if err := setEnv(f, f.ptr(c), v); err != nil {
				return err
			}
		}
	}
	return nil
}

func setEnv(f field, dst any, v string) error {
	switch dst := dst.(type) {
	case *string:
		*dst = v
	case *int:
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid %s %q: %w", f.env, v, err)
		}
		*dst = n
	case *int32:
		n, err := strconv.ParseInt(v, 10, 32)
		if err != nil {
			return fmt.Errorf("invalid %s %q: %w", f.env, v, err)
		}
		*dst = int32(n)
	case *time.Duration:
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid %s %q: %w", f.env, v, err)
		}
		*dst = d
	}
	return nil
}

func (c *Config) applyFile(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	var top map[string]json.RawMessage
	if err := dec.Decode(&top); err != nil {
		return err
	}
	for k := range top {
		if !topLevelKeys[k] {
			return fmt.Errorf("unknown config key %q", k)
		}
	}

	// Members are applied in document order so a repeated section merges into
	// the earlier one, as encoding/json decodes into a struct or map.
	members, err := objectMembers(data)
	if err != nil {
		return err
	}
	sections := map[string]map[string]json.RawMessage{}
	var fc fileConfig
	for _, m := range members {
		if slices.Contains(mapSections, m.key) {
			doc, err := json.Marshal(map[string]json.RawMessage{m.key: m.value})
			if err != nil {
				return err
			}
			strict := json.NewDecoder(bytes.NewReader(doc))
			strict.DisallowUnknownFields()
			if err := strict.Decode(&fc); err != nil {
				return mapJSONError(err)
			}
			continue
		}
		section, err := sectionKeys(m.key, m.value)
		if err != nil {
			return err
		}
		if sections[m.key] == nil {
			sections[m.key] = map[string]json.RawMessage{}
		}
		maps.Copy(sections[m.key], section)
	}
	for _, f := range fields {
		section, key, _ := strings.Cut(f.path, ".")
		if raw, ok := sections[section][key]; ok {
			if err := setFile(f, f.ptr(c), raw); err != nil {
				return err
			}
		}
	}

	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("trailing data after JSON config")
	}

	// The file is usually a ConfigMap, so secrets are rejected even when
	// empty: their presence invites a real value pasted in later.
	for _, f := range fields {
		section, key, _ := strings.Cut(f.path, ".")
		if _, ok := sections[section][key]; ok && f.envOnly {
			return fmt.Errorf("%s is not allowed in the config file; set %s in the environment", f.path, f.env)
		}
	}
	if fc.Endpoints != nil {
		c.Endpoints = fc.Endpoints
	}
	if fc.Profiles != nil {
		c.Profiles = fc.Profiles
	}
	if fc.Bindings != nil {
		c.Bindings = fc.Bindings
	}
	return nil
}

// sectionKeys matches keys case-insensitively and lets a later duplicate win,
// as encoding/json decodes into a struct.
func sectionKeys(name string, raw json.RawMessage) (map[string]json.RawMessage, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return nil, fmt.Errorf("config key %q: %w", name, err)
	}
	if object == nil {
		return nil, nil
	}
	members, err := objectMembers(raw)
	if err != nil {
		return nil, err
	}
	out := map[string]json.RawMessage{}
	for _, m := range members {
		i := slices.IndexFunc(fields, func(f field) bool { return strings.EqualFold(f.path, name+"."+m.key) })
		if i < 0 {
			return nil, fmt.Errorf("unknown config key %q", m.key)
		}
		_, fieldKey, _ := strings.Cut(fields[i].path, ".")
		out[fieldKey] = m.value
	}
	return out, nil
}

type member struct {
	key   string
	value json.RawMessage
}

// objectMembers keeps document order and repeated keys.
func objectMembers(raw []byte) ([]member, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	var out []member
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		m := member{key: tok.(string)}
		if err := dec.Decode(&m.value); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

// setFile leaves the environment's value for an empty string or null.
func setFile(f field, dst any, raw json.RawMessage) error {
	decode := func(v any) error {
		err := json.Unmarshal(raw, v)
		if te, ok := errors.AsType[*json.UnmarshalTypeError](err); ok {
			return fmt.Errorf("json: cannot unmarshal %s into Go struct field fileConfig.%s of type %s", te.Value, f.path, te.Type)
		}
		return err
	}
	switch dst := dst.(type) {
	case *string:
		var s string
		if err := decode(&s); err != nil {
			return err
		}
		override(dst, s)
	case *int:
		var n *int
		if err := decode(&n); err != nil {
			return err
		}
		if n != nil {
			*dst = *n
		}
	case *int32:
		var n *int32
		if err := decode(&n); err != nil {
			return err
		}
		if n != nil {
			*dst = *n
		}
	case *time.Duration:
		var s string
		if err := decode(&s); err != nil {
			return err
		}
		if s != "" {
			d, err := time.ParseDuration(s)
			if err != nil {
				return fmt.Errorf("invalid duration for %s: %w", f.path, err)
			}
			*dst = d
		}
	}
	return nil
}

func override(dst *string, v string) {
	if v != "" {
		*dst = v
	}
}

// MulticaEgressHost returns the host tasks reach serverURL on through a
// gateway rule, or "" and a reason: loopback and IP hosts resolve on the
// gateway itself.
func MulticaEgressHost(serverURL string) (host, reason string) {
	host = URLHost(serverURL)
	if host == "" {
		return "", "it has no parseable host"
	}
	if reason := egress.DeniedHost(host, true); reason != "" {
		return "", reason
	}
	return host, ""
}

// MulticaEgressPort returns 0 for the default 443.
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

// CheckServerURL requires https, as the token is a bearer credential; plain
// http is allowed only on loopback. Errors never echo userinfo or an
// unparseable URL.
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
	if !loopback.AllowedURL(u) {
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

// ParseAXEndpoint treats "host:port", "grpc://" and "http://" as plaintext, as
// ax-server serves it, and "https://" as TLS, e.g. through a proxy. A URL path
// is rejected because grpc.NewClient reports it only as a cryptic resolver
// error.
func ParseAXEndpoint(endpoint string) (target string, tls bool, err error) {
	target = endpoint
	if scheme, rest, ok := strings.Cut(endpoint, "://"); ok {
		switch strings.ToLower(scheme) {
		case "https":
			tls = true
		case "http", "grpc":
		default:
			return "", false, errors.New("scheme must be https, http or grpc")
		}
		target = rest
	}
	if strings.Contains(target, "/") {
		return "", false, errors.New("must be a host:port gRPC endpoint without a URL path")
	}
	if _, _, err := net.SplitHostPort(target); err != nil {
		return "", false, errors.New("must be a host:port gRPC endpoint")
	}
	return target, tls, nil
}

// DefaultRouterConnectPort is the atenet router's CONNECT-TLS listener port.
const DefaultRouterConnectPort = 8444

// RouterConnectAddress is the CONNECT-TLS tunnel's host:port for
// routerEndpoint.
func RouterConnectAddress(routerEndpoint string) (string, error) {
	u, err := url.Parse(strings.TrimRight(routerEndpoint, "/"))
	if err != nil {
		return "", fmt.Errorf("parse router endpoint %q: %w", routerEndpoint, err)
	}
	if u.Host == "" {
		return "", fmt.Errorf("router endpoint %q has no host", routerEndpoint)
	}
	if u.Port() != "" {
		return u.Host, nil
	}
	return net.JoinHostPort(u.Hostname(), strconv.Itoa(DefaultRouterConnectPort)), nil
}

// URLHost returns the normalized hostname of rawURL.
func URLHost(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	return egress.NormalizeHost(u.Hostname())
}

// normalizeHosts keeps empty results so validate can reject them instead of
// silently dropping a typo.
func normalizeHosts(hosts []string) []string {
	if len(hosts) == 0 {
		return nil
	}
	out := make([]string, len(hosts))
	for i, h := range hosts {
		out[i] = egress.NormalizeHost(h)
	}
	return out
}

func (p Profile) normalized() Profile {
	p.DisplayName = strings.TrimSpace(p.DisplayName)
	p.TaskImage = strings.TrimSpace(p.TaskImage)
	p.DefaultModel = strings.TrimSpace(p.DefaultModel)
	for i, h := range p.Harnesses {
		p.Harnesses[i] = strings.ToLower(strings.TrimSpace(h))
	}
	if len(p.DefaultModels) > 0 {
		models := make(map[string]string, len(p.DefaultModels))
		for h, m := range p.DefaultModels {
			models[strings.ToLower(strings.TrimSpace(h))] = strings.TrimSpace(m)
		}
		p.DefaultModels = models
	}
	if p.GitHosts == nil {
		p.GitHosts = slices.Clone(defaultGitHosts)
	}
	for i, h := range p.GitHosts {
		p.GitHosts[i] = egress.NormalizeHost(h)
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
	if p.AgentConfig != nil {
		fragments := make(map[string]json.RawMessage, len(p.AgentConfig))
		for h, raw := range p.AgentConfig {
			if s := strings.TrimSpace(string(raw)); s != "" && s != "null" {
				fragments[strings.ToLower(strings.TrimSpace(h))] = raw
			}
		}
		p.AgentConfig = nil
		if len(fragments) > 0 {
			p.AgentConfig = fragments
		}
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
		out[egress.NormalizeHost(host)] = cred
	}
	return out
}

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
	if len(c.AgentServerKey) < MinAgentServerKeyLen {
		return fmt.Errorf("MULTICA_AGENT_SERVER_KEY is required and must be at least %d bytes: generate one with `openssl rand -hex 32`", MinAgentServerKeyLen)
	}
	if c.AgentServerKey == strings.TrimSpace(c.Multica.Token) {
		return errors.New("MULTICA_AGENT_SERVER_KEY must differ from MULTICA_TOKEN")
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
	c.Atenet.RouterConnect, _ = RouterConnectAddress(c.Atenet.RouterEndpoint)
	if c.Credentials.Namespace == "" {
		return errors.New("missing required field CREDENTIAL_NAMESPACE")
	}
	c.AX.ServerEndpoint = strings.TrimSpace(c.AX.ServerEndpoint)
	if c.AX.ServerEndpoint == "" {
		return errors.New("missing required field AX_SERVER_ENDPOINT")
	}
	var err error
	if c.AX.Target, c.AX.TLS, err = ParseAXEndpoint(c.AX.ServerEndpoint); err != nil {
		return fmt.Errorf("AX_SERVER_ENDPOINT %q %w", c.AX.ServerEndpoint, err)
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
	case "sqlite":
		if strings.TrimSpace(c.Journal.Path) == "" {
			return errors.New("missing required field journal.path (JOURNAL_PATH) when the journal backend is sqlite")
		}
	case "postgres":
		if strings.TrimSpace(c.Journal.PostgresURL) == "" {
			return errors.New("missing required field journal.postgres_url (JOURNAL_POSTGRES_URL) when the journal backend is postgres")
		}
	default:
		return fmt.Errorf("journal.backend %q must be sqlite or postgres", c.Journal.Backend)
	}
	for agentID, b := range c.Bindings {
		hosts := map[string]bool{}
		for i, cred := range b.Credentials {
			if isBlank(cred.Host) {
				return fmt.Errorf("agent_bindings: agent %q credential %d has no host", agentID, i)
			}
			host := egress.NormalizeHost(cred.Host)
			if reason := egress.DeniedHost(host, true); reason != "" {
				return fmt.Errorf("agent_bindings: agent %q credential host %q is not allowed: %s", agentID, cred.Host, reason)
			}
			if hosts[host] {
				return fmt.Errorf("agent_bindings: agent %q declares credentials for host %q twice; the gateway rejects two rules sharing a hostname", agentID, host)
			}
			hosts[host] = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.Endpoints)) {
		if err := validateEndpoint(name, c.Endpoints[name]); err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.Profiles)) {
		p := c.Profiles[name]
		rules, err := c.validateProfile(name, p)
		if err != nil {
			return err
		}
		p.ExtraRules = rules
		c.Profiles[name] = p
	}
	return nil
}

func (c *Config) validateProfile(name string, p Profile) ([]*ateapipb.EgressRule, error) {
	if n := utf8.RuneCountInString(p.DisplayName); n > maxDisplayName {
		return nil, fmt.Errorf("provider_profiles: profile %q display_name exceeds %d characters", name, maxDisplayName)
	}
	if p.TaskImage != "" && !ValidDigest(p.TaskImage) {
		return nil, fmt.Errorf("provider_profiles: profile %q task_image %q must be pinned by a sha256 digest", name, p.TaskImage)
	}
	if err := c.validateProfileModels(name, p); err != nil {
		return nil, err
	}
	switch p.NetworkProfile {
	case NetworkProfileDeveloper, NetworkProfileLocked:
	default:
		return nil, fmt.Errorf("provider_profiles: profile %q network_profile %q must be developer or locked", name, p.NetworkProfile)
	}
	switch p.WebTools {
	case WebToolsBuiltin, WebToolsOff:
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
			if reason := egress.DeniedHost(host, hosts.credentialed); reason != "" {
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
	if err := validateMCP(name, p); err != nil {
		return nil, err
	}
	rules, err := parseExtraRules(name, p.ExtraGatewayRules)
	if err != nil {
		return nil, err
	}
	if err := checkExtraRuleCredentials(name, rules, c.Credentials.Namespace); err != nil {
		return nil, err
	}
	p.ExtraRules = rules
	if err := c.checkProfileHosts(name, p); err != nil {
		return nil, err
	}
	return rules, nil
}

func validateMCP(profile string, p Profile) error {
	for name, server := range p.MCPServers {
		if isBlank(name) {
			return fmt.Errorf("provider_profiles: profile %q mcp_servers has an empty server name", profile)
		}
		u, err := url.Parse(strings.TrimSpace(server.URL))
		if err != nil || u.Host == "" || u.Scheme != "https" {
			return fmt.Errorf("provider_profiles: profile %q mcp_servers entry %q has an unusable url %q (must be https)", profile, name, server.URL)
		}
		host := egress.NormalizeHost(u.Hostname())
		if reason := egress.DeniedHost(host, false); reason != "" {
			return fmt.Errorf("provider_profiles: profile %q mcp_servers entry %q host %q is not allowed: %s", profile, name, host, reason)
		}
	}
	for host := range p.MCPAuth {
		if host == "" {
			return fmt.Errorf("provider_profiles: profile %q mcp_auth has an empty host", profile)
		}
		if reason := egress.DeniedHost(host, true); reason != "" {
			return fmt.Errorf("provider_profiles: profile %q mcp_auth host %q is not allowed: %s", profile, host, reason)
		}
	}
	return nil
}

// TaskImageFor is the profile's task_image, else ax.task_image.
func (c Config) TaskImageFor(p Profile) string {
	if p.TaskImage != "" {
		return p.TaskImage
	}
	return c.AX.TaskImage
}

// validateAgentConfig leaves the harness's own keys unchecked since its schema
// moves independently.
func validateAgentConfig(profile, harness string, raw json.RawMessage) error {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	caps, _ := agentapi.HarnessCapabilities(harness)
	if !caps.AgentConfig {
		return fmt.Errorf("provider_profiles: profile %q harness %s does not support agent_config", profile, harness)
	}
	if len(trimmed) > maxAgentConfigBytes {
		return fmt.Errorf("provider_profiles: profile %q agent_config[%s] exceeds %d bytes", profile, harness, maxAgentConfigBytes)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return fmt.Errorf("provider_profiles: profile %q agent_config[%s] must be a JSON object", profile, harness)
	}
	for _, reserved := range caps.ReservedConfigKeys {
		if _, ok := object[reserved]; ok {
			return fmt.Errorf("provider_profiles: profile %q agent_config[%s] sets reserved key %q: bridge-owned, written per run", profile, harness, reserved)
		}
	}
	return nil
}

func isBlank(s string) bool {
	return strings.TrimSpace(s) == ""
}

func mapJSONError(err error) error {
	if _, key, found := strings.Cut(err.Error(), `unknown field "`); found {
		if key, _, _ := strings.Cut(key, `"`); key != "" {
			return fmt.Errorf("unknown config key %q", key)
		}
	}
	return err
}
