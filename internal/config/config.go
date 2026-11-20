// Package config loads and validates the bridge configuration from
// environment variables and a strict JSON config file.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Profile describes a Multica agent profile.
type Profile struct {
	ActorTemplate string   `json:"actor_template"` // required
	Model         string   `json:"model"`          // required
	Agents        []string `json:"agents"`         // opencode agent names, optional
	GitHosts      []string `json:"git_hosts"`      // default ["github.com","api.github.com"]
	ModelProvider string   `json:"model_provider"` // e.g. "anthropic"; drives egress rules

	// ModelAuthHeader and ModelAuthPrefix override the egress credential
	// header/prefix for the model provider. Empty means "use the provider
	// default" (substrate.ModelAuthHeader). Most providers use
	// "Authorization" + "Bearer "; Anthropic uses "x-api-key" and Google uses
	// "x-goog-api-key", both with no prefix.
	ModelAuthHeader string `json:"model_auth_header,omitempty"`
	ModelAuthPrefix string `json:"model_auth_prefix,omitempty"`

	// MCPHosts allowlists the hostnames of remote MCP servers an agent may
	// configure. The egress rule for each host is injected per actor, so an
	// agent-configured server can only reach an operator-allowlisted host;
	// anything else is dropped (and reported) at claim time.
	MCPHosts []string `json:"mcp_hosts,omitempty"`
	// MCPLocal allows agent-configured local (command) MCP servers to run in
	// the actor sandbox. Off by default: a local server executes arbitrary
	// commands, so it is an explicit operator opt-in.
	MCPLocal bool `json:"mcp_local,omitempty"`

	// MCPServers declares operator-owned remote MCP servers for this
	// profile. The orchestrator writes them into the actor workspace's
	// opencode.json every run under the bridge-owned "mcp" key, merged
	// alongside the claim's agent-configured servers; on a name collision
	// the operator entry wins (the operator owns the trusted tool surface).
	// Each server's host is implicitly allowlisted — declaring it here IS
	// the allowlisting — so no separate mcp_hosts entry is needed.
	MCPServers map[string]MCPServer `json:"mcp_servers,omitempty"`

	// MCPAuth declares gateway-injected credentials for MCP hosts (the
	// operator servers' hosts and any mcp_hosts entry covered by it). The
	// bridge emits the egress rule's header replacement AND writes a
	// placeholder header into the actor's opencode.json entries on that
	// host, mirroring the model provider's apiKey placeholder: the actor
	// config carries no credential material, and the gateway injects the
	// real value in flight. The credential Secret is provisioned by setup
	// (placeholder) and must hold the real value the gateway forwards.
	MCPAuth map[string]MCPCredential `json:"mcp_auth,omitempty"`

	// MCPShareModelHost covers the same-host case explicitly: when set,
	// MCP traffic to the model provider's host rides the model provider's
	// egress rule (no separate rule is emitted) and OpenCode's own provider
	// config supplies the Authorization header. The model credential must
	// then be granted MCP access by the upstream gateway — setup warns, and
	// the operator owns that grant.
	MCPShareModelHost bool `json:"mcp_share_model_host,omitempty"`

	// AgentConfig is a raw OpenCode config fragment (JSON object) the
	// operator supplies per profile. The orchestrator merges it into the
	// actor workspace's opencode.json on every run, under the bridge-owned
	// keys: the reserved keys "mcp" and "skills" in this fragment are
	// rejected at load (the bridge writes those per run). It is best-effort
	// hygiene, not a security boundary — the actor can edit its own workdir
	// config; the egress gateway stays the enforcement layer.
	AgentConfig json.RawMessage `json:"agent_config,omitempty"`

	// NetworkProfile selects the preset of pass-through egress hosts a
	// profile gets beyond its credential rules. "developer" (the default)
	// makes package registries, OS repositories, GitHub content hosts and
	// mise's version host reachable so builds, dependency installs and
	// toolchain downloads work out of the box; "locked" restores the
	// credential-rules-only behavior. All preset rules are allow-only: no
	// credential material is ever injected for them.
	NetworkProfile string `json:"network_profile,omitempty"`
	// AllowedHosts adds pass-through hosts on top of the preset. They never
	// shadow a credentialed rule: a host that already carries one keeps it.
	AllowedHosts []string `json:"allowed_hosts,omitempty"`
	// BlockedHosts carves hosts out of the preset (and out of
	// allowed_hosts). It never suppresses a credentialed rule — a host the
	// operator gave a credential to stays covered by it. Overlap between
	// allowed_hosts and blocked_hosts is rejected at load.
	BlockedHosts []string `json:"blocked_hosts,omitempty"`
}

// Network profiles. "developer" is the default (substrate.DeveloperPresetHosts);
// "locked" keeps only the credential/allowlist rules.
const (
	NetworkProfileDeveloper = "developer"
	NetworkProfileLocked    = "locked"
)

// MCPServer is one operator-owned remote MCP server. https only, same
// validation as agent-configured remote entries.
type MCPServer struct {
	URL string `json:"url"`
}

// MCPCredential declares gateway-injected credential replacement for one MCP
// host. An empty Header defaults to "Authorization" with the "Bearer "
// prefix. The Secret is deterministic (substrate.MCPCredentialRef, key
// "token") unless SecretName/SecretKey override it for installs whose
// credential already lives in an operator-managed Secret.
type MCPCredential struct {
	Header     string `json:"header,omitempty"`
	Prefix     string `json:"prefix,omitempty"`
	SecretName string `json:"secret_name,omitempty"`
	SecretKey  string `json:"secret_key,omitempty"`
}

// HostCredential is one operator-declared egress credential: the header the
// gateway replaces on requests to Host. An empty Header defaults to
// "Authorization" with the "Bearer " prefix.
type HostCredential struct {
	Host   string `json:"host"`
	Header string `json:"header,omitempty"`
	Prefix string `json:"prefix,omitempty"`
}

// Binding maps a Multica agent ID to a profile name.
type Binding struct {
	Profile string `json:"profile"`
	// Credentials are agent-scoped egress credentials: they apply only to
	// runs of this agent, whatever profile it resolves to. Each maps one
	// hostname to a deterministic Secret (substrate.AgentCredentialRef).
	Credentials []HostCredential `json:"credentials,omitempty"`
}

// Config is the top-level runtime configuration.
type Config struct {
	Multica struct {
		ServerURL      string `json:"server_url"`
		Token          string `json:"token"`
		WorkspaceID    string `json:"workspace_id"`
		BridgeName     string `json:"bridge_name"`     // default "Multica Substrate"
		MaxConcurrency int    `json:"max_concurrency"` // default 3
		// Provider is the runtime identity the bridge registers as. Multica
		// keys runtimes on (workspace_id, daemon_id, provider), so a change
		// selects a different runtime row and agents bound to the old one
		// must be rebound. Default "multica_substrate"; set
		// MULTICA_PROVIDER to match a previously registered identity and
		// keep its runtime row (and the agents bound to it) alive.
		Provider string `json:"provider"`
	} `json:"multica"`
	Substrate struct {
		APIEndpoint         string `json:"api_endpoint"`
		RouterEndpoint      string `json:"router_endpoint"`
		Atespace            string `json:"atespace"`
		CredentialNamespace string `json:"credential_namespace"`
		// CredentialProviderNamespace is the namespace Substrate's k8s.io
		// credential provider is installed in; default "ate-system".
		CredentialProviderNamespace string `json:"credential_provider_namespace"`
		// CredentialProviderDeployment is the provider Deployment's name;
		// setup restarts it best-effort after a namespace-policy change.
		// Default "k8s-credential-provider".
		CredentialProviderDeployment string        `json:"credential_provider_deployment"`
		ActorTTL                     time.Duration `json:"actor_ttl"`         // default 168h
		RunDeadline                  time.Duration `json:"run_deadline"`      // default 1h
		SnapshotFidelity             string        `json:"snapshot_fidelity"` // default "MEMORY"
		// ActorImage, ActorMemoryMB and ActorCPUMillis supply ActorTemplate
		// inputs. The image must be digest-pinned and is required by `setup`
		// only; the running bridge never creates templates, so config.Load does
		// not require it.
		ActorImage     string `json:"actor_image"`
		ActorMemoryMB  int32  `json:"actor_memory_mb"`  // default 2048
		ActorCPUMillis int32  `json:"actor_cpu_millis"` // default 2000
	} `json:"substrate"`
	Journal struct {
		Backend     string `json:"backend"` // "sqlite" (default) | "postgres"
		Path        string `json:"path"`    // default "/var/lib/multica-substrate/journal.db"
		PostgresURL string `json:"postgres_url"`
	} `json:"journal"`
	// OpenCodeServerPassword is the shared OpenCode Basic-auth password
	// (OPENCODE_SERVER_PASSWORD). Like the Multica user token it comes from the
	// environment only; it is carried here so a reload can report password
	// rotation as restart-required instead of silently keeping the old value.
	OpenCodeServerPassword string             `json:"-"`
	Profiles               map[string]Profile `json:"provider_profiles"` // required, >=1
	Bindings               map[string]Binding `json:"agent_bindings"`
	DefaultProfile         string             `json:"default_profile"` // required
}

// fileConfig mirrors Config but uses string (and pointer) fields so that
// unset JSON keys are distinguishable from zero values. Durations arrive as
// strings and are parsed separately.
type fileConfig struct {
	Multica *struct {
		ServerURL      string          `json:"server_url"`
		Token          json.RawMessage `json:"token"`
		WorkspaceID    string          `json:"workspace_id"`
		BridgeName     string          `json:"bridge_name"`
		MaxConcurrency *int            `json:"max_concurrency"`
	} `json:"multica"`
	Substrate *struct {
		APIEndpoint         string `json:"api_endpoint"`
		RouterEndpoint      string `json:"router_endpoint"`
		Atespace            string `json:"atespace"`
		CredentialNamespace string `json:"credential_namespace"`
		// CredentialProviderNamespace is where Substrate's k8s.io credential
		// provider is installed; defaults to "ate-system".
		CredentialProviderNamespace string `json:"credential_provider_namespace"`
		// CredentialProviderDeployment is the provider Deployment's name;
		// defaults to "k8s-credential-provider".
		CredentialProviderDeployment string `json:"credential_provider_deployment"`
		ActorTTL                     string `json:"actor_ttl"`
		RunDeadline                  string `json:"run_deadline"`
		SnapshotFidelity             string `json:"snapshot_fidelity"`
		ActorImage                   string `json:"actor_image"`
		ActorMemoryMB                *int32 `json:"actor_memory_mb"`
		ActorCPUMillis               *int32 `json:"actor_cpu_millis"`
	} `json:"substrate"`
	Journal *struct {
		Backend     string          `json:"backend"`
		Path        string          `json:"path"`
		PostgresURL json.RawMessage `json:"postgres_url"`
	} `json:"journal"`
	Profiles       map[string]Profile `json:"provider_profiles"`
	Bindings       map[string]Binding `json:"agent_bindings"`
	DefaultProfile string             `json:"default_profile"`
}

func defaultConfig() Config {
	cfg := Config{}
	cfg.Multica.BridgeName = "Multica Substrate"
	cfg.Multica.Provider = DefaultMulticaProvider
	cfg.Multica.MaxConcurrency = 3
	cfg.Substrate.ActorTTL = 168 * time.Hour
	cfg.Substrate.RunDeadline = time.Hour
	cfg.Substrate.SnapshotFidelity = "MEMORY"
	cfg.Substrate.CredentialProviderNamespace = "ate-system"
	cfg.Substrate.CredentialProviderDeployment = "k8s-credential-provider"
	cfg.Substrate.ActorMemoryMB = 2048
	cfg.Substrate.ActorCPUMillis = 2000
	cfg.Journal.Backend = "sqlite"
	cfg.Journal.Path = "/var/lib/multica-substrate/journal.db"
	cfg.Profiles = map[string]Profile{}
	cfg.Bindings = map[string]Binding{}
	return cfg
}

var defaultGitHosts = []string{"github.com", "api.github.com"}

// normalizeHosts lowercases and trims every entry. Entries that trim to
// empty are KEPT (as "") so validate can reject them loudly — silently
// dropping a host would hide a config typo until the run misses it. Hosts
// match case-insensitively on the wire (the git_hosts convention).
func normalizeHosts(hosts []string) []string {
	if len(hosts) == 0 {
		return nil
	}
	out := make([]string, 0, len(hosts))
	for _, h := range hosts {
		out = append(out, strings.ToLower(strings.TrimSpace(h)))
	}
	return out
}

// DefaultMulticaProvider is the runtime identity the bridge registers as
// when MULTICA_PROVIDER is unset.
const DefaultMulticaProvider = "multica_substrate"

// Load reads env (MULTICA_*/SUBSTRATE_*/JOURNAL_* with exact names below),
// then optionally --config JSON (file fields override env; unknown keys rejected).
func Load(env []string, jsonConfig []byte) (Config, error) {
	cfg := defaultConfig()

	envMap := map[string]string{}
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}

	// Apply env values (defaults < env < file).
	if v, ok := envMap["MULTICA_SERVER_URL"]; ok {
		cfg.Multica.ServerURL = v
	}
	if v, ok := envMap["MULTICA_TOKEN"]; ok {
		cfg.Multica.Token = v
	}
	if v, ok := envMap["MULTICA_WORKSPACE_ID"]; ok {
		cfg.Multica.WorkspaceID = v
	}
	if v, ok := envMap["MULTICA_BRIDGE_NAME"]; ok {
		cfg.Multica.BridgeName = v
	}
	if v, ok := envMap["MULTICA_PROVIDER"]; ok {
		cfg.Multica.Provider = v
	}
	if v, ok := envMap["MAX_CONCURRENCY"]; ok && v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return Config{}, fmt.Errorf("invalid MAX_CONCURRENCY %q: %w", v, err)
		}
		cfg.Multica.MaxConcurrency = n
	}
	if v, ok := envMap["SUBSTRATE_API_ENDPOINT"]; ok {
		cfg.Substrate.APIEndpoint = v
	}
	if v, ok := envMap["SUBSTRATE_ROUTER_ENDPOINT"]; ok {
		cfg.Substrate.RouterEndpoint = v
	}
	if v, ok := envMap["SUBSTRATE_ATESPACE"]; ok {
		cfg.Substrate.Atespace = v
	}
	if v, ok := envMap["SUBSTRATE_CREDENTIAL_NAMESPACE"]; ok {
		cfg.Substrate.CredentialNamespace = v
	}
	if v, ok := envMap["SUBSTRATE_CREDENTIAL_PROVIDER_NAMESPACE"]; ok {
		cfg.Substrate.CredentialProviderNamespace = v
	}
	if v, ok := envMap["SUBSTRATE_CREDENTIAL_PROVIDER_DEPLOYMENT"]; ok {
		cfg.Substrate.CredentialProviderDeployment = v
	}
	if v, ok := envMap["SUBSTRATE_ACTOR_TTL"]; ok && v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return Config{}, fmt.Errorf("invalid SUBSTRATE_ACTOR_TTL %q: %w", v, err)
		}
		cfg.Substrate.ActorTTL = d
	}
	if v, ok := envMap["SUBSTRATE_RUN_DEADLINE"]; ok && v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return Config{}, fmt.Errorf("invalid SUBSTRATE_RUN_DEADLINE %q: %w", v, err)
		}
		cfg.Substrate.RunDeadline = d
	}
	if v, ok := envMap["SUBSTRATE_SNAPSHOT_FIDELITY"]; ok {
		cfg.Substrate.SnapshotFidelity = v
	}
	if v, ok := envMap["SUBSTRATE_ACTOR_IMAGE"]; ok {
		cfg.Substrate.ActorImage = v
	}
	if v, ok := envMap["SUBSTRATE_ACTOR_MEMORY_MB"]; ok && v != "" {
		n, err := strconv.ParseInt(v, 10, 32)
		if err != nil {
			return Config{}, fmt.Errorf("invalid SUBSTRATE_ACTOR_MEMORY_MB %q: %w", v, err)
		}
		cfg.Substrate.ActorMemoryMB = int32(n)
	}
	if v, ok := envMap["SUBSTRATE_ACTOR_CPU_MILLIS"]; ok && v != "" {
		n, err := strconv.ParseInt(v, 10, 32)
		if err != nil {
			return Config{}, fmt.Errorf("invalid SUBSTRATE_ACTOR_CPU_MILLIS %q: %w", v, err)
		}
		cfg.Substrate.ActorCPUMillis = int32(n)
	}
	if v, ok := envMap["JOURNAL_BACKEND"]; ok {
		cfg.Journal.Backend = v
	}
	if v, ok := envMap["JOURNAL_PATH"]; ok {
		cfg.Journal.Path = v
	}
	if v, ok := envMap["JOURNAL_POSTGRES_URL"]; ok {
		cfg.Journal.PostgresURL = v
	}
	if v, ok := envMap["OPENCODE_SERVER_PASSWORD"]; ok {
		cfg.OpenCodeServerPassword = v
	}

	if len(jsonConfig) > 0 {
		if err := applyFile(&cfg, jsonConfig); err != nil {
			return Config{}, err
		}
	}

	for name, p := range cfg.Profiles {
		if p.GitHosts == nil {
			p.GitHosts = slices.Clone(defaultGitHosts)
			cfg.Profiles[name] = p
		}
		// The developer preset is the default: an unset network_profile
		// selects it explicitly so the resolved value is unambiguous.
		switch strings.ToLower(strings.TrimSpace(p.NetworkProfile)) {
		case "", NetworkProfileDeveloper:
			p.NetworkProfile = NetworkProfileDeveloper
		case NetworkProfileLocked:
			p.NetworkProfile = NetworkProfileLocked
		}
		// Preset knobs are hostnames and hosts match case-insensitively on
		// the wire; normalize like git_hosts and the MCPAuth keys.
		p.AllowedHosts = normalizeHosts(p.AllowedHosts)
		p.BlockedHosts = normalizeHosts(p.BlockedHosts)
		cfg.Profiles[name] = p
		// Normalize a literal JSON null (or whitespace) agent_config to
		// absent: json decodes null into a non-empty RawMessage, and the
		// per-run merge should treat it the same as an omitted field.
		if p.AgentConfig != nil && strings.TrimSpace(string(p.AgentConfig)) == "" ||
			string(p.AgentConfig) == "null" {
			p.AgentConfig = nil
			cfg.Profiles[name] = p
		}
		// MCPAuth keys are hostnames; normalize them to lowercase/trimmed so
		// egress rule emission and the per-run placeholder-header injection
		// can look up by the same normalized host the rules carry.
		if len(p.MCPAuth) > 0 {
			normalized := make(map[string]MCPCredential, len(p.MCPAuth))
			for host, cred := range p.MCPAuth {
				normalized[strings.ToLower(strings.TrimSpace(host))] = cred
			}
			p.MCPAuth = normalized
			cfg.Profiles[name] = p
		}
		// git_hosts emit egress rules keyed by the raw value, but git sends a
		// lowercase Host header — a mixed-case entry would produce a rule the
		// traffic never matches (and a miss under deny-by-default). Normalize
		// like the MCPAuth keys. An entry that trims to empty stays empty and
		// is skipped downstream (rule emission and the collision check), so
		// the existing empty-entry behavior is unchanged.
		if len(p.GitHosts) > 0 {
			for i, host := range p.GitHosts {
				p.GitHosts[i] = strings.ToLower(strings.TrimSpace(host))
			}
			cfg.Profiles[name] = p
		}
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// topLevelKeys is the allowlist of keys permitted at the top level of the JSON
// config. Unknown top-level keys are rejected with the exact error text the
// brief requires, independent of encoding/json's message wording.
var topLevelKeys = map[string]bool{
	"multica":           true,
	"substrate":         true,
	"journal":           true,
	"provider_profiles": true,
	"agent_bindings":    true,
	"default_profile":   true,
}

func applyFile(cfg *Config, data []byte) error {
	rawDec := json.NewDecoder(bytes.NewReader(data))
	var top map[string]json.RawMessage
	if err := rawDec.Decode(&top); err != nil {
		return err
	}
	for k := range top {
		if !topLevelKeys[k] {
			return fmt.Errorf("unknown config key %q", k)
		}
	}

	// Strict struct decode (unknown nested fields rejected and mapped).
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	var fc fileConfig
	if err := dec.Decode(&fc); err != nil {
		return mapJSONError(err)
	}
	// Reject trailing data (e.g. `{...} {...}` or `{...} trailing`).
	var extra struct{}
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("trailing data after JSON config")
	}

	// Secrets never belong in the JSON config file: it is commonly a
	// ConfigMap (world-readable to the namespace) and is logged/validated by
	// tooling. The Multica user token and the journal DSN come from the environment
	// (backed by a Kubernetes Secret) so they cannot be committed or rendered.
	if fc.Multica != nil && fc.Multica.Token != nil {
		return errors.New("multica.token is not allowed in the config file; set MULTICA_TOKEN in the environment")
	}
	if fc.Journal != nil && fc.Journal.PostgresURL != nil {
		return errors.New("journal.postgres_url is not allowed in the config file; set JOURNAL_POSTGRES_URL in the environment")
	}

	if fc.Multica != nil {
		if fc.Multica.ServerURL != "" {
			cfg.Multica.ServerURL = fc.Multica.ServerURL
		}
		if fc.Multica.WorkspaceID != "" {
			cfg.Multica.WorkspaceID = fc.Multica.WorkspaceID
		}
		if fc.Multica.BridgeName != "" {
			cfg.Multica.BridgeName = fc.Multica.BridgeName
		}
		if fc.Multica.MaxConcurrency != nil {
			cfg.Multica.MaxConcurrency = *fc.Multica.MaxConcurrency
		}
	}
	if fc.Substrate != nil {
		if fc.Substrate.APIEndpoint != "" {
			cfg.Substrate.APIEndpoint = fc.Substrate.APIEndpoint
		}
		if fc.Substrate.RouterEndpoint != "" {
			cfg.Substrate.RouterEndpoint = fc.Substrate.RouterEndpoint
		}
		if fc.Substrate.Atespace != "" {
			cfg.Substrate.Atespace = fc.Substrate.Atespace
		}
		if fc.Substrate.CredentialProviderNamespace != "" {
			cfg.Substrate.CredentialProviderNamespace = fc.Substrate.CredentialProviderNamespace
		}
		if fc.Substrate.CredentialProviderDeployment != "" {
			cfg.Substrate.CredentialProviderDeployment = fc.Substrate.CredentialProviderDeployment
		}
		if fc.Substrate.CredentialNamespace != "" {
			cfg.Substrate.CredentialNamespace = fc.Substrate.CredentialNamespace
		}
		if fc.Substrate.ActorTTL != "" {
			d, err := time.ParseDuration(fc.Substrate.ActorTTL)
			if err != nil {
				return fmt.Errorf("invalid duration for actor_ttl: %w", err)
			}
			cfg.Substrate.ActorTTL = d
		}
		if fc.Substrate.RunDeadline != "" {
			d, err := time.ParseDuration(fc.Substrate.RunDeadline)
			if err != nil {
				return fmt.Errorf("invalid duration for run_deadline: %w", err)
			}
			cfg.Substrate.RunDeadline = d
		}
		if fc.Substrate.SnapshotFidelity != "" {
			cfg.Substrate.SnapshotFidelity = fc.Substrate.SnapshotFidelity
		}
		if fc.Substrate.ActorImage != "" {
			cfg.Substrate.ActorImage = fc.Substrate.ActorImage
		}
		if fc.Substrate.ActorMemoryMB != nil {
			cfg.Substrate.ActorMemoryMB = *fc.Substrate.ActorMemoryMB
		}
		if fc.Substrate.ActorCPUMillis != nil {
			cfg.Substrate.ActorCPUMillis = *fc.Substrate.ActorCPUMillis
		}
	}
	if fc.Journal != nil {
		if fc.Journal.Backend != "" {
			cfg.Journal.Backend = fc.Journal.Backend
		}
		if fc.Journal.Path != "" {
			cfg.Journal.Path = fc.Journal.Path
		}
	}
	if fc.Profiles != nil {
		cfg.Profiles = fc.Profiles
	}
	if fc.Bindings != nil {
		cfg.Bindings = fc.Bindings
	}
	if fc.DefaultProfile != "" {
		cfg.DefaultProfile = fc.DefaultProfile
	}
	return nil
}

// validate mutates the config in place (provider and other normalizations
// below), so it takes a pointer receiver: with a value receiver the
// normalization writes landed on a copy and were discarded, letting a raw
// MULTICA_PROVIDER reach registration and fail the strict response echo.
func (c *Config) validate() error {
	if c.Multica.ServerURL == "" {
		return errors.New("missing required field MULTICA_SERVER_URL")
	}
	// The Multica user token is sent as a bearer credential to this URL; plaintext
	// transport is only acceptable for loopback destinations (same rule as the
	// substrate adapter). An empty host ("https://") is equally unusable.
	u, err := url.Parse(c.Multica.ServerURL)
	if err != nil || u.Host == "" || u.Scheme != "https" && (u.Scheme != "http" || !isLoopbackHost(u.Hostname())) {
		return fmt.Errorf("MULTICA_SERVER_URL %q must be https (http is only allowed on loopback)", c.Multica.ServerURL)
	}
	if c.Multica.Token == "" {
		return errors.New("missing required field MULTICA_TOKEN")
	}
	// The provider is the runtime identity the server keys registration on;
	// the server normalizes it to lowercase, so validate the RAW value here
	// and fail a space-ridden value at load instead of at register time,
	// then store the normalized value: the client's strict registration
	// echo check compares what it sends against the server's lowercased
	// copy, so an un-normalized provider would register onto a new runtime
	// row and then fail every response validation.
	if strings.ContainsAny(c.Multica.Provider, " \t\r\n") {
		return fmt.Errorf("MULTICA_PROVIDER %q must not contain whitespace", c.Multica.Provider)
	}
	c.Multica.Provider = strings.ToLower(strings.TrimSpace(c.Multica.Provider))
	if c.Multica.Provider == "" {
		return errors.New("MULTICA_PROVIDER is empty")
	}
	// No upper bound: the worker pool, not the bridge, bounds real concurrency.
	if c.Multica.MaxConcurrency <= 0 {
		return fmt.Errorf("multica.max_concurrency (MAX_CONCURRENCY) must be positive, got %d", c.Multica.MaxConcurrency)
	}
	if c.Multica.WorkspaceID == "" {
		return errors.New("missing required field MULTICA_WORKSPACE_ID")
	}
	if c.Substrate.APIEndpoint == "" {
		return errors.New("missing required field SUBSTRATE_API_ENDPOINT")
	}
	if c.Substrate.RouterEndpoint == "" {
		return errors.New("missing required field SUBSTRATE_ROUTER_ENDPOINT")
	}
	// Every claim builds an HTTP client against this endpoint, which requires
	// an absolute URL with an http(s) scheme and a host; a scheme-less value
	// would pass load and fail every claim late — after journal writes,
	// template ensure, actor create and egress-policy apply.
	if ru, err := url.Parse(c.Substrate.RouterEndpoint); err != nil || ru.Host == "" ||
		ru.Scheme != "http" && ru.Scheme != "https" {
		return fmt.Errorf("SUBSTRATE_ROUTER_ENDPOINT %q must be an absolute http or https URL with a host", c.Substrate.RouterEndpoint)
	}
	if c.Substrate.Atespace == "" {
		return errors.New("missing required field SUBSTRATE_ATESPACE")
	}
	if c.Substrate.CredentialNamespace == "" {
		return errors.New("missing required field SUBSTRATE_CREDENTIAL_NAMESPACE")
	}
	// Non-positive durations would give in-flight runs no window and make the
	// shutdown drain abandon immediately; clamp at the config boundary instead.
	if c.Substrate.ActorTTL <= 0 {
		return fmt.Errorf("substrate.actor_ttl (SUBSTRATE_ACTOR_TTL) must be positive, got %s", c.Substrate.ActorTTL)
	}
	if c.Substrate.RunDeadline <= 0 {
		return fmt.Errorf("substrate.run_deadline (SUBSTRATE_RUN_DEADLINE) must be positive, got %s", c.Substrate.RunDeadline)
	}
	// These template inputs are shared by every profile; mirror setup's checks
	// so an invalid value fails at load instead of at the next `setup` run.
	switch strings.ToUpper(strings.TrimSpace(c.Substrate.SnapshotFidelity)) {
	case "", "MEMORY", "VOLUMES", "ROOTFS":
	default:
		return fmt.Errorf("substrate.snapshot_fidelity %q must be MEMORY, VOLUMES, or ROOTFS", c.Substrate.SnapshotFidelity)
	}
	if c.Substrate.ActorMemoryMB <= 0 {
		return fmt.Errorf("substrate.actor_memory_mb must be > 0, got %d", c.Substrate.ActorMemoryMB)
	}
	if c.Substrate.ActorCPUMillis <= 0 || c.Substrate.ActorCPUMillis > 999999 {
		return fmt.Errorf("substrate.actor_cpu_millis must be in (0, 999999], got %d", c.Substrate.ActorCPUMillis)
	}
	if len(c.Profiles) == 0 {
		return errors.New("missing required field provider_profiles")
	}
	if c.DefaultProfile == "" {
		return errors.New("missing required field default_profile")
	}
	if _, ok := c.Profiles[c.DefaultProfile]; !ok {
		return fmt.Errorf("default_profile %q not found in provider_profiles", c.DefaultProfile)
	}
	// Profile fields that setup requires: an invalid profile would otherwise
	// only fail when a task claims it (or at the next `setup` run).
	for name, p := range c.Profiles {
		if p.ActorTemplate == "" {
			return fmt.Errorf("profile %q has no actor_template", name)
		}
		if p.Model == "" {
			return fmt.Errorf("profile %q has no model", name)
		}
	}
	// An unsupported backend only fails at openJournal (startup), and a
	// postgres backend without a DSN dies in an opaque pgx ping error;
	// reject both at load instead. The backend arrives from JOURNAL_BACKEND
	// or journal.backend in the file (both above), and the DSN is
	// environment-only (the file path rejects it as a secret), so this
	// single check covers every entry path.
	switch c.Journal.Backend {
	case "", "sqlite":
		// A non-empty sqlite path is required: an empty JOURNAL_PATH would
		// otherwise override the default with an unusable empty DSN.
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
	// Every binding must reference an existing profile; otherwise a task bound
	// to a mistyped profile only fails when that agent is claimed.
	for agentID, b := range c.Bindings {
		if _, ok := c.Profiles[b.Profile]; !ok {
			return fmt.Errorf("agent_bindings: agent %q bound to unknown profile %q", agentID, b.Profile)
		}
		for i, cred := range b.Credentials {
			if strings.TrimSpace(cred.Host) == "" {
				return fmt.Errorf("agent_bindings: agent %q credential %d has no host", agentID, i)
			}
		}
	}
	// MCP allowlist inputs are validated here so a typo fails at load instead
	// of silently dropping every agent-configured server at claim time.
	for name, p := range c.Profiles {
		for i, host := range p.MCPHosts {
			if strings.TrimSpace(host) == "" {
				return fmt.Errorf("provider_profiles: profile %q mcp_hosts entry %d is empty", name, i)
			}
		}
		switch p.NetworkProfile {
		case "", NetworkProfileDeveloper, NetworkProfileLocked:
		default:
			return fmt.Errorf("provider_profiles: profile %q network_profile %q must be developer or locked", name, p.NetworkProfile)
		}
		for i, host := range p.AllowedHosts {
			if host == "" {
				return fmt.Errorf("provider_profiles: profile %q allowed_hosts entry %d is empty", name, i)
			}
		}
		for i, host := range p.BlockedHosts {
			if host == "" {
				return fmt.Errorf("provider_profiles: profile %q blocked_hosts entry %d is empty", name, i)
			}
		}
		for _, allowed := range p.AllowedHosts {
			if slices.Contains(p.BlockedHosts, allowed) {
				return fmt.Errorf("provider_profiles: profile %q host %q is in both allowed_hosts and blocked_hosts", name, allowed)
			}
		}
		// A dotted model_provider becomes a literal egress rule hostname
		// (Profile.ModelHost). Rule hostnames are bare, and the
		// host-collision check above plus mcp_share_model_host compare
		// against bare hosts — a value carrying a scheme, port or path
		// would emit a rule that never matches gateway traffic
		// (deny-by-default) while silently missing every comparison.
		// Reject it at load instead of failing every run at the gateway.
		if m := strings.ToLower(strings.TrimSpace(p.ModelProvider)); strings.Contains(m, ".") {
			if u, err := url.Parse("https://" + m); err != nil || u.Hostname() != m || u.Port() != "" {
				return fmt.Errorf("provider_profiles: profile %q model_provider %q must be a bare hostname (no scheme, port, or path) or a built-in provider family", name, p.ModelProvider)
			}
		}
		if err := validateAgentConfig(name, p.AgentConfig); err != nil {
			return err
		}
		if err := c.validateMCPProfile(name, p); err != nil {
			return err
		}
	}
	return nil
}

// maxAgentConfigBytes caps the raw agent_config fragment so a pasted blob
// cannot bloat the per-run config write into the actor workspace.
const maxAgentConfigBytes = 64 << 10

// agentConfigReservedKeys are the opencode.json keys the bridge owns and
// rewrites every run; a fragment carrying them would be silently overwritten,
// so it is rejected at load instead.
var agentConfigReservedKeys = []string{"mcp", "skills"}

// ModelHost maps a Profile.ModelProvider to its API hostname. A value that
// contains a dot is treated as a literal hostname. Known provider families
// accept both the bare name and a "<family>-..." variant (for example
// "anthropic-beta" or "google-vertex"). An unknown value with no dot yields ""
// (no model rule; documented behavior).
func (p Profile) ModelHost() string {
	m := strings.ToLower(strings.TrimSpace(p.ModelProvider))
	if strings.Contains(m, ".") {
		return m
	}
	switch p.ModelFamily() {
	case "anthropic":
		return "api.anthropic.com"
	case "google":
		return "generativelanguage.googleapis.com"
	}
	switch {
	case m == "openai" || strings.HasPrefix(m, "openai-"):
		return "api.openai.com"
	case m == "openrouter" || strings.HasPrefix(m, "openrouter-"):
		return "openrouter.ai"
	case m == "mistral" || strings.HasPrefix(m, "mistral-"):
		return "api.mistral.ai"
	default:
		return ""
	}
}

// ModelFamily reports the provider family of the profile's model provider:
// "anthropic", "google", or "" for every other (openai-compatible) provider.
func (p Profile) ModelFamily() string {
	m := strings.ToLower(strings.TrimSpace(p.ModelProvider))
	switch {
	case m == "anthropic" || strings.HasPrefix(m, "anthropic-"):
		return "anthropic"
	case m == "google" || m == "gemini" || strings.HasPrefix(m, "google-") ||
		strings.HasPrefix(m, "gemini-"):
		return "google"
	default:
		return ""
	}
}

// validateAgentConfig checks one profile's raw agent_config fragment: absent
// or null is fine, anything else must be a JSON object (arrays, strings and
// numbers are load errors), must not carry the bridge-owned keys, and must
// not bloat the per-run write. OpenCode's own keys are NOT validated here:
// OpenCode is tolerant of unknown keys and the pinned OpenCode version moves
// independently of this bridge — verify keys against the pinned version's
// config schema, not current docs.
func validateAgentConfig(profile string, raw json.RawMessage) error {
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
	for _, reserved := range agentConfigReservedKeys {
		if _, ok := object[reserved]; ok {
			return fmt.Errorf("provider_profiles: profile %q agent_config sets reserved key %q: bridge-owned, written per run", profile, reserved)
		}
	}
	return nil
}

// validateMCPProfile checks one profile's operator MCP declarations: server
// shapes and the egress rule-source collision set. The gateway rejects two
// egress rules sharing a hostname ("ties with ..."), so every host that would
// produce a CREDENTIALED rule (git hosts, the model host, the Multica host,
// agent-binding credentials bound to this profile, mcp_auth hosts) may appear
// at most once. Allow-only sources (operator mcp_servers, mcp_hosts) may
// freely repeat a host — one gateway host can serve many servers — and a
// host with a credential rule is already reachable, so an allow-only overlap
// with it is harmless: the credential rule is emitted once and covers them.
// mcp_share_model_host exempts the model host explicitly.
func (c Config) validateMCPProfile(profile string, p Profile) error {
	for name, server := range p.MCPServers {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("provider_profiles: profile %q mcp_servers has an empty server name", profile)
		}
		u, err := url.Parse(strings.TrimSpace(server.URL))
		if err != nil || u.Host == "" || u.Scheme != "https" {
			return fmt.Errorf("provider_profiles: profile %q mcp_servers entry %q has an unusable url %q (must be https)", profile, name, server.URL)
		}
	}
	for host := range p.MCPAuth {
		if strings.TrimSpace(host) == "" {
			return fmt.Errorf("provider_profiles: profile %q mcp_auth has an empty host", profile)
		}
	}

	// The credentialed rule sources, keyed by host. take rejects a second
	// credentialed source on the same host.
	sources := map[string]string{}
	take := func(host, what string) error {
		if prev, ok := sources[host]; ok {
			return fmt.Errorf("provider_profiles: profile %q egress rule for host %q is declared twice (%s and %s); the gateway rejects two rules sharing a hostname",
				profile, host, prev, what)
		}
		sources[host] = what
		return nil
	}
	for _, host := range p.GitHosts {
		host = strings.ToLower(strings.TrimSpace(host))
		if host == "" {
			continue
		}
		if err := take(host, "git_hosts"); err != nil {
			return err
		}
	}
	if mh := p.ModelHost(); mh != "" {
		if err := take(mh, "model_provider"); err != nil {
			return err
		}
	}
	if u, err := url.Parse(c.Multica.ServerURL); err == nil && u.Hostname() != "" {
		if err := take(strings.ToLower(u.Hostname()), "the Multica server host"); err != nil {
			return err
		}
	}
	for agentID, b := range c.Bindings {
		if b.Profile != profile {
			continue
		}
		for _, cred := range b.Credentials {
			host := strings.ToLower(strings.TrimSpace(cred.Host))
			if host == "" {
				continue
			}
			if err := take(host, fmt.Sprintf("agent_bindings credentials (agent %q)", agentID)); err != nil {
				return err
			}
		}
	}
	for host := range p.MCPAuth {
		host = strings.ToLower(strings.TrimSpace(host))
		if host == "" {
			continue
		}
		if p.MCPShareModelHost && host == p.ModelHost() {
			continue // the model rule covers this host by explicit opt-in
		}
		if err := take(host, "mcp_auth"); err != nil {
			return err
		}
	}

	// The MCP allow-only sources (operator servers and mcp_hosts) collapse to
	// a host set: one gateway host may serve many servers, and the operator
	// may declare a server on a host it also allowlists for agents. Each
	// distinct host must then be covered by a credential (mcp_auth — the
	// credential rule makes it reachable) or collide with nothing: a second
	// rule on a credentialed host would tie at the gateway, not at load.
	mcpHosts2 := map[string]string{} // host -> human source, for the error
	for name, server := range p.MCPServers {
		u, err := url.Parse(strings.TrimSpace(server.URL))
		if err != nil || u.Host == "" || u.Scheme != "https" {
			continue // already rejected above with a dedicated message
		}
		host := strings.ToLower(u.Hostname())
		if _, ok := mcpHosts2[host]; !ok {
			mcpHosts2[host] = fmt.Sprintf("mcp_servers entry %q", name)
		}
	}
	for _, host := range p.MCPHosts {
		host = strings.ToLower(strings.TrimSpace(host))
		if host == "" {
			continue
		}
		if _, ok := mcpHosts2[host]; !ok {
			mcpHosts2[host] = "mcp_hosts"
		}
	}
	for host, what := range mcpHosts2 {
		if _, ok := p.MCPAuth[host]; ok {
			continue // covered by the credential rule; no separate rule is emitted
		}
		if p.MCPShareModelHost && host == p.ModelHost() {
			continue // covered by the model rule by explicit opt-in
		}
		if prev, ok := sources[host]; ok {
			return fmt.Errorf("provider_profiles: profile %q egress rule for host %q is declared twice (%s and %s); the gateway rejects two rules sharing a hostname — cover the host with mcp_auth, or set mcp_share_model_host for the model provider's host",
				profile, host, prev, what)
		}
	}
	return nil
}

// ProfileFor returns the profile for a Multica agent ID (explicit binding, else default).
func (c Config) ProfileFor(agentID string) (Profile, error) {
	if b, ok := c.Bindings[agentID]; ok {
		if p, ok := c.Profiles[b.Profile]; ok {
			return p, nil
		}
		return Profile{}, fmt.Errorf("agent %q bound to unknown profile %q", agentID, b.Profile)
	}
	if p, ok := c.Profiles[c.DefaultProfile]; ok {
		return p, nil
	}
	return Profile{}, fmt.Errorf("no profile configured for agent %q", agentID)
}

// isLoopbackHost reports whether host is a loopback destination: "localhost"
// or an IP in the loopback range.
func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// mapJSONError rewrites the encoding/json unknown-field error into the
// project's canonical form while passing all other errors through unchanged.
func mapJSONError(err error) error {
	msg := err.Error()
	// encoding/json reports DisallowUnknownFields failures as:
	//   json: unknown field "bogus"
	if _, key, found := strings.Cut(msg, `unknown field "`); found {
		if key, _, _ := strings.Cut(key, `"`); key != "" {
			return fmt.Errorf("unknown config key %q", key)
		}
	}
	return err
}
