package config

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

var goodImage = "ghcr.io/x/y@sha256:" + strings.Repeat("a", 64)

var requiredEnv = []string{
	"MULTICA_SERVER_URL=https://m.example",
	"MULTICA_TOKEN=t",
	"MULTICA_WORKSPACE_ID=w",
	"ATENET_ROUTER_ENDPOINT=https://router.example.com",
	"CREDENTIAL_NAMESPACE=creds",
	"AX_SERVER_ENDPOINT=ax:8080",
	"AX_ATESPACE=multica-ax",
	"AX_TASK_IMAGE=" + goodImage,
}

const profilesJSON = `"provider_profiles":{"p":{"model":"m"}}`

// minimalDoc is a config file with one profile plus the given extra top-level
// members (comma-prefixed when non-empty).
func minimalDoc(extra string) []byte {
	if extra != "" {
		extra = "," + extra
	}
	return []byte(`{` + profilesJSON + extra + `}`)
}

// profileDoc is a config file whose only profile "p" has the given body.
func profileDoc(body string) []byte {
	return []byte(`{"provider_profiles":{"p":` + body + `}}`)
}

// withEnv returns requiredEnv plus kv; later entries override earlier ones.
func withEnv(kv ...string) []string {
	return append(slices.Clone(requiredEnv), kv...)
}

func withoutEnv(prefix string) []string {
	return slices.DeleteFunc(slices.Clone(requiredEnv), func(kv string) bool {
		return strings.HasPrefix(kv, prefix)
	})
}

func TestLoadDefaults(t *testing.T) {
	c, err := Load(requiredEnv, minimalDoc(""))
	require.NoError(t, err)
	require.Equal(t, "Multica AX", c.Multica.BridgeName)
	require.Equal(t, 3, c.Multica.MaxConcurrency)
	require.Equal(t, 168*time.Hour, c.AX.TaskTTL)
	require.Equal(t, time.Hour, c.AX.RunDeadline)
	require.Equal(t, goodImage, c.AX.TaskImage)
	require.Equal(t, int32(2048), c.AX.TaskMemoryMB)
	require.Equal(t, int32(2000), c.AX.TaskCPUMillis)
	require.Equal(t, "sqlite", c.Journal.Backend)
	require.Equal(t, "/var/lib/multica-ax/journal.db", c.Journal.Path)
	require.Equal(t, "https://m.example", c.Multica.ServerURL)
	require.Equal(t, "ate-system", c.Credentials.ProviderNamespace)
	require.Equal(t, "k8s-credential-provider", c.Credentials.ProviderDeployment)
	p := c.Profiles["p"]
	require.Equal(t, []string{"github.com", "api.github.com"}, p.GitHosts)
	require.Equal(t, NetworkProfileDeveloper, p.NetworkProfile)
	require.Empty(t, p.ModelAuthHeader)
	require.Empty(t, p.ModelAuthPrefix)
	require.Nil(t, p.AgentConfig)
	require.Empty(t, p.ExtraRules)
}

// Helm renders unset values as "", which must keep the defaults.
func TestLoadIgnoresEmptyEnv(t *testing.T) {
	c, err := Load(withEnv("MULTICA_BRIDGE_NAME=", "CREDENTIAL_PROVIDER_NAMESPACE=", "JOURNAL_BACKEND="), minimalDoc(""))
	require.NoError(t, err)
	require.Equal(t, "Multica AX", c.Multica.BridgeName)
	require.Equal(t, "ate-system", c.Credentials.ProviderNamespace)
	require.Equal(t, "sqlite", c.Journal.Backend)
}

func TestLoadPrecedence(t *testing.T) {
	env := withEnv(
		"MULTICA_BRIDGE_NAME=A",
		"AX_TASK_IMAGE=file@sha256:"+strings.Repeat("b", 64),
		"AX_TASK_MEMORY_MB=1024",
		"AX_TASK_CPU_MILLIS=500",
		"ATENET_ROUTER_CA_FILE=/etc/ca.pem",
		"ATENET_ROUTER_SERVER_NAME=router.internal",
	)
	c, err := Load(env, minimalDoc(""))
	require.NoError(t, err)
	require.Equal(t, "A", c.Multica.BridgeName)
	require.Equal(t, "file@sha256:"+strings.Repeat("b", 64), c.AX.TaskImage)
	require.Equal(t, int32(1024), c.AX.TaskMemoryMB)
	require.Equal(t, int32(500), c.AX.TaskCPUMillis)

	c, err = Load(env, minimalDoc(`
		"multica":{"bridge_name":"B","max_concurrency":100},
		"ax":{"server_endpoint":"other:9090","atespace":"ax2","task_image":"repo@sha256:`+strings.Repeat("c", 64)+`","task_memory_mb":8192,"task_cpu_millis":3000},
		"atenet":{"router_ca_file":"/etc/other-ca.pem"}`))
	require.NoError(t, err)
	require.Equal(t, "B", c.Multica.BridgeName)
	require.Equal(t, 100, c.Multica.MaxConcurrency)
	require.Equal(t, "other:9090", c.AX.ServerEndpoint)
	require.Equal(t, "ax2", c.AX.Atespace)
	require.Equal(t, "repo@sha256:"+strings.Repeat("c", 64), c.AX.TaskImage)
	require.Equal(t, int32(8192), c.AX.TaskMemoryMB)
	require.Equal(t, int32(3000), c.AX.TaskCPUMillis)
	require.Equal(t, "/etc/other-ca.pem", c.Atenet.RouterCAFile)
	require.Equal(t, "router.internal", c.Atenet.RouterServerName)
	require.Empty(t, c.Atenet.RouterClientCertFile)
}

func TestLoadRejects(t *testing.T) {
	tests := []struct {
		name string
		env  []string
		doc  []byte
		want string
	}{
		{"missing router endpoint", withoutEnv("ATENET_ROUTER_ENDPOINT="), nil, "missing required field ATENET_ROUTER_ENDPOINT"},
		{"missing credential namespace", withoutEnv("CREDENTIAL_NAMESPACE="), nil, "missing required field CREDENTIAL_NAMESPACE"},
		{"missing ax endpoint", withoutEnv("AX_"), nil, "missing required field AX_SERVER_ENDPOINT"},
		{"missing atespace", withoutEnv("AX_ATESPACE="), nil, "missing required field AX_ATESPACE"},
		{"missing task image", withoutEnv("AX_TASK_IMAGE="), minimalDoc(""), "missing required field AX_TASK_IMAGE"},
		{"missing profiles", requiredEnv, nil, "provider_profiles"},
		{"tag-only image", withEnv("AX_TASK_IMAGE=ghcr.io/x/y:latest"), minimalDoc(""), "must be pinned by a sha256 digest"},
		{"untagged image", withEnv("AX_TASK_IMAGE=ghcr.io/x/y"), minimalDoc(""), "must be pinned by a sha256 digest"},
		{"short digest", withEnv("AX_TASK_IMAGE=ghcr.io/x/y@sha256:zzzz"), minimalDoc(""), "must be pinned by a sha256 digest"},
		{"uppercase digest", withEnv("AX_TASK_IMAGE=ghcr.io/x/y@sha256:" + strings.Repeat("A", 64)), minimalDoc(""), "must be pinned by a sha256 digest"},
		{"ax endpoint with unknown scheme", withEnv("AX_SERVER_ENDPOINT=ftp://ax:8080"), nil, "scheme"},
		{"ax endpoint with scheme and path", withEnv("AX_SERVER_ENDPOINT=https://ax:8080/v1"), nil, "host:port"},
		{"ax endpoint with path", withEnv("AX_SERVER_ENDPOINT=ax:8080/"), nil, "host:port"},
		{"ax endpoint without port", withEnv("AX_SERVER_ENDPOINT=ax"), nil, "host:port"},
		{"bad MAX_CONCURRENCY", withEnv("MAX_CONCURRENCY=abc"), minimalDoc(""), "MAX_CONCURRENCY"},
		{"zero MAX_CONCURRENCY", withEnv("MAX_CONCURRENCY=0"), minimalDoc(""), "MAX_CONCURRENCY"},
		{"zero max_concurrency", requiredEnv, minimalDoc(`"multica":{"max_concurrency":0}`), "max_concurrency"},
		{"negative max_concurrency", requiredEnv, minimalDoc(`"multica":{"max_concurrency":-1}`), "max_concurrency"},
		{"bad memory", withEnv("AX_TASK_MEMORY_MB=nope"), minimalDoc(""), "AX_TASK_MEMORY_MB"},
		{"zero memory", withEnv("AX_TASK_MEMORY_MB=0"), minimalDoc(""), "task_memory_mb"},
		{"zero cpu", withEnv("AX_TASK_CPU_MILLIS=0"), minimalDoc(""), "task_cpu_millis"},
		{"cpu too large", withEnv("AX_TASK_CPU_MILLIS=1000000"), minimalDoc(""), "task_cpu_millis"},
		{"bad env ttl", withEnv("AX_TASK_TTL=not-a-duration"), minimalDoc(""), "AX_TASK_TTL"},
		{"bad env deadline", withEnv("AX_RUN_DEADLINE=bad"), nil, "AX_RUN_DEADLINE"},
		{"bad file ttl", requiredEnv, minimalDoc(`"ax":{"task_ttl":"not-a-duration"}`), "ax.task_ttl"},
		{"bad file deadline", requiredEnv, minimalDoc(`"ax":{"run_deadline":"not-a-duration"}`), "ax.run_deadline"},
		{"negative env ttl", withEnv("AX_TASK_TTL=-1h"), nil, "must be positive"},
		{"negative env deadline", withEnv("AX_RUN_DEADLINE=-1h"), nil, "must be positive"},
		{"negative file ttl", requiredEnv, []byte(`{"ax":{"task_ttl":"-1h"}}`), "must be positive"},
		{"negative file deadline", requiredEnv, []byte(`{"ax":{"run_deadline":"-1h"}}`), "must be positive"},
		{"blank journal path", withEnv("JOURNAL_PATH= "), minimalDoc(""), "journal.path"},
		{"unknown env backend", withEnv("JOURNAL_BACKEND=postgress"), minimalDoc(""), `journal.backend "postgress"`},
		{"unknown file backend", requiredEnv, minimalDoc(`"journal":{"backend":"mysql"}`), `journal.backend "mysql"`},
		{"postgres without DSN", withEnv("JOURNAL_BACKEND=postgres"), minimalDoc(""), "journal.postgres_url"},
		{"unknown top-level key", nil, []byte(`{"provider_profiles":{},"bogus":1}`), `unknown config key "bogus"`},
		{"unknown nested key", requiredEnv, minimalDoc(`"multica":{"server_url":"s","bogus":1}`), `unknown config key "bogus"`},
		{"trailing object", requiredEnv, []byte(`{` + profilesJSON + `} {}`), "trailing data"},
		{"trailing garbage", requiredEnv, []byte(`{` + profilesJSON + `} trailing`), ""},
		{"token in file", requiredEnv, minimalDoc(`"multica":{"token":"mat_secret"}`), "multica.token"},
		{"empty token in file", requiredEnv, minimalDoc(`"multica":{"token":""}`), "multica.token"},
		{"null token in file", requiredEnv, minimalDoc(`"multica":{"token":null}`), "multica.token"},
		{"dsn in file", requiredEnv, minimalDoc(`"journal":{"postgres_url":"postgres://u:p@db/x"}`), "journal.postgres_url"},
		{"empty dsn in file", requiredEnv, minimalDoc(`"journal":{"postgres_url":""}`), "journal.postgres_url"},
		{"null dsn in file", requiredEnv, minimalDoc(`"journal":{"postgres_url":null}`), "journal.postgres_url"},
		{"binding credential IP", requiredEnv, minimalDoc(`"agent_bindings":{"a":{"credentials":[{"host":"10.0.0.9"}]}}`), `agent "a" credential host "10.0.0.9" is not allowed`},
		{"binding credential wildcard", requiredEnv, minimalDoc(`"agent_bindings":{"a":{"credentials":[{"host":"*.internal"}]}}`), `agent "a" credential host "*.internal" is not allowed`},
		{"binding credential blank host", requiredEnv, minimalDoc(`"agent_bindings":{"a":{"credentials":[{"host":" "}]}}`), `agent "a" credential 0 has no host`},
		{"removed default_profile", requiredEnv, minimalDoc(`"default_profile":"p"`), `config key "default_profile" was removed: every claim runs with the profile of the runtime it arrived on`},
		{"removed native_runtimes", requiredEnv, minimalDoc(`"multica":{"native_runtimes":true}`), `config key "multica.native_runtimes" was removed: every profile always registers its own runtime`},
		{"removed legacy_runtime", requiredEnv, minimalDoc(`"multica":{"legacy_runtime":false}`), `config key "multica.legacy_runtime" was removed: the single runtime is gone; bind agents to the runtime of their profile`},
		{"removed provider", requiredEnv, minimalDoc(`"multica":{"provider":"multica_ax"}`), `config key "multica.provider" was removed: each runtime is typed by its profile's harness`},
		{"removed binding profile", requiredEnv, minimalDoc(`"agent_bindings":{"agent-9":{"profile":"p"}}`), `config key "agent_bindings.agent-9.profile" was removed: an agent runs with the profile of the runtime it is bound to`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(tc.env, tc.doc)
			require.Error(t, err)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestLoadServerURLScheme(t *testing.T) {
	tests := []struct {
		url string
		ok  bool
	}{
		{"https://m.example", true},
		{"http://localhost:8080", true},
		{"http://127.0.0.1:8080", true},
		{"http://[::1]:8080", true},
		{"http://multica.multica.svc:8080", false},
		{"http://multica.multica.svc.cluster.local:8080", false},
		{"http://m.example", false},
		{"http://[::ffff:10.0.0.1]:8080", false},
		{"ftp://m.example", false},
		{"://bad", false},
		{"https://", false},
	}
	for _, tt := range tests {
		_, err := Load(withEnv("MULTICA_SERVER_URL="+tt.url), minimalDoc(""))
		if tt.ok {
			require.NoErrorf(t, err, "URL %q should be accepted", tt.url)
		} else {
			require.ErrorContainsf(t, err, "MULTICA_SERVER_URL", "URL %q should be rejected", tt.url)
		}
	}
}

func TestLoopbackHost(t *testing.T) {
	for host, want := range map[string]bool{
		"localhost":         true,
		"LOCALHOST":         true,
		"foo.localhost":     true,
		"Foo.LocalHost":     true,
		"localhost.example": false,
		"notlocalhost":      false,
		"::1":               true,
		"127.0.0.1":         true,
		"127.0.0.2":         true,
		"10.0.0.1":          false,
		"m.example":         false,
	} {
		require.Equalf(t, want, LoopbackHost(host), "%s", host)
	}
}

func TestCheckServerURL(t *testing.T) {
	for raw, want := range map[string]string{
		"https://m.example":               "",
		"https://m.example:8443":          "",
		"http://127.0.0.1:8080":           "",
		"http://localhost:8080":           "",
		"http://multica.multica.svc:8080": "must be https",
		"http://m.example":                "must be https",
		"https://m.example.:443":          "must not end its host with a dot",
		"https://m.example:99999":         "invalid port",
		"http://evil.com#@127.0.0.1":      "must be https",
		"http://a@127.0.0.1":              "not an absolute URL",
		"https://tok:secret@m.example":    "not an absolute URL",
		"https://secret@m.example:99999":  "not an absolute URL",
		"https://m.example/%zzsecret":     "not a valid URL",
	} {
		err := CheckServerURL(raw)
		if want == "" {
			require.NoErrorf(t, err, "%s", raw)
		} else {
			require.ErrorContainsf(t, err, want, "%s", raw)
			require.NotContainsf(t, err.Error(), "secret", "%s", raw)
		}
	}
}

func TestMulticaEgressPort(t *testing.T) {
	for url, want := range map[string]int32{
		"https://m.example":      0,
		"https://m.example:443":  0,
		"https://m.example:8443": 8443,
	} {
		require.Equalf(t, want, MulticaEgressPort(url), "%s", url)
	}
}

func TestLoadAXEndpointSchemes(t *testing.T) {
	for _, ep := range []string{"ax:8080", "grpc://ax:8080", "HTTPS://ax.example:443"} {
		_, err := Load(withEnv("AX_SERVER_ENDPOINT="+ep), minimalDoc(""))
		require.NoErrorf(t, err, "endpoint %q should be accepted", ep)
	}
}

func TestLoadRouterEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		ok       bool
	}{
		{"https://router.example.com", true},
		{"http://127.0.0.1:8080", true},
		{"router:80", false},
		{"ftp://x", false},
		{"https://", false},
		{"not a url", false},
	}
	for _, tt := range tests {
		_, err := Load(withEnv("ATENET_ROUTER_ENDPOINT="+tt.endpoint), minimalDoc(""))
		if tt.ok {
			require.NoErrorf(t, err, "endpoint %q should be accepted", tt.endpoint)
		} else {
			require.ErrorContainsf(t, err, "ATENET_ROUTER_ENDPOINT", "endpoint %q should be rejected", tt.endpoint)
		}
	}
}

func TestNativeRuntimeIdentity(t *testing.T) {
	for _, tc := range []struct {
		p              Profile
		provider, name string
	}{
		{Profile{}, "opencode", "OpenCode (AX, p)"},
		{Profile{Harness: HarnessClaudeCode}, "claude", "Claude Code (AX, p)"},
		{Profile{Harness: HarnessCodex, RuntimeName: "Fast"}, "codex", "Fast"},
	} {
		require.Equal(t, tc.provider, tc.p.NativeProvider())
		require.Equal(t, tc.name, tc.p.NativeRuntimeName("p"))
	}
	c, err := Load(requiredEnv, profileDoc(`{"model":"m","runtime_name":"  Named  "}`))
	require.NoError(t, err)
	require.Equal(t, "Named", c.Profiles["p"].RuntimeName)
}

func TestLoadJournalPostgres(t *testing.T) {
	c, err := Load(withEnv("JOURNAL_BACKEND=postgres", "JOURNAL_POSTGRES_URL=postgres://u:p@db/x"), minimalDoc(""))
	require.NoError(t, err)
	require.Equal(t, "postgres", c.Journal.Backend)
	require.Equal(t, "postgres://u:p@db/x", c.Journal.PostgresURL)
}

func TestLoadProfileModelAuthFields(t *testing.T) {
	c, err := Load(requiredEnv, profileDoc(`{"model":"m","model_provider":"anthropic","model_auth_header":"x-tenant-key","model_auth_prefix":"Key "}`))
	require.NoError(t, err)
	p := c.Profiles["p"]
	require.Equal(t, "anthropic", p.ModelProvider)
	require.Equal(t, "x-tenant-key", p.ModelAuthHeader)
	require.Equal(t, "Key ", p.ModelAuthPrefix)
}

func TestLoadHostNormalization(t *testing.T) {
	c, err := Load(requiredEnv, profileDoc(`{"model":"m",
		"git_hosts":["GitHub.com", " api.github.com "],
		"allowed_hosts":["  API.Internal.Example.COM ","cache.example.com"],
		"blocked_hosts":["Crates.io"],
		"mcp_hosts":[" Tools.Example.com"],
		"mcp_auth":{"  MCP.Example.com ":{"header":"X-Key"}}}`))
	require.NoError(t, err)
	p := c.Profiles["p"]
	require.Equal(t, []string{"github.com", "api.github.com"}, p.GitHosts)
	require.Equal(t, []string{"api.internal.example.com", "cache.example.com"}, p.AllowedHosts)
	require.Equal(t, []string{"crates.io"}, p.BlockedHosts)
	require.Equal(t, []string{"tools.example.com"}, p.MCPHosts)
	require.Contains(t, p.MCPAuth, "mcp.example.com")
}

// The stored image is what the task spec carries, so it is trimmed.
func TestLoadTrimsTaskImage(t *testing.T) {
	c, err := Load(withEnv("AX_TASK_IMAGE= "+goodImage+" "), minimalDoc(""))
	require.NoError(t, err)
	require.Equal(t, goodImage, c.AX.TaskImage)
}

func TestValidDigest(t *testing.T) {
	digest := strings.Repeat("a", 64)
	require.True(t, ValidDigest("ghcr.io/multica-ai/actor-opencode:dev@sha256:"+digest))
	require.True(t, ValidDigest("repo@sha256:"+digest))
	for _, img := range []string{
		"",
		"repo:latest",
		"repo@sha256:",
		"@sha256:" + digest,
		"a@b@sha256:" + digest,
		" repo@sha256:" + digest,
		"repo@sha256:" + digest[:63],
		"repo@sha256:" + digest + "g",
		"repo@sha256:" + strings.ToUpper(digest),
	} {
		require.False(t, ValidDigest(img), img)
	}
}

func TestURLHost(t *testing.T) {
	for in, want := range map[string]string{
		"https://multica.example.com":          "multica.example.com",
		"https://multica.example.com:8443/api": "multica.example.com",
		"  https://Multica.Example.COM/path  ": "multica.example.com",
		"":                                     "",
		"://bad":                               "",
		"not a url":                            "",
	} {
		require.Equal(t, want, URLHost(in), "URLHost(%q)", in)
	}
}

func TestLoadNetworkProfile(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  string
	}{
		{"developer", NetworkProfileDeveloper},
		{"locked", NetworkProfileLocked},
		{" Locked ", NetworkProfileLocked},
	} {
		c, err := Load(requiredEnv, profileDoc(`{"model":"m","network_profile":"`+tc.value+`"}`))
		require.NoError(t, err, tc.value)
		require.Equal(t, tc.want, c.Profiles["p"].NetworkProfile)
	}
}

func TestLoadWebTools(t *testing.T) {
	for value, want := range map[string]string{"": WebToolsBuiltin, "builtin": WebToolsBuiltin, " Off ": WebToolsOff} {
		c, err := Load(requiredEnv, profileDoc(`{"model":"m","web_tools":"`+value+`"}`))
		require.NoError(t, err, value)
		require.Equal(t, want, c.Profiles["p"].WebTools)
	}
}

func TestLoadRejectsProfile(t *testing.T) {
	const replaceHeaders = `"effects":{"replaceHeaders":[{"header":"Authorization","prefix":"Bearer ","credentialUri":"ate-secret://k8s.io/default/s/token"}]}`
	tests := []struct {
		name string
		body string
		want string
	}{
		{"unknown network profile", `{"model":"m","network_profile":"open"}`, `network_profile "open"`},
		{"unknown web tools", `{"model":"m","web_tools":"mcp"}`, `web_tools "mcp" must be builtin or off`},
		{"blank allowed host", `{"model":"m","allowed_hosts":["   "]}`, `allowed_hosts entry 0 is empty`},
		{"allowed and blocked overlap", `{"model":"m","allowed_hosts":["pypi.org"],"blocked_hosts":["pypi.org"]}`, `both allowed_hosts and blocked_hosts`},
		{"agent_config array", `{"model":"m","agent_config":[]}`, "must be a JSON object"},
		{"agent_config string", `{"model":"m","agent_config":"no"}`, "must be a JSON object"},
		{"agent_config number", `{"model":"m","agent_config":42}`, "must be a JSON object"},
		{"agent_config mcp key", `{"model":"m","agent_config":{"mcp":{}}}`, `reserved key "mcp"`},
		{"agent_config skills key", `{"model":"m","agent_config":{"skills":[]}}`, `reserved key "skills"`},
		{"agent_config too large", `{"model":"m","agent_config":{"note":"` + strings.Repeat("x", 66<<10) + `"}}`, "exceeds 65536 bytes"},
		{"mcp server http", `{"model":"m","mcp_servers":{"x":{"url":"http://m.example.com"}}}`, "must be https"},
		{"mcp server bad url", `{"model":"m","mcp_servers":{"x":{"url":"not a url"}}}`, "unusable url"},
		{"mcp server blank name", `{"model":"m","mcp_servers":{" ":{"url":"https://m.example.com"}}}`, "empty server name"},
		{"mcp_auth blank host", `{"model":"m","mcp_auth":{" ":{}}}`, "empty host"},
		{"git host and mcp_auth", `{"model":"m","git_hosts":["github.com"],"mcp_auth":{"github.com":{}}}`, `host "github.com" is declared twice (git_hosts and mcp_auth)`},
		{"model host and mcp server", `{"model":"m","model_provider":"gw.internal","mcp_servers":{"tools":{"url":"https://gw.internal/mcp"}}}`, `declared twice (model_provider and`},
		{"multica host and mcp_auth", `{"model":"m","mcp_auth":{"m.example":{}}}`, `declared twice (the Multica server host and mcp_auth)`},
		{"model_provider with port", `{"model":"m","model_provider":"litellm.internal:8443"}`, "must be a bare hostname"},
		{"model_provider with scheme", `{"model":"m","model_provider":"https://litellm.internal"}`, "must be a bare hostname"},
		{"model_provider with path", `{"model":"m","model_provider":"litellm.internal/v1"}`, "must be a bare hostname"},
		{"model_provider with userinfo", `{"model":"m","model_provider":"user:pass@litellm.internal"}`, "must be a bare hostname"},
		{"model_provider with space", `{"model":"m","model_provider":"litellm.internal extra"}`, "must be a bare hostname"},
		{"extra rule bare *", `{"model":"m","extra_gateway_rules":[{"https":{"hostnames":["*"]}}]}`, `extra_gateway_rules[0].https.hostnames[0]: "*" is not allowed`},
		{"extra rule IP", `{"model":"m","extra_gateway_rules":[{"https":{"hostnames":["1.2.3.4"]}}]}`, "IP addresses cannot be used"},
		{"extra rule localhost", `{"model":"m","extra_gateway_rules":[{"https":{"hostnames":["api.localhost"]}}]}`, `"api.localhost" is not allowed`},
		{"extra rule http credential", `{"model":"m","extra_gateway_rules":[{"http":{"hostnames":["hooks.internal.example"],` + replaceHeaders + `}}]}`, "not allowed on an http rule"},
		{"extra rule wildcard credential", `{"model":"m","extra_gateway_rules":[{"https":{"hostnames":["*.internal.example"],` + replaceHeaders + `}}]}`, "not allowed with wildcard hostname"},
		{"extra rule passthrough without ports", `{"model":"m","extra_gateway_rules":[{"tlsPassthrough":{"hostnames":["db.internal.example"]}}]}`, "required, set numbers or all"},
		{"extra rule two kinds", `{"model":"m","extra_gateway_rules":[{"https":{"hostnames":["a.internal.example"]},"http":{"hostnames":["a.internal.example"]}}]}`, "extra_gateway_rules[0]: exactly one of http, https, or tlsPassthrough is required"},
		{"extra rule unknown field", `{"model":"m","extra_gateway_rules":[{"https":{"hostnames":["a.internal.example"],"bogus":1}}]}`, "extra_gateway_rules[0] is not a valid ateapi.v1.EgressRule"},
		{"extra rule not an object", `{"model":"m","extra_gateway_rules":[["https"]]}`, "extra_gateway_rules[0] is not a valid ateapi.v1.EgressRule"},
		{"extra rule on mcp_auth host", `{"model":"m","mcp_auth":{"mcp.example.com":{}},"extra_gateway_rules":[{"https":{"hostnames":["mcp.example.com"]}}]}`, `"mcp.example.com", which carries a credential-bearing egress rule`},
		{"extra rule on git host", `{"model":"m","git_hosts":["github.com"],"extra_gateway_rules":[{"https":{"hostnames":["github.com"]}}]}`, `"github.com", which carries a credential-bearing egress rule`},
		{"extra rule on model host", `{"model":"m","model_provider":"gw.internal","extra_gateway_rules":[{"https":{"hostnames":["gw.internal"]}}]}`, `"gw.internal", which carries a credential-bearing egress rule`},
		{"extra rule on multica host", `{"model":"m","extra_gateway_rules":[{"https":{"hostnames":["m.example"]}}]}`, `"m.example", which carries a credential-bearing egress rule`},
		{"unknown harness", `{"model":"m","harness":"aider"}`, `harness "aider" must be opencode, claude-code or codex`},
		{"claude-code on openai", `{"model":"m","harness":"claude-code","model_provider":"openai"}`, "harness claude-code needs model_provider anthropic"},
		{"claude-code without provider", `{"model":"m","harness":"claude-code"}`, "harness claude-code needs model_provider anthropic"},
		{"codex on anthropic", `{"model":"m","harness":"codex","model_provider":"anthropic"}`, "harness codex needs model_provider openai"},
		{"codex model_auth_header", `{"model":"m","harness":"codex","model_provider":"gw.internal","model_auth_header":"x-api-key"}`, `model_auth_header "x-api-key" is not supported`},
		{"codex agent_config", `{"model":"m","harness":"codex","model_provider":"openai","agent_config":{"a":1}}`, "harness codex does not support agent_config"},
		{"claude-code agents", `{"model":"m","harness":"claude-code","model_provider":"anthropic","agents":["build"]}`, "agents is only supported by the opencode harness"},
		{"codex agents", `{"model":"m","harness":"codex","model_provider":"openai","agents":["build"]}`, "agents is only supported by the opencode harness"},
		{"unpinned task_image", `{"model":"m","task_image":"ghcr.io/x/claude:latest"}`, `task_image "ghcr.io/x/claude:latest" must be pinned by a sha256 digest`},
		{"missing model", `{}`, `profile "p" has no model`},
		{"unknown model_provider family", `{"model":"m","model_provider":"unknownvendor"}`, `model_provider "unknownvendor" is neither a built-in provider family`},
		{"model_provider IP", `{"model":"m","model_provider":"10.1.2.3"}`, `model_provider "10.1.2.3" is not allowed: IP addresses cannot be used`},
		{"model_provider wildcard", `{"model":"m","model_provider":"*.gw.internal"}`, `model_provider "*.gw.internal" is not allowed: a credential cannot be injected on a wildcard host`},
		{"blank git host", `{"model":"m","git_hosts":[""]}`, "git_hosts entry 0 is empty"},
		{"git host IP", `{"model":"m","git_hosts":["10.0.0.5"]}`, `git_hosts entry "10.0.0.5" is not allowed: IP addresses cannot be used`},
		{"git host wildcard", `{"model":"m","git_hosts":["*.github.com"]}`, `git_hosts entry "*.github.com" is not allowed: a credential cannot be injected on a wildcard host`},
		{"blank mcp host", `{"model":"m","mcp_hosts":[" "]}`, "mcp_hosts entry 0 is empty"},
		{"mcp host localhost", `{"model":"m","mcp_hosts":["mcp.localhost"]}`, `mcp_hosts entry "mcp.localhost" is not allowed`},
		{"allowed host bare *", `{"model":"m","allowed_hosts":["*"]}`, `allowed_hosts entry "*" is not allowed: it matches every host`},
		{"allowed host inner wildcard", `{"model":"m","allowed_hosts":["cdn.*.example"]}`, `allowed_hosts entry "cdn.*.example" is not allowed: a wildcard may only be the whole leftmost label`},
		{"mcp_auth wildcard", `{"model":"m","mcp_auth":{"*.mcp.example":{}}}`, `mcp_auth host "*.mcp.example" is not allowed`},
		{"mcp server IP", `{"model":"m","mcp_servers":{"x":{"url":"https://10.1.2.3/mcp"}}}`, `mcp_servers entry "x" host "10.1.2.3" is not allowed`},
		{"claude-code custom header", `{"model":"m","harness":"claude-code","model_provider":"gw.internal","model_auth_header":"X-Gateway-Key"}`, `model_auth_header "X-Gateway-Key" is not supported`},
		{"claude-code google header", `{"model":"m","harness":"claude-code","model_provider":"gw.internal","model_auth_header":"x-goog-api-key"}`, `model_auth_header "x-goog-api-key" is not supported`},
		{"claude-code bearer to anthropic", `{"model":"m","harness":"claude-code","model_provider":"anthropic","model_auth_header":"Authorization"}`, `model_auth_header "Authorization" is not supported`},
		{"codex custom header", `{"model":"m","harness":"codex","model_provider":"gw.internal","model_auth_header":"X-Gateway-Key"}`, `model_auth_header "X-Gateway-Key" is not supported`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(requiredEnv, profileDoc(tc.body))
			require.Error(t, err)
			require.ErrorContains(t, err, tc.want)
			require.ErrorContains(t, err, `profile "p"`)
		})
	}
}

func TestLoadRejectsBindingCredentialCollision(t *testing.T) {
	for _, tc := range []struct {
		creds string
		want  string
	}{
		{`[{"host":"c.internal.example"},{"host":"C.Internal.Example"}]`, `agent "agent-1" declares credentials for host "c.internal.example" twice`},
		{`[{"host":"m.example"}]`, `agent "agent-1" credential host "m.example" is the Multica server host`},
	} {
		doc := `{
			"provider_profiles": {"p": {"model":"m"}},
			"agent_bindings": {"agent-1": {"credentials":` + tc.creds + `}}
		}`
		_, err := Load(requiredEnv, []byte(doc))
		require.ErrorContains(t, err, tc.want)
	}
}

// Extra rules are never overridden, so an agent credential on one of their
// hosts fails at load instead of at every claim.
func TestLoadRejectsBindingCredentialOnExtraRuleHost(t *testing.T) {
	doc := `{
		"provider_profiles": {"p": {"model":"m"}, "q": {"model":"m","extra_gateway_rules":[{"https":{"hostnames":["C.internal.example"]}}]}},
		"agent_bindings": {"agent-1": {"credentials":[{"host":"c.internal.example"}]}}
	}`
	_, err := Load(requiredEnv, []byte(doc))
	require.ErrorContains(t, err, `agent "agent-1" credential host "c.internal.example" is selected by profile "q" extra_gateway_rules[0]`)
}

// An agent's credential replaces a profile's rule for its host on that
// agent's tasks only, so it never collides with a profile's hosts at load.
func TestLoadAcceptsBindingCredentialOnProfileHost(t *testing.T) {
	for _, profile := range []string{
		`{"model":"m","mcp_auth":{"c.internal.example":{}}}`,
		`{"model":"m","git_hosts":["c.internal.example"]}`,
		`{"model":"m","mcp_hosts":["c.internal.example"]}`,
	} {
		doc := `{
			"provider_profiles": {"p": {"model":"m"}, "q": ` + profile + `},
			"agent_bindings": {"agent-1": {"credentials":[{"host":"c.internal.example"}]}}
		}`
		_, err := Load(requiredEnv, []byte(doc))
		require.NoError(t, err, profile)
	}
}

// Each agent's gateway carries only its own binding credentials, so two agents
// may hold credentials for the same host.
func TestLoadAcceptsSharedBindingCredentialHost(t *testing.T) {
	doc := `{
		"provider_profiles": {"p": {"model":"m"}},
		"agent_bindings": {
			"agent-1": {"credentials":[{"host":"c.internal.example"}]},
			"agent-2": {"credentials":[{"host":"c.internal.example"}]}
		}
	}`
	_, err := Load(requiredEnv, []byte(doc))
	require.NoError(t, err)
}

func TestLoadAcceptsProfile(t *testing.T) {
	for _, body := range []string{
		`{"model":"m","agent_config":null}`,
		`{"model":"m","model_provider":"gw.internal","mcp_share_model_host":true,"mcp_servers":{"tools":{"url":"https://gw.internal/mcp"}}}`,
		`{"model":"m","model_provider":"litellm.internal"}`,
		`{"model":"m","model_provider":"Litellm.Internal"}`,
		`{"model":"m","model_provider":"anthropic"}`,
		`{"model":"m","model_provider":"openai-compatible"}`,
		`{"model":"m","allowed_hosts":["*.githubusercontent.com"],"mcp_hosts":["*.mcp.example"]}`,
		`{"model":"m","harness":"claude-code","model_provider":"gw.internal","model_auth_header":"X-Api-Key"}`,
		`{"model":"m","harness":"claude-code","model_provider":"gw.internal","model_auth_header":"Authorization"}`,
	} {
		c, err := Load(requiredEnv, profileDoc(body))
		require.NoError(t, err, body)
		require.Nil(t, c.Profiles["p"].AgentConfig)
	}
}

func TestLoadHarness(t *testing.T) {
	tests := []struct {
		body      string
		harness   string
		taskImage string
	}{
		{`{"model":"m"}`, HarnessOpenCode, ""},
		{`{"model":"m","harness":" OpenCode "}`, HarnessOpenCode, ""},
		{`{"model":"m","harness":"Claude-Code","model_provider":"anthropic"}`, HarnessClaudeCode, ""},
		{`{"model":"m","harness":"claude-code","model_provider":"gw.internal","model_auth_header":"x-api-key"}`, HarnessClaudeCode, ""},
		{`{"model":"m","harness":"codex","model_provider":"openai"}`, HarnessCodex, ""},
		{`{"model":"m","harness":"codex","model_provider":"gw.internal","model_auth_header":"Authorization"}`, HarnessCodex, ""},
		{`{"model":"m","task_image":" ` + goodImage + ` "}`, HarnessOpenCode, goodImage},
	}
	for _, tt := range tests {
		c, err := Load(requiredEnv, profileDoc(tt.body))
		require.NoError(t, err, tt.body)
		require.Equal(t, tt.harness, c.Profiles["p"].Harness, tt.body)
		require.Equal(t, tt.taskImage, c.Profiles["p"].TaskImage, tt.body)
	}
}

// The reserved keys are OpenCode's bridge-owned opencode.json keys; other
// harnesses take agent_config as their own settings.
func TestLoadAgentConfigReservedKeysOnlyForOpenCode(t *testing.T) {
	_, err := Load(requiredEnv, profileDoc(`{"model":"m","agent_config":{"mcp":{}}}`))
	require.ErrorContains(t, err, `reserved key "mcp"`)

	c, err := Load(requiredEnv, profileDoc(`{"model":"m","harness":"claude-code","model_provider":"anthropic","agent_config":{"mcp":{},"skills":[]}}`))
	require.NoError(t, err)
	require.JSONEq(t, `{"mcp":{},"skills":[]}`, string(c.Profiles["p"].AgentConfig))
}

func TestProfileHarnessModel(t *testing.T) {
	tests := []struct {
		harness string
		model   string
		want    string
	}{
		{"", "anthropic/claude-sonnet-4-5", "anthropic/claude-sonnet-4-5"},
		{HarnessOpenCode, "litellm/z-ai/glm#fast", "litellm/z-ai/glm#fast"},
		{HarnessClaudeCode, "anthropic/claude-sonnet-4-5", "claude-sonnet-4-5"},
		{HarnessClaudeCode, "claude-sonnet-4-5", "claude-sonnet-4-5"},
		// Only the provider prefix is stripped; the id keeps its own slashes.
		{HarnessCodex, "litellm/openai/gpt-5", "openai/gpt-5"},
	}
	for _, tt := range tests {
		require.Equal(t, tt.want, Profile{Harness: tt.harness}.HarnessModel(tt.model), "%s %s", tt.harness, tt.model)
	}
}

func TestConfigTaskImageFor(t *testing.T) {
	var c Config
	c.AX.TaskImage = goodImage
	require.Equal(t, goodImage, c.TaskImageFor(Profile{}))
	override := "ghcr.io/x/claude@sha256:" + strings.Repeat("b", 64)
	require.Equal(t, override, c.TaskImageFor(Profile{TaskImage: override}))
}

func TestLoadProfileAgentConfig(t *testing.T) {
	c, err := Load(requiredEnv, profileDoc(`{"model":"m","agent_config":{
		"websearch": false,
		"permissions": [{"action":"webfetch","resource":"*","effect":"deny"}]
	}}`))
	require.NoError(t, err)
	require.JSONEq(t, `{"websearch":false,"permissions":[{"action":"webfetch","resource":"*","effect":"deny"}]}`,
		string(c.Profiles["p"].AgentConfig))
}

// One gateway host may serve several servers and also be covered by mcp_auth:
// that is a single rule, not a collision.
func TestLoadProfileMCPServersSharingAuthHost(t *testing.T) {
	c, err := Load(requiredEnv, profileDoc(`{
		"model": "m",
		"model_provider": "gw.internal",
		"mcp_servers": {
			"tools": {"url": "https://mcp.example.com/v1"},
			"search": {"url": "https://mcp.example.com/search"}
		},
		"mcp_hosts": ["mcp.example.com"],
		"mcp_auth": {"mcp.example.com": {}}
	}`))
	require.NoError(t, err)
	p := c.Profiles["p"]
	require.Equal(t, "https://mcp.example.com/v1", p.MCPServers["tools"].URL)
	require.Equal(t, HostAuth{}, p.MCPAuth["mcp.example.com"])
}

func TestProfileModelHost(t *testing.T) {
	for provider, want := range map[string]string{
		"anthropic":              "api.anthropic.com",
		"anthropic-beta":         "api.anthropic.com",
		"google":                 "generativelanguage.googleapis.com",
		"gemini":                 "generativelanguage.googleapis.com",
		"openai":                 "api.openai.com",
		"openrouter":             "openrouter.ai",
		"mistral":                "api.mistral.ai",
		"custom.example.com":     "custom.example.com",
		"  Custom.Example.COM  ": "custom.example.com",
		"unknownvendor":          "",
		"":                       "",
	} {
		require.Equal(t, want, Profile{ModelProvider: provider}.ModelHost(), provider)
	}
}

func TestProfileModelAuthFamily(t *testing.T) {
	tests := []struct {
		profile Profile
		want    string
	}{
		{Profile{ModelProvider: "anthropic"}, "anthropic"},
		{Profile{ModelProvider: "google"}, "google"},
		{Profile{ModelProvider: "openai"}, ""},
		{Profile{ModelProvider: "proxy.internal", ModelAuthHeader: "x-api-key"}, "anthropic"},
		{Profile{ModelProvider: "proxy.internal", ModelAuthHeader: "x-goog-api-key"}, "google"},
		{Profile{ModelProvider: "proxy.internal", ModelAuthHeader: " X-Api-Key "}, "anthropic"},
		{Profile{ModelProvider: "anthropic", ModelAuthHeader: "Authorization"}, ""},
		{Profile{ModelProvider: "anthropic", ModelAuthHeader: "X-Tenant-Key"}, ""},
	}
	for _, tt := range tests {
		require.Equal(t, tt.want, tt.profile.ModelAuthFamily(), "%+v", tt.profile)
	}
}

// kube.ActorTaskEnv merges OpenCode provider blocks across every profile, so a
// provider key routed through two different gateways must fail at load.
func TestLoadProviderKeyAgreement(t *testing.T) {
	doc := func(b string) []byte {
		return []byte(`{"provider_profiles":{
			"a":{"model":"litellm/m1","model_provider":"gw1.internal"},
			"b":` + b + `
		}}`)
	}
	_, err := Load(requiredEnv, doc(`{"model":"litellm/m2","model_provider":"gw2.internal"}`))
	require.ErrorContains(t, err, `disagrees with profile "a" on gateway for OpenCode provider "litellm"`)

	for _, ok := range []string{
		`{"model":"litellm/m2","model_provider":"gw1.internal"}`,                                   // same gateway
		`{"model":"anthropic/claude","model_provider":"anthropic"}`,                                // built-in provider
		`{"model":"litellm/m2","model_provider":"proxy.internal","model_auth_header":"x-api-key"}`, // not projectable
		`{"model":"litellm","model_provider":"gw2.internal"}`,                                      // invalid model ref
		`{"model":"litellm/m2","model_provider":"gw2.internal","harness":"codex"}`,                 // not OpenCode
	} {
		_, err := Load(requiredEnv, doc(ok))
		require.NoError(t, err, ok)
	}
}

func TestOpenCodeGateways(t *testing.T) {
	c, err := Load(requiredEnv, []byte(`{"provider_profiles":{
		"a":{"model":"litellm/m2#fast","model_provider":"GW.internal"},
		"b":{"model":"litellm/m1","model_provider":"gw.internal"},
		"c":{"model":"litellm/m1","model_provider":"gw.internal"},
		"anthropic":{"model":"anthropic/claude","model_provider":"anthropic"},
		"codex":{"model":"other/m","model_provider":"gw2.internal","harness":"codex"},
		"proxied":{"model":"litellm/m3","model_provider":"proxy.internal","model_auth_header":"x-api-key"},
		"bare":{"model":"noslash","model_provider":"gw3.internal"}
	}}`))
	require.NoError(t, err)
	gateways, warnings, err := c.OpenCodeGateways()
	require.NoError(t, err)
	require.Equal(t, map[string]OpenCodeGateway{
		"litellm": {Profile: "a", BaseURL: "https://gw.internal/v1", Models: []string{"m1", "m2"}},
	}, gateways)
	require.Len(t, warnings, 2)
	require.Contains(t, warnings[0], `profile "bare": model reference "noslash"`)
	require.Contains(t, warnings[1], `profile "proxied": custom anthropic host "proxy.internal" cannot be projected`)
}

func TestSplitModelRef(t *testing.T) {
	for model, want := range map[string][2]string{
		"litellm/z-ai/glm-5.3-flash": {"litellm", "z-ai/glm-5.3-flash"},
		"litellm/m#fast":             {"litellm", "m"},
	} {
		provider, id, ok := SplitModelRef(model)
		require.True(t, ok, model)
		require.Equal(t, want, [2]string{provider, id}, model)
	}
	for _, model := range []string{"noslash", "/model", "p/", "p#v/m", "p/#v"} {
		_, _, ok := SplitModelRef(model)
		require.False(t, ok, model)
	}
}

func TestAuthHeader(t *testing.T) {
	for _, tt := range []struct {
		header, prefix         string
		wantHeader, wantPrefix string
	}{
		{"", "", "Authorization", "Bearer "},
		{"", "Token ", "Authorization", "Token "},
		{"X-Api-Key", "", "X-Api-Key", ""},
		{"X-Api-Key", "Key ", "X-Api-Key", "Key "},
	} {
		h, p := AuthHeader(tt.header, tt.prefix)
		require.Equal(t, [2]string{tt.wantHeader, tt.wantPrefix}, [2]string{h, p}, "%+v", tt)
		h, p = HostAuth{Header: tt.header, Prefix: tt.prefix}.AuthHeader()
		require.Equal(t, [2]string{tt.wantHeader, tt.wantPrefix}, [2]string{h, p}, "%+v", tt)
		h, p = HostCredential{Header: tt.header, Prefix: tt.prefix}.AuthHeader()
		require.Equal(t, [2]string{tt.wantHeader, tt.wantPrefix}, [2]string{h, p}, "%+v", tt)
	}
}

func TestLoadExtraGatewayRules(t *testing.T) {
	c, err := Load(requiredEnv, profileDoc(`{
		"model": "m",
		"allowed_hosts": ["cache.internal.example"],
		"extra_gateway_rules": [
			{"https": {"hostnames": ["db.internal.example"], "ports": {"numbers": [5432]}}},
			{"tlsPassthrough": {"hostnames": ["cache.internal.example"], "ports": {"all": {}}}}
		]
	}`))
	require.NoError(t, err)
	rules := c.Profiles["p"].ExtraRules
	require.Len(t, rules, 2)
	require.Equal(t, []string{"db.internal.example"}, rules[0].GetHttps().GetHostnames())
	require.NotNil(t, rules[1].GetTlsPassthrough().GetPorts().GetAll())

	// The journal fingerprint hashes the raw fragments.
	raw, err := json.Marshal(c.Profiles["p"])
	require.NoError(t, err)
	require.Contains(t, string(raw), "db.internal.example")
}

func TestGitAuth(t *testing.T) {
	load := func(gitAuth string) (Config, error) {
		return Load(requiredEnv, profileDoc(`{"model":"a/b","git_hosts":["GitHub.com"],"git_auth":`+gitAuth+`}`))
	}
	cfg, err := load(`{"GITHUB.COM":{"secret_name":"pat","header":"X-Token"}}`)
	require.NoError(t, err)
	require.Equal(t, map[string]HostAuth{"github.com": {SecretName: "pat", Header: "X-Token"}}, cfg.Profiles["p"].GitAuth, "keys are normalized")
	header, prefix := cfg.Profiles["p"].GitAuthHeader("github.com")
	require.Equal(t, "X-Token", header)
	require.Empty(t, prefix)
	header, prefix = Profile{}.GitAuthHeader("github.com")
	require.Equal(t, "Authorization", header)
	require.Equal(t, "Basic ", prefix)

	_, err = load(`{"gitlab.com":{}}`)
	require.ErrorContains(t, err, `git_auth host "gitlab.com" is not in git_hosts`)
}

func httpRule(hostnames ...string) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{Http: &ateapipb.HttpRule{Hostnames: hostnames}}
}

func credEffects() *ateapipb.HttpRuleEffects {
	return &ateapipb.HttpRuleEffects{ReplaceHeaders: []*ateapipb.CredentialHeader{{
		Header:        "Authorization",
		Prefix:        "Bearer ",
		CredentialUri: "ate-secret://k8s.io/default/s/token",
	}}}
}

func httpsRule(effects *ateapipb.HttpRuleEffects, hostnames ...string) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{Https: &ateapipb.HttpsRule{Hostnames: hostnames, Effects: effects}}
}

func passthroughRule(ports *ateapipb.Ports, hostnames ...string) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{TlsPassthrough: &ateapipb.TlsPassthroughRule{Hostnames: hostnames, Ports: ports}}
}

func TestValidateEgressRule(t *testing.T) {
	for _, rule := range []*ateapipb.EgressRule{
		httpsRule(credEffects(), "api.github.com", "api.anthropic.com"),
		httpRule("hooks.internal.example"),
		passthroughRule(&ateapipb.Ports{Numbers: []int32{5432}}, "db.example.com"),
		httpsRule(nil, "*.example.com"),
		passthroughRule(&ateapipb.Ports{All: &ateapipb.AllPorts{}}, "host.example.com"),
	} {
		require.NoError(t, ValidateEgressRule("spec.egress[0]", rule))
	}

	rejections := []struct {
		name    string
		rule    *ateapipb.EgressRule
		wantErr string
	}{
		{
			name:    "bare * hostname",
			rule:    httpRule("*"),
			wantErr: `spec.egress[0].http.hostnames[0]: "*" is not allowed: it matches every host, including hosts inside the cluster`,
		},
		{
			name:    "IPv4 hostname",
			rule:    httpsRule(nil, "1.2.3.4"),
			wantErr: `spec.egress[0].https.hostnames[0]: "1.2.3.4" is not allowed: IP addresses cannot be used, name the host instead`,
		},
		{
			name:    "numeric last label counts as IP",
			rule:    httpRule("example.1"),
			wantErr: "IP addresses cannot be used",
		},
		{
			name:    "localhost",
			rule:    httpRule("localhost"),
			wantErr: `"localhost" is not allowed: it would be the egress gateway's localhost`,
		},
		{
			name:    "subdomain of localhost",
			rule:    httpsRule(nil, "api.localhost"),
			wantErr: `"api.localhost" is not allowed: it would be the egress gateway's localhost`,
		},
		{
			name:    "replace headers on http rule",
			rule:    &ateapipb.EgressRule{Http: &ateapipb.HttpRule{Hostnames: []string{"hooks.internal.example"}, Effects: credEffects()}},
			wantErr: "spec.egress[0].http.effects.replaceHeaders: not allowed on an http rule: the credential would be sent in cleartext",
		},
		{
			name:    "replace headers with wildcard hostname",
			rule:    httpsRule(credEffects(), "*.example.com"),
			wantErr: `spec.egress[0].https.effects.replaceHeaders: not allowed with wildcard hostname "*.example.com": name each host that gets the credential`,
		},
		{
			name:    "tlsPassthrough without ports",
			rule:    passthroughRule(nil, "db.example.com"),
			wantErr: "spec.egress[0].tlsPassthrough.ports: required, set numbers or all",
		},
		{
			name:    "tlsPassthrough with empty ports",
			rule:    passthroughRule(&ateapipb.Ports{}, "db.example.com"),
			wantErr: "spec.egress[0].tlsPassthrough.ports: required, set numbers or all",
		},
		{
			name:    "no rule kind set",
			rule:    &ateapipb.EgressRule{},
			wantErr: "spec.egress[0]: exactly one of http, https, or tlsPassthrough is required",
		},
		{
			name: "two rule kinds set",
			rule: &ateapipb.EgressRule{
				Http:  &ateapipb.HttpRule{Hostnames: []string{"a.example.com"}},
				Https: &ateapipb.HttpsRule{Hostnames: []string{"a.example.com"}},
			},
			wantErr: "spec.egress[0]: exactly one of http, https, or tlsPassthrough is required",
		},
		{
			name:    "wildcard not the whole leftmost label (mid)",
			rule:    httpRule("foo.*.com"),
			wantErr: `spec.egress[0].http.hostnames[0]: "foo.*.com" is not allowed: a wildcard may only be the whole leftmost label`,
		},
		{
			name:    "wildcard not the whole leftmost label (partial label)",
			rule:    httpRule("*foo.example.com"),
			wantErr: `spec.egress[0].http.hostnames[0]: "*foo.example.com" is not allowed: a wildcard may only be the whole leftmost label`,
		},
	}
	for _, tc := range rejections {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateEgressRule("spec.egress[0]", tc.rule)
			require.Error(t, err)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
