package config

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"
)

var goodImage = "ghcr.io/x/y@sha256:" + strings.Repeat("a", 64)
var goodKey = strings.Repeat("k", 32)

var requiredEnv = []string{
	"MULTICA_SERVER_URL=https://m.example",
	"MULTICA_TOKEN=t",
	"MULTICA_WORKSPACE_ID=w",
	"ATENET_ROUTER_ENDPOINT=https://router.example.com",
	"CREDENTIAL_NAMESPACE=creds",
	"AX_SERVER_ENDPOINT=ax:8080",
	"AX_ATESPACE=multica-ax",
	"AX_TASK_IMAGE=" + goodImage,
	"MULTICA_AGENT_SERVER_KEY=" + goodKey,
}

// endpointsJSON's static lists give every harness a default model.
const endpointsJSON = `"model_endpoints":{
	"anthropic":{"type":"anthropic","models":[{"id":"claude-x"}]},
	"openai":{"type":"openai-responses","models":[{"id":"gpt-5"}]},
	"openai-chat":{"type":"openai-chat","models":[{"id":"gpt-5"}]},
	"gw":{"type":"openai-chat","base_url":"https://gw.example.com/v1","models":[{"id":"z-ai/glm-5"}]},
	"gemini":{"type":"google","models":[{"id":"gemini-3"}]}
}`

const profilesJSON = endpointsJSON + `,"provider_profiles":{"p":{"model_endpoints":["anthropic"]}}`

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
	return []byte(`{` + endpointsJSON + `,"provider_profiles":{"p":` + body + `}}`)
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
	require.Equal(t, "/var/lib/multica-ax/journal/journal.db", c.Journal.Path)
	require.Equal(t, "https://m.example", c.Multica.ServerURL)
	require.Equal(t, "ate-system", c.Credentials.ProviderNamespace)
	require.Equal(t, "k8s-credential-provider", c.Credentials.ProviderDeployment)
	p := c.Profiles["p"]
	require.Equal(t, []string{"github.com", "api.github.com"}, p.GitHosts)
	require.Equal(t, NetworkProfileDeveloper, p.NetworkProfile)
	require.Equal(t, "p", p.DisplayName)
	require.Equal(t, []string{"anthropic"}, p.ModelEndpoints)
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
		{"missing agent server key", withoutEnv("MULTICA_AGENT_SERVER_KEY="), minimalDoc(""), "MULTICA_AGENT_SERVER_KEY is required"},
		{"short agent server key", append(withoutEnv("MULTICA_AGENT_SERVER_KEY="), "MULTICA_AGENT_SERVER_KEY= "+strings.Repeat("k", 31)+"\n"), minimalDoc(""), "at least 32 bytes"},
		{"agent server key equals the token", append(withoutEnv("MULTICA_TOKEN="), "MULTICA_TOKEN= "+goodKey), minimalDoc(""), "must differ from MULTICA_TOKEN"},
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

// The scheme picks the transport: https is TLS, anything else plaintext gRPC
// as ax-server serves it.
func TestParseAXEndpoint(t *testing.T) {
	for ep, wantTLS := range map[string]bool{
		"ax.example:8080": false, "grpc://ax.example:8080": false, "http://ax.example:8080": false,
		"https://ax.example:8080": true, "HTTPS://ax.example:8080": true,
	} {
		target, tls, err := ParseAXEndpoint(ep)
		require.NoError(t, err, ep)
		require.Equal(t, "ax.example:8080", target, ep)
		require.Equal(t, wantTLS, tls, ep)
	}
	for ep, want := range map[string]string{
		"ax.example":               "host:port",
		"ftp://ax.example:8080":    "scheme",
		"ax.example:8080/":         "without a URL path",
		"https://ax.example:8080/": "without a URL path",
	} {
		_, _, err := ParseAXEndpoint(ep)
		require.ErrorContains(t, err, want, ep)
	}
}

// Load trims the endpoint and keeps the parsed dial target.
func TestLoadAXTarget(t *testing.T) {
	c, err := Load(withEnv("AX_SERVER_ENDPOINT= https://ax.example:8443 "), minimalDoc(""))
	require.NoError(t, err)
	require.Equal(t, "https://ax.example:8443", c.AX.ServerEndpoint)
	require.Equal(t, "ax.example:8443", c.AX.Target)
	require.True(t, c.AX.TLS)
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

	// The tunnel dials the URL's port, else the router's CONNECT port.
	for endpoint, want := range map[string]string{
		"https://router.example:8443/": "router.example:8443",
		"https://router.example":       "router.example:8444",
	} {
		c, err := Load(withEnv("ATENET_ROUTER_ENDPOINT="+endpoint), minimalDoc(""))
		require.NoError(t, err)
		require.Equal(t, want, c.Atenet.RouterConnect, endpoint)
	}
}

func TestLoadJournalPostgres(t *testing.T) {
	c, err := Load(withEnv("JOURNAL_BACKEND=postgres", "JOURNAL_POSTGRES_URL=postgres://u:p@db/x"), minimalDoc(""))
	require.NoError(t, err)
	require.Equal(t, "postgres", c.Journal.Backend)
	require.Equal(t, "postgres://u:p@db/x", c.Journal.PostgresURL)
}

func TestLoadHostNormalization(t *testing.T) {
	c, err := Load(requiredEnv, profileDoc(`{"model_endpoints":["anthropic"],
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
		c, err := Load(requiredEnv, profileDoc(`{"model_endpoints":["anthropic"],"network_profile":"`+tc.value+`"}`))
		require.NoError(t, err, tc.value)
		require.Equal(t, tc.want, c.Profiles["p"].NetworkProfile)
	}
}

func TestLoadWebTools(t *testing.T) {
	for value, want := range map[string]string{"": WebToolsBuiltin, "builtin": WebToolsBuiltin, " Off ": WebToolsOff} {
		c, err := Load(requiredEnv, profileDoc(`{"model_endpoints":["anthropic"],"web_tools":"`+value+`"}`))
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
		{"unknown network profile", `{"model_endpoints":["anthropic"],"network_profile":"open"}`, `network_profile "open"`},
		{"unknown web tools", `{"model_endpoints":["anthropic"],"web_tools":"mcp"}`, `web_tools "mcp" must be builtin or off`},
		{"blank allowed host", `{"model_endpoints":["anthropic"],"allowed_hosts":["   "]}`, `allowed_hosts entry 0 is empty`},
		{"allowed and blocked overlap", `{"model_endpoints":["anthropic"],"allowed_hosts":["pypi.org"],"blocked_hosts":["pypi.org"]}`, `both allowed_hosts and blocked_hosts`},
		{"agent_config array", `{"model_endpoints":["anthropic"],"agent_config":{"opencode":[]}}`, "must be a JSON object"},
		{"agent_config string", `{"model_endpoints":["anthropic"],"agent_config":{"opencode":"no"}}`, "must be a JSON object"},
		{"agent_config number", `{"model_endpoints":["anthropic"],"agent_config":{"opencode":42}}`, "must be a JSON object"},
		{"agent_config mcp key", `{"model_endpoints":["anthropic"],"agent_config":{"opencode":{"mcp":{}}}}`, `agent_config[opencode] sets reserved key "mcp"`},
		{"agent_config skills key", `{"model_endpoints":["anthropic"],"agent_config":{"opencode":{"skills":[]}}}`, `reserved key "skills"`},
		{"agent_config too large", `{"model_endpoints":["anthropic"],"agent_config":{"opencode":{"note":"` + strings.Repeat("x", 66<<10) + `"}}}`, "exceeds 65536 bytes"},
		{"mcp server http", `{"model_endpoints":["anthropic"],"mcp_servers":{"x":{"url":"http://m.example.com"}}}`, "must be https"},
		{"mcp server bad url", `{"model_endpoints":["anthropic"],"mcp_servers":{"x":{"url":"not a url"}}}`, "unusable url"},
		{"mcp server blank name", `{"model_endpoints":["anthropic"],"mcp_servers":{" ":{"url":"https://m.example.com"}}}`, "empty server name"},
		{"mcp_auth blank host", `{"model_endpoints":["anthropic"],"mcp_auth":{" ":{}}}`, "empty host"},
		{"git host and mcp_auth", `{"model_endpoints":["anthropic"],"git_hosts":["github.com"],"mcp_auth":{"github.com":{}}}`, `host "github.com" is declared twice (git_hosts and mcp_auth)`},
		{"endpoint host and mcp server", `{"model_endpoints":["gw"],"mcp_servers":{"tools":{"url":"https://gw.example.com/mcp"}}}`, `declared twice (model endpoint "gw" and`},
		{"endpoint host and mcp_auth", `{"model_endpoints":["gw"],"mcp_auth":{"gw.example.com":{}}}`, `declared twice (model endpoint "gw" and mcp_auth)`},
		{"endpoint host and git host", `{"model_endpoints":["gw"],"git_hosts":["gw.example.com"]}`, `declared twice (git_hosts and model endpoint "gw")`},
		{"endpoints sharing a host", `{"model_endpoints":["openai","openai-chat"]}`, `model endpoints "openai" and "openai-chat" share host "api.openai.com" but not its credential`},
		{"no endpoints", `{}`, "has no model_endpoints"},
		{"unknown endpoint", `{"model_endpoints":["nope"]}`, `model_endpoints[0] "nope" is not a declared model endpoint`},
		{"duplicate endpoint", `{"model_endpoints":["gw","gw"]}`, `lists model endpoint "gw" twice`},
		{"display_name too long", `{"model_endpoints":["gw"],"display_name":"` + strings.Repeat("é", 101) + `"}`, "display_name exceeds 100 characters"},
		{"default_model not endpoint/model", `{"model_endpoints":["anthropic"],"default_model":"claude"}`, `default_model "claude" is not endpoint/model`},
		{"default_model unreferenced endpoint", `{"model_endpoints":["anthropic"],"default_model":"openai/gpt-5"}`, `default_model "openai/gpt-5": endpoint "openai" is not one of the profile's model_endpoints`},
		{"default_models incompatible", `{"model_endpoints":["anthropic","openai"],"default_models":{"claude-code":"openai/gpt-5"}}`, `default_models[claude-code]: model "openai/gpt-5": endpoint "openai" is not compatible with harness claude-code`},
		{"default_models unreferenced", `{"model_endpoints":["anthropic"],"default_models":{"opencode":"gw/m"}}`, `endpoint "gw" is not one of profile "p"'s model_endpoints`},
		{"default_models harness not run", `{"model_endpoints":["anthropic"],"default_models":{"codex":"anthropic/m"}}`, `default_models key "codex" is not one of the profile's harnesses (claude-code, opencode)`},
		{"agent_config harness not run", `{"model_endpoints":["anthropic"],"harnesses":["claude-code"],"agent_config":{"opencode":{}}}`, `agent_config key "opencode" is not one of the profile's harnesses (claude-code)`},
		{"multica host and mcp_auth", `{"model_endpoints":["anthropic"],"mcp_auth":{"m.example":{}}}`, `declared twice (the Multica server host and mcp_auth)`},
		{"extra rule bare *", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["*"]}}]}`, `extra_gateway_rules[0].https.hostnames[0]: "*" is not allowed`},
		{"extra rule IP", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["1.2.3.4"]}}]}`, "IP addresses cannot be used"},
		{"extra rule localhost", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["api.localhost"]}}]}`, `"api.localhost" is not allowed`},
		{"extra rule http credential", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"http":{"hostnames":["hooks.internal.example"],` + replaceHeaders + `}}]}`, "not allowed on an http rule"},
		{"extra rule wildcard credential", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["*.internal.example"],` + replaceHeaders + `}}]}`, "not allowed with wildcard hostname"},
		{"extra rule passthrough without ports", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"tlsPassthrough":{"hostnames":["db.internal.example"]}}]}`, "required, set numbers or all"},
		{"extra rule two kinds", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["a.internal.example"]},"http":{"hostnames":["a.internal.example"]}}]}`, "extra_gateway_rules[0]: exactly one of http, https, or tlsPassthrough is required"},
		{"extra rule unknown field", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["a.internal.example"],"bogus":1}}]}`, "extra_gateway_rules[0] is not a valid ateapi.v1.EgressRule"},
		{"extra rules sharing a host", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["a.internal.example","b.internal.example"]}},{"https":{"hostnames":["B.internal.example"],"ports":{"numbers":[8443]}}}]}`, `extra_gateway_rules[0] and [1] both name host "b.internal.example"`},
		{"extra rule not an object", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[["https"]]}`, "extra_gateway_rules[0] is not a valid ateapi.v1.EgressRule"},
		{"extra rule on mcp_auth host", `{"model_endpoints":["anthropic"],"mcp_auth":{"mcp.example.com":{}},"extra_gateway_rules":[{"https":{"hostnames":["mcp.example.com"]}}]}`, `"mcp.example.com", which carries a credential-bearing egress rule`},
		{"extra rule on git host", `{"model_endpoints":["anthropic"],"git_hosts":["github.com"],"extra_gateway_rules":[{"https":{"hostnames":["github.com"]}}]}`, `"github.com", which carries a credential-bearing egress rule`},
		{"extra rule on endpoint host", `{"model_endpoints":["gw"],"extra_gateway_rules":[{"https":{"hostnames":["gw.example.com"]}}]}`, `"gw.example.com", which carries a credential-bearing egress rule`},
		{"extra rule on multica host", `{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["m.example"]}}]}`, `"m.example", which carries a credential-bearing egress rule`},
		{"unknown harness", `{"model_endpoints":["anthropic"],"harnesses":["aider"]}`, `harness "aider" must be one of claude-code, codex, opencode`},
		{"claude-code on openai", `{"model_endpoints":["openai"],"harnesses":["claude-code"]}`, "harness claude-code has no compatible model endpoint"},
		{"codex on anthropic", `{"model_endpoints":["anthropic"],"harnesses":["codex"]}`, "harness codex has no compatible model endpoint"},
		{"codex on openai-chat", `{"model_endpoints":["gw"],"harnesses":["codex"]}`, "harness codex has no compatible model endpoint"},
		{"codex agent_config", `{"model_endpoints":["openai"],"agent_config":{"codex":{"a":1}}}`, "harness codex does not support agent_config"},
		{"claude-code agents", `{"model_endpoints":["anthropic"],"harnesses":["claude-code"],"agents":["build"]}`, "agents is only supported by the opencode harness"},
		{"codex agents", `{"model_endpoints":["openai"],"harnesses":["codex"],"agents":["build"]}`, "agents is only supported by the opencode harness"},
		{"unpinned task_image", `{"model_endpoints":["anthropic"],"task_image":"ghcr.io/x/claude:latest"}`, `task_image "ghcr.io/x/claude:latest" must be pinned by a sha256 digest`},
		{"blank git host", `{"model_endpoints":["anthropic"],"git_hosts":[""]}`, "git_hosts entry 0 is empty"},
		{"git host IP", `{"model_endpoints":["anthropic"],"git_hosts":["10.0.0.5"]}`, `git_hosts entry "10.0.0.5" is not allowed: IP addresses cannot be used`},
		{"git host wildcard", `{"model_endpoints":["anthropic"],"git_hosts":["*.github.com"]}`, `git_hosts entry "*.github.com" is not allowed: a credential cannot be injected on a wildcard host`},
		{"blank mcp host", `{"model_endpoints":["anthropic"],"mcp_hosts":[" "]}`, "mcp_hosts entry 0 is empty"},
		{"mcp host localhost", `{"model_endpoints":["anthropic"],"mcp_hosts":["mcp.localhost"]}`, `mcp_hosts entry "mcp.localhost" is not allowed`},
		{"allowed host bare *", `{"model_endpoints":["anthropic"],"allowed_hosts":["*"]}`, `allowed_hosts entry "*" is not allowed: it matches every host`},
		{"allowed host inner wildcard", `{"model_endpoints":["anthropic"],"allowed_hosts":["cdn.*.example"]}`, `allowed_hosts entry "cdn.*.example" is not allowed: a wildcard may only be the whole leftmost label`},
		{"mcp_auth wildcard", `{"model_endpoints":["anthropic"],"mcp_auth":{"*.mcp.example":{}}}`, `mcp_auth host "*.mcp.example" is not allowed`},
		{"mcp server IP", `{"model_endpoints":["anthropic"],"mcp_servers":{"x":{"url":"https://10.1.2.3/mcp"}}}`, `mcp_servers entry "x" host "10.1.2.3" is not allowed`},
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
			` + endpointsJSON + `, "provider_profiles": {"p": {"model_endpoints":["anthropic"]}},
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
		` + endpointsJSON + `, "provider_profiles": {"p": {"model_endpoints":["anthropic"]}, "q": {"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["C.internal.example"]}}]}},
		"agent_bindings": {"agent-1": {"credentials":[{"host":"c.internal.example"}]}}
	}`
	_, err := Load(requiredEnv, []byte(doc))
	require.ErrorContains(t, err, `agent "agent-1" credential host "c.internal.example" is selected by profile "q" extra_gateway_rules[0]`)
}

// An agent's credential replaces a profile's rule for its host on that
// agent's tasks only, so it never collides with a profile's hosts at load.
func TestLoadAcceptsBindingCredentialOnProfileHost(t *testing.T) {
	for _, profile := range []string{
		`{"model_endpoints":["anthropic"],"mcp_auth":{"c.internal.example":{}}}`,
		`{"model_endpoints":["anthropic"],"git_hosts":["c.internal.example"]}`,
		`{"model_endpoints":["anthropic"],"mcp_hosts":["c.internal.example"]}`,
	} {
		doc := `{
			` + endpointsJSON + `, "provider_profiles": {"p": {"model_endpoints":["anthropic"]}, "q": ` + profile + `},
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
		` + endpointsJSON + `, "provider_profiles": {"p": {"model_endpoints":["anthropic"]}},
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
		`{"model_endpoints":["anthropic"],"agent_config":null}`,
		`{"model_endpoints":["anthropic"],"agent_config":{"opencode":null}}`,
		`{"model_endpoints":["gw"],"mcp_share_model_host":true,"mcp_servers":{"tools":{"url":"https://gw.example.com/mcp"}},"mcp_auth":{"gw.example.com":{}}}`,
		`{"model_endpoints":["anthropic","openai","gw","gemini"],"default_model":"gw/z-ai/glm-5"}`,
		`{"model_endpoints":["anthropic"],"allowed_hosts":["*.githubusercontent.com"],"mcp_hosts":["*.mcp.example"]}`,
	} {
		c, err := Load(requiredEnv, profileDoc(body))
		require.NoError(t, err, body)
		require.Nil(t, c.Profiles["p"].AgentConfig)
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
	c, err := Load(requiredEnv, profileDoc(`{"model_endpoints":["anthropic"],"agent_config":{" OpenCode ":{
		"websearch": false,
		"permissions": [{"action":"webfetch","resource":"*","effect":"deny"}]
	}, "claude-code": {"mcp":{},"skills":[]}}}`))
	require.NoError(t, err)
	ac := c.Profiles["p"].AgentConfig
	require.JSONEq(t, `{"websearch":false,"permissions":[{"action":"webfetch","resource":"*","effect":"deny"}]}`, string(ac["opencode"]))
	// Reserved keys apply only to OpenCode's opencode.json.
	require.JSONEq(t, `{"mcp":{},"skills":[]}`, string(ac["claude-code"]))
}

// One gateway host may serve several servers and also be covered by mcp_auth:
// that is a single rule, not a collision.
func TestLoadProfileMCPServersSharingAuthHost(t *testing.T) {
	c, err := Load(requiredEnv, profileDoc(`{
		"model_endpoints": ["anthropic"],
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

func TestModelRef(t *testing.T) {
	for raw, want := range map[string]ModelRef{
		"litellm/z-ai/glm-5.3-flash": {"litellm", "z-ai/glm-5.3-flash"},
		"ep/m#fast":                  {"ep", "m#fast"},
	} {
		got, ok := ParseModelRef(raw)
		require.True(t, ok, raw)
		require.Equal(t, want, got, raw)
		require.Equal(t, raw, got.String())
	}
	for _, raw := range []string{"noslash", "/model", "p/"} {
		_, ok := ParseModelRef(raw)
		require.False(t, ok, raw)
	}
	require.Equal(t, "m", StripVariant("m#fast"))
}

func TestLoadExtraGatewayRules(t *testing.T) {
	c, err := Load(requiredEnv, profileDoc(`{
		"model_endpoints": ["anthropic"],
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

	// An extra rule may inject only Secrets of the credential namespace.
	cred := func(uri string) []byte {
		return profileDoc(`{"model_endpoints":["anthropic"],"extra_gateway_rules":[{"https":{"hostnames":["hooks.internal.example"],
			"effects":{"replaceHeaders":[{"header":"X-Key","credentialUri":"` + uri + `"}]}}}]}`)
	}
	_, err = Load(requiredEnv, cred("ate-secret://k8s.io/default/creds/hooks/api-key"))
	require.NoError(t, err)
	_, err = Load(requiredEnv, cred("ate-secret://k8s.io/default/kube-system/admin/token"))
	require.ErrorContains(t, err, `names namespace "kube-system"; extra rules may only inject Secrets of the credential namespace "creds"`)
	for _, uri := range []string{"ate-secret://k8s.io/default/creds/hooks", "ate-secret://k8s.io/default/creds/hooks/k/x", "ate-secret://k8s.io/default/creds//k", "https://creds/hooks/k"} {
		_, err = Load(requiredEnv, cred(uri))
		require.ErrorContains(t, err, "is not ate-secret://k8s.io/default/<namespace>/<secret>/<key>", uri)
	}

	// The journal fingerprint hashes the raw fragments.
	raw, err := json.Marshal(c.Profiles["p"])
	require.NoError(t, err)
	require.Contains(t, string(raw), "db.internal.example")
}

func TestGitAuth(t *testing.T) {
	load := func(gitAuth string) (Config, error) {
		return Load(requiredEnv, profileDoc(`{"model_endpoints":["anthropic"],"git_hosts":["GitHub.com"],"git_auth":`+gitAuth+`}`))
	}
	cfg, err := load(`{"GITHUB.COM":{"secret_name":"pat","header":"X-Token"}}`)
	require.NoError(t, err)
	require.Equal(t, map[string]HostAuth{"github.com": {SecretName: "pat", Header: "X-Token"}}, cfg.Profiles["p"].GitAuth, "keys are normalized")

	_, err = load(`{"gitlab.com":{}}`)
	require.ErrorContains(t, err, `git_auth host "gitlab.com" is not in git_hosts`)
}

func TestModelEndpointDefaults(t *testing.T) {
	for _, tc := range []struct {
		e                    ModelEndpoint
		base, host           string
		header, prefix       string
		claude, codex, other bool
	}{
		{ModelEndpoint{Type: agentapi.EndpointAnthropic}, "https://api.anthropic.com", "api.anthropic.com", "x-api-key", "", true, false, true},
		{ModelEndpoint{Type: agentapi.EndpointOpenAIResponses}, "https://api.openai.com/v1", "api.openai.com", "Authorization", "Bearer ", false, true, true},
		{ModelEndpoint{Type: agentapi.EndpointOpenAIChat}, "https://api.openai.com/v1", "api.openai.com", "Authorization", "Bearer ", false, false, true},
		{ModelEndpoint{Type: agentapi.EndpointGoogle}, "https://generativelanguage.googleapis.com/v1beta", "generativelanguage.googleapis.com", "x-goog-api-key", "", false, false, true},
		{ModelEndpoint{Type: agentapi.EndpointOpenAIResponses, BaseURL: "https://GW.example.com/v1/"}, "https://GW.example.com/v1", "gw.example.com", "Authorization", "Bearer ", false, true, true},
		// Codex only sends a bearer token.
		{ModelEndpoint{Type: agentapi.EndpointOpenAIResponses, Auth: EndpointAuth{Header: "x-api-key"}}, "https://api.openai.com/v1", "api.openai.com", "x-api-key", "", false, false, true},
		{ModelEndpoint{Type: agentapi.EndpointOpenAIResponses, Auth: EndpointAuth{Prefix: new("Token ")}}, "https://api.openai.com/v1", "api.openai.com", "Authorization", "Token ", false, false, true},
		// Claude Code sends x-api-key, or a bearer token to a gateway.
		{ModelEndpoint{Type: agentapi.EndpointAnthropic, Auth: EndpointAuth{Header: "authorization"}}, "https://api.anthropic.com", "api.anthropic.com", "authorization", "Bearer ", true, false, true},
		{ModelEndpoint{Type: agentapi.EndpointAnthropic, Auth: EndpointAuth{Header: "X-Gateway-Key"}}, "https://api.anthropic.com", "api.anthropic.com", "X-Gateway-Key", "", false, false, true},
	} {
		require.Equal(t, tc.base, tc.e.EffectiveBaseURL(), "%+v", tc.e)
		require.Equal(t, tc.host, tc.e.Host(), "%+v", tc.e)
		header, prefix := tc.e.AuthHeader()
		require.Equal(t, [2]string{tc.header, tc.prefix}, [2]string{header, prefix}, "%+v", tc.e)
		require.Equal(t, tc.claude, tc.e.CompatibleWith(agentapi.HarnessClaudeCode), "%+v", tc.e)
		require.Equal(t, tc.codex, tc.e.CompatibleWith(agentapi.HarnessCodex), "%+v", tc.e)
		require.Equal(t, tc.other, tc.e.CompatibleWith(agentapi.HarnessOpenCode), "%+v", tc.e)
	}
}

func endpointDoc(endpoint, profile string) []byte {
	return []byte(`{"model_endpoints":{"e":` + endpoint + `},"provider_profiles":{"p":` + cmp.Or(profile, `{"model_endpoints":["e"]}`) + `}}`)
}

func TestLoadRejectsEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name, endpoint, want string
	}{
		{"unknown type", `{"type":"cohere"}`, `type "cohere" must be one of`},
		{"missing type", `{}`, `type "" must be one of`},
		{"http", `{"type":"anthropic","base_url":"http://gw.example.com"}`, "must be an absolute https URL"},
		{"relative", `{"type":"anthropic","base_url":"gw.example.com/v1"}`, "must be an absolute https URL"},
		{"userinfo", `{"type":"anthropic","base_url":"https://u:p@gw.example.com"}`, "must not carry userinfo"},
		{"query", `{"type":"anthropic","base_url":"https://gw.example.com/v1?key=x"}`, "a query"},
		{"empty query", `{"type":"anthropic","base_url":"https://gw.example.com/v1?"}`, "a query"},
		{"fragment", `{"type":"anthropic","base_url":"https://gw.example.com/v1#x"}`, "a fragment"},
		{"port", `{"type":"anthropic","base_url":"https://gw.example.com:8443"}`, "must use the default https port"},
		{"private IP", `{"type":"anthropic","base_url":"https://10.0.0.1"}`, "IP addresses cannot be used"},
		{"metadata IP", `{"type":"anthropic","base_url":"https://169.254.169.254"}`, "IP addresses cannot be used"},
		{"loopback IPv6", `{"type":"anthropic","base_url":"https://[::1]"}`, "IP addresses cannot be used"},
		{"localhost", `{"type":"anthropic","base_url":"https://localhost"}`, "localhost"},
		{"svc", `{"type":"anthropic","base_url":"https://litellm.ai.svc"}`, "under an ICANN top-level domain"},
		{"cluster.local", `{"type":"anthropic","base_url":"https://litellm.ai.svc.cluster.local"}`, "under an ICANN top-level domain"},
		{"internal", `{"type":"anthropic","base_url":"https://gw.corp.internal"}`, "under an ICANN top-level domain"},
		{"single label", `{"type":"anthropic","base_url":"https://litellm"}`, "under an ICANN top-level domain"},
		{"trailing dot", `{"type":"anthropic","base_url":"https://gw.example.com."}`, "under an ICANN top-level domain"},
		{"mdns", `{"type":"anthropic","base_url":"https://printer.local"}`, "under an ICANN top-level domain"},
		{"non-icann tld", `{"type":"anthropic","base_url":"https://gw.example"}`, "under an ICANN top-level domain"},
		{"bare public suffix", `{"type":"anthropic","base_url":"https://co.uk"}`, "under an ICANN top-level domain"},
		{"wildcard", `{"type":"anthropic","base_url":"https://*.example.com"}`, "not allowed"},
		{"anthropic with /v1", `{"type":"anthropic","base_url":"https://gw.example.com/anthropic/v1/"}`, "must not end in /v1: anthropic endpoints take the ANTHROPIC_BASE_URL form"},
		{"bad header", `{"type":"anthropic","auth":{"header":"X Key"}}`, `auth.header "X Key" is not a valid header name`},
		{"prefix newline", `{"type":"anthropic","auth":{"prefix":"a\nb"}}`, "auth.prefix must be printable ASCII"},
		{"prefix non-ascii", `{"type":"anthropic","auth":{"prefix":"Bearer\u00a0"}}`, "auth.prefix must be printable ASCII"},
		{"host header", `{"type":"anthropic","auth":{"header":"host"}}`, `auth.header "host" is reserved`},
		{"cookie header", `{"type":"anthropic","auth":{"header":"Cookie"}}`, `auth.header "Cookie" is reserved`},
		{"proxy auth header", `{"type":"anthropic","auth":{"header":"proxy-authorization"}}`, "is reserved"},
		{"te header", `{"type":"anthropic","auth":{"header":"TE"}}`, "is reserved"},
		{"hash model id", `{"type":"anthropic","models":[{"id":"a#high"}]}`, "contains '#'"},
		{"dash model id", `{"type":"anthropic","models":[{"id":"--help"}]}`, "must not start with '-'"},
		{"models and include", `{"type":"anthropic","models":[{"id":"a"}],"include":["claude-*"]}`, "sets both models and include"},
		{"empty model id", `{"type":"anthropic","models":[{"id":" "}]}`, "models[0] has no id"},
		{"duplicate model id", `{"type":"anthropic","models":[{"id":"a"},{"id":"a"}]}`, `lists model "a" twice`},
		{"control char", `{"type":"anthropic","models":[{"id":"a\u0007"}]}`, "contain control characters"},
		{"control char label", `{"type":"anthropic","models":[{"id":"a","label":"b\u0007c"}]}`, "label contains a control character"},
		{"bad glob", `{"type":"anthropic","include":["claude-["]}`, `include[0] "claude-[" is not a valid glob`},
		{"empty glob", `{"type":"anthropic","include":[""]}`, `include[0] "" is not a valid glob`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(requiredEnv, endpointDoc(tc.endpoint, ""))
			require.ErrorContains(t, err, `model_endpoints: endpoint "e"`)
			require.ErrorContains(t, err, tc.want)
		})
	}
	for _, name := range []string{"Upper", "a_b", "-a", strings.Repeat("a", 64)} {
		_, err := Load(requiredEnv, []byte(`{"model_endpoints":{"`+name+`":{"type":"anthropic"}},"provider_profiles":{"p":{"model_endpoints":["`+name+`"]}}}`))
		require.ErrorContains(t, err, "must be a DNS label", name)
	}
	// The Multica server host carries the task token.
	_, err := Load(withEnv("MULTICA_SERVER_URL=https://m.example.com"), endpointDoc(`{"type":"anthropic","base_url":"https://m.example.com","models":[{"id":"c"}]}`, ""))
	require.ErrorContains(t, err, `declared twice (model endpoint "e" and the Multica server host)`)
}

// Gateways such as LiteLLM serve several APIs on one host under one key.
func TestLoadEndpointsSharingAHost(t *testing.T) {
	doc := func(anthropicAuth string) []byte {
		return []byte(`{"model_endpoints":{
			"claude":{"type":"anthropic","base_url":"https://llm.example.com","auth":` + anthropicAuth + `,"models":[{"id":"c"}]},
			"gpt":{"type":"openai-responses","base_url":"https://llm.example.com/v1","auth":{"secret_name":"litellm"},"models":[{"id":"g"}]}},
			"provider_profiles":{"p":{"model_endpoints":["claude","gpt"]}}}`)
	}
	c, err := Load(requiredEnv, doc(`{"header":"authorization","secret_name":"litellm","secret_key":"api-key"}`))
	require.NoError(t, err)
	require.Equal(t, []string{agentapi.HarnessClaudeCode, agentapi.HarnessCodex, agentapi.HarnessOpenCode}, c.ProfileHarnesses("p"))
	for _, auth := range []string{
		`{"header":"Authorization","secret_name":"litellm","secret_key":"other"}`,
		`{"header":"Authorization","prefix":"Token ","secret_name":"litellm"}`,
		`{"secret_name":"litellm"}`,
		`{"header":"Authorization"}`,
	} {
		_, err := Load(requiredEnv, doc(auth))
		require.ErrorContains(t, err, `model endpoints "claude" and "gpt" share host "llm.example.com" but not its credential`, auth)
	}
}

func TestLoadEndpoints(t *testing.T) {
	c, err := Load(requiredEnv, endpointDoc(`{"type":" OpenAI-Chat ","base_url":" https://openrouter.ai/api/v1/ ",
		"auth":{"header":" X-Key ","secret_name":"or","secret_key":"k"},
		"models":[{"id":" z-ai/glm-5 ","label":"GLM"}]}`, ""))
	require.NoError(t, err)
	e := c.Endpoints["e"]
	require.Equal(t, agentapi.EndpointOpenAIChat, e.Type)
	require.Equal(t, "https://openrouter.ai/api/v1", e.EffectiveBaseURL())
	require.Equal(t, "openrouter.ai", e.Host())
	require.Equal(t, EndpointAuth{Header: "X-Key", SecretName: "or", SecretKey: "k"}, e.Auth)
	require.Equal(t, []EndpointModel{{ID: "z-ai/glm-5", Label: "GLM"}}, e.Models)

	// Unreferenced endpoints are fine; include globs filter discovery.
	_, err = Load(requiredEnv, []byte(`{"model_endpoints":{"e":{"type":"anthropic","include":["claude-*"]},"unused":{"type":"google"}},
		"provider_profiles":{"p":{"model_endpoints":["e"],"default_model":"e/claude-x"}}}`))
	require.NoError(t, err)

	// A discovered first endpoint needs a default for each harness using it.
	_, err = Load(requiredEnv, endpointDoc(`{"type":"anthropic"}`, ""))
	require.ErrorContains(t, err, `harness claude-code needs a default model: its first compatible endpoint "e" discovers its models`)
	_, err = Load(requiredEnv, []byte(`{"model_endpoints":{"e":{"type":"anthropic"},"o":{"type":"openai-responses","models":[{"id":"gpt-5"}]}},
		"provider_profiles":{"p":{"model_endpoints":["e","o"],"default_models":{"claude-code":"e/claude-x"}}}}`))
	require.ErrorContains(t, err, "harness opencode needs a default model", "default_models covers only its harness")
	c, err = Load(requiredEnv, []byte(`{"model_endpoints":{"e":{"type":"anthropic"},"o":{"type":"openai-responses","models":[{"id":"gpt-5"}]}},
		"provider_profiles":{"p":{"model_endpoints":["o","e"],"default_models":{"claude-code":"e/claude-x"}}}}`))
	require.NoError(t, err, "a static first endpoint gives its first model")
	require.Equal(t, "o/gpt-5", c.DefaultModelFor("p", agentapi.HarnessOpenCode))

	// A custom header makes an openai-responses endpoint unusable by Codex.
	_, err = Load(requiredEnv, endpointDoc(`{"type":"openai-responses","auth":{"header":"x-api-key"}}`, `{"model_endpoints":["e"],"harnesses":["codex"]}`))
	require.ErrorContains(t, err, "harness codex has no compatible model endpoint (needs an openai-responses endpoint authenticated by an Authorization bearer token)")
	_, err = Load(requiredEnv, endpointDoc(`{"type":"openai-responses","auth":{"prefix":"Token "}}`, `{"model_endpoints":["e"],"harnesses":["codex"]}`))
	require.ErrorContains(t, err, "harness codex has no compatible model endpoint")
}

func profileConfig(t *testing.T, body string) Config {
	t.Helper()
	c, err := Load(requiredEnv, profileDoc(body))
	require.NoError(t, err)
	return c
}

func TestProfileHarnesses(t *testing.T) {
	for body, want := range map[string][]string{
		`{"model_endpoints":["gw"]}`:                                                          {agentapi.HarnessOpenCode},
		`{"model_endpoints":["gemini"]}`:                                                      {agentapi.HarnessOpenCode},
		`{"model_endpoints":["anthropic"]}`:                                                   {agentapi.HarnessClaudeCode, agentapi.HarnessOpenCode},
		`{"model_endpoints":["openai"]}`:                                                      {agentapi.HarnessCodex, agentapi.HarnessOpenCode},
		`{"model_endpoints":["openai","anthropic"]}`:                                          {agentapi.HarnessClaudeCode, agentapi.HarnessCodex, agentapi.HarnessOpenCode},
		`{"model_endpoints":["openai","anthropic"],"harnesses":["opencode"]}`:                 {agentapi.HarnessOpenCode},
		`{"model_endpoints":["openai","anthropic"],"harnesses":["OpenCode"," Claude-Code "]}`: {agentapi.HarnessClaudeCode, agentapi.HarnessOpenCode},
	} {
		require.Equal(t, want, profileConfig(t, body).ProfileHarnesses("p"), body)
	}
	require.Nil(t, Config{}.ProfileHarnesses("missing"))
}

func TestEndpointsFor(t *testing.T) {
	c := profileConfig(t, `{"model_endpoints":["gw","openai","anthropic","gemini"]}`)
	require.Equal(t, []string{"gw", "openai", "anthropic", "gemini"}, c.EndpointsFor("p", agentapi.HarnessOpenCode), "profile order")
	require.Equal(t, []string{"anthropic"}, c.EndpointsFor("p", agentapi.HarnessClaudeCode))
	require.Equal(t, []string{"openai"}, c.EndpointsFor("p", agentapi.HarnessCodex))
	require.Empty(t, c.EndpointsFor("p", "aider"))
	require.Empty(t, c.EndpointsFor("missing", agentapi.HarnessOpenCode))
}

func TestResolveModel(t *testing.T) {
	c := profileConfig(t, `{"model_endpoints":["gw","anthropic"]}`)
	for _, tc := range []struct {
		harness, ref    string
		endpoint, model string
		want            string
	}{
		{agentapi.HarnessOpenCode, "gw/z-ai/glm-5", "gw", "z-ai/glm-5", ""},
		{agentapi.HarnessOpenCode, " anthropic/claude-sonnet-4-5 ", "anthropic", "claude-sonnet-4-5", ""},
		{agentapi.HarnessClaudeCode, "anthropic/claude-sonnet-4-5", "anthropic", "claude-sonnet-4-5", ""},
		{agentapi.HarnessClaudeCode, "gw/z-ai/glm-5", "", "", `endpoint "gw" is not compatible with harness claude-code`},
		{agentapi.HarnessOpenCode, "openai/gpt-5", "", "", `endpoint "openai" is not one of profile "p"'s model_endpoints`},
		{agentapi.HarnessOpenCode, "nope/x", "", "", `endpoint "nope" is not one of profile "p"'s model_endpoints`},
		{agentapi.HarnessOpenCode, "claude", "", "", "is not endpoint/model"},
		{agentapi.HarnessOpenCode, "gw/", "", "", "is not endpoint/model"},
		{agentapi.HarnessOpenCode, "/m", "", "", "is not endpoint/model"},
		{agentapi.HarnessOpenCode, "gw/glm-5#high", "", "", "variant separator"},
		{agentapi.HarnessClaudeCode, "anthropic/a#b", "anthropic", "a#b", ""},
	} {
		m, err := c.ResolveModel("p", tc.harness, tc.ref)
		if tc.want != "" {
			require.ErrorContains(t, err, tc.want, tc.ref)
			continue
		}
		require.NoError(t, err, tc.ref)
		require.Equal(t, ModelRef{tc.endpoint, tc.model}, m, tc.ref)
	}
}

func TestDefaultModelFor(t *testing.T) {
	c := profileConfig(t, `{"model_endpoints":["anthropic","openai"],"default_model":"anthropic/claude-x","default_models":{"Codex":"openai/gpt-5"}}`)
	require.Equal(t, "anthropic/claude-x", c.DefaultModelFor("p", agentapi.HarnessClaudeCode))
	require.Equal(t, "anthropic/claude-x", c.DefaultModelFor("p", agentapi.HarnessOpenCode))
	require.Equal(t, "openai/gpt-5", c.DefaultModelFor("p", agentapi.HarnessCodex))

	// default_model applies only where its endpoint is compatible.
	c = profileConfig(t, `{"model_endpoints":["anthropic","openai"],"default_model":"openai/gpt-5"}`)
	require.Equal(t, "anthropic/claude-x", c.DefaultModelFor("p", agentapi.HarnessClaudeCode))
	require.Equal(t, "openai/gpt-5", c.DefaultModelFor("p", agentapi.HarnessCodex))
	require.Equal(t, "openai/gpt-5", c.DefaultModelFor("p", agentapi.HarnessOpenCode))

	require.Equal(t, "anthropic/claude-x", profileConfig(t, `{"model_endpoints":["anthropic"]}`).DefaultModelFor("p", agentapi.HarnessOpenCode))
	require.Empty(t, Config{}.DefaultModelFor("missing", agentapi.HarnessOpenCode))
}

func TestLoadDisplayName(t *testing.T) {
	require.Equal(t, "Team Bots", profileConfig(t, `{"model_endpoints":["gw"],"display_name":"  Team Bots "}`).Profiles["p"].DisplayName)
}

func TestRestartRequiredChanges(t *testing.T) {
	base := func() Config {
		c := Defaults()
		c.Multica.ServerURL = "https://multica.example"
		c.Profiles = map[string]Profile{"default": {ModelEndpoints: []string{"claude"}}}
		return c
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
		want   []string
	}{
		{"no change", func(*Config) {}, nil},
		{"maps and provider location are reloadable", func(c *Config) {
			c.Profiles = map[string]Profile{"default": {ModelEndpoints: []string{"claude"}, DefaultModel: "claude/m2"}}
			c.Endpoints = map[string]ModelEndpoint{"claude": {Type: agentapi.EndpointAnthropic}}
			c.Bindings = map[string]Binding{"agent": {Credentials: []HostCredential{{Host: "api.example.com"}}}}
			c.Credentials.ProviderNamespace = "substrate"
			c.Credentials.ProviderDeployment = "provider"
		}, nil},
		// Actors bake tokens derived from the key into their env at creation.
		{"environment-only", func(c *Config) {
			c.AgentServerKey = strings.Repeat("r", 32)
			c.BridgeNamespace = "team-a"
			c.AX.APICAFile = "/ca.pem"
		}, []string{"env:AX_API_CA_FILE", "env:BRIDGE_NAMESPACE", "env:MULTICA_AGENT_SERVER_KEY"}},
		{"non-reloadable", func(c *Config) {
			c.Multica.ServerURL = "https://other.example"
			c.Multica.MaxConcurrency = 9
			c.Atenet.RouterEndpoint = "https://router2.example"
			c.Atenet.RouterServerName = "router.internal"
			c.AX.TaskImage = "img@sha256:" + strings.Repeat("a", 64)
			c.AX.TaskTTL = time.Minute
			c.AX.TaskMemoryMB = 8192
			c.Journal.Backend = "postgres"
			c.Journal.PostgresURL = "postgres://db"
		}, []string{
			"atenet.router_endpoint",
			"atenet.router_server_name",
			"ax.task_image",
			"ax.task_memory_mb",
			"ax.task_ttl",
			"journal.backend",
			"journal.postgres_url",
			"multica.max_concurrency",
			"multica.server_url",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := base()
			tc.mutate(&next)
			require.Equal(t, tc.want, RestartRequiredChanges(base(), next))
			// A reload applies exactly what needs no restart.
			reloaded := base().WithReloadable(next)
			require.Empty(t, RestartRequiredChanges(base(), reloaded))
			require.Equal(t, tc.want, RestartRequiredChanges(reloaded, next))
		})
	}
}

func TestLoadEnvironmentOnlyFields(t *testing.T) {
	cfg, err := Load(withEnv("BRIDGE_NAMESPACE= team-a ", "AX_API_CA_FILE=/ca.pem", "AX_API_TOKEN_FILE=/token"), minimalDoc(""))
	require.NoError(t, err)
	require.Equal(t, "team-a", cfg.BridgeNamespace)
	require.Equal(t, "/ca.pem", cfg.AX.APICAFile)
	require.Equal(t, "/token", cfg.AX.APITokenFile)
}

// The bridge chart's values restate the defaults; they must match.
func TestHelmValuesMatchDefaults(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/helm/multica-ax/values.yaml")
	require.NoError(t, err)
	var values struct {
		Journal     map[string]any            `json:"journal"`
		Credentials map[string]any            `json:"credentials"`
		Config      map[string]map[string]any `json:"config"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &values))
	chart := map[string]any{
		"journal.backend":                 values.Journal["backend"],
		"credentials.provider_namespace":  values.Credentials["providerNamespace"],
		"credentials.provider_deployment": values.Credentials["providerDeployment"],
	}
	for section, keys := range values.Config {
		for key, v := range keys {
			chart[section+"."+key] = v
		}
	}
	checked := 0
	for _, f := range fields {
		v, ok := chart[f.path]
		if f.def == "" || !ok {
			continue
		}
		require.Equal(t, f.def, fmt.Sprint(v), f.path)
		checked++
	}
	require.Equal(t, 9, checked, "every defaulted field the chart sets")
}

// Section keys match case-insensitively and a later duplicate wins, as
// encoding/json struct decoding does; unknown keys and secrets still fail.
func TestLoadSectionKeysCaseInsensitive(t *testing.T) {
	c, err := Load(requiredEnv, minimalDoc(`"multica":{"Bridge_Name":"a","BRIDGE_NAME":"b","Max_Concurrency":3},"ax":{"Task_TTL":"2h"}`))
	require.NoError(t, err)
	require.Equal(t, "b", c.Multica.BridgeName)
	require.Equal(t, 3, c.Multica.MaxConcurrency)
	require.Equal(t, 2*time.Hour, c.AX.TaskTTL)

	_, err = Load(requiredEnv, minimalDoc(`"multica":{"Bogus":1}`))
	require.ErrorContains(t, err, `unknown config key "Bogus"`)
	_, err = Load(requiredEnv, minimalDoc(`"multica":{"Token":"mat_secret"}`))
	require.ErrorContains(t, err, "multica.token")
}

// A repeated top-level section merges into the earlier one, as encoding/json
// decodes into a map or struct: a later duplicate key wins.
func TestLoadRepeatedSectionsMerge(t *testing.T) {
	c, err := Load(requiredEnv, []byte(`{`+endpointsJSON+`,
		"provider_profiles":{"p":{"model_endpoints":["anthropic"]},"q":{"model_endpoints":["anthropic"]}},
		"provider_profiles":{"q":{"model_endpoints":["openai"]},"r":{"model_endpoints":["openai"]}},
		"model_endpoints":{"extra":{"type":"anthropic"}},
		"multica":{"bridge_name":"a","max_concurrency":5},
		"multica":{"bridge_name":"b"}}`))
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"p", "q", "r"}, slices.Collect(maps.Keys(c.Profiles)))
	require.Equal(t, []string{"openai"}, c.Profiles["q"].ModelEndpoints)
	require.Contains(t, c.Endpoints, "anthropic")
	require.Contains(t, c.Endpoints, "extra")
	require.Equal(t, "b", c.Multica.BridgeName)
	require.Equal(t, 5, c.Multica.MaxConcurrency)
}
