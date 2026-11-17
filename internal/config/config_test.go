package config

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var requiredEnv = []string{
	"MULTICA_SERVER_URL=https://m.example",
	"MULTICA_TOKEN=t",
	"MULTICA_WORKSPACE_ID=w",
	"SUBSTRATE_API_ENDPOINT=ateapi:443",
	"SUBSTRATE_ROUTER_ENDPOINT=router:80",
	"SUBSTRATE_ATESPACE=multica",
	"SUBSTRATE_CREDENTIAL_NAMESPACE=creds",
}

const profilesJSON = `"provider_profiles":{"p":{"actor_template":"a","model":"m"}},"default_profile":"p"`

// The daemon token is a bearer credential for this URL: https is required
// except on loopback, matching the substrate adapter's plaintext rule.
func TestLoadServerURLScheme(t *testing.T) {
	tests := []struct {
		url   string
		okURL bool
	}{
		{"https://m.example", true},
		{"http://localhost:8080", true},
		{"http://127.0.0.1:8080", true},
		{"http://m.example", false},
		{"http://[::1]:8080", true},
		{"http://[::ffff:10.0.0.1]:8080", false},
		{"ftp://m.example", false},
		{"://bad", false},
		{"https://", false},
	}
	for _, tt := range tests {
		env := slices.Clone(requiredEnv)
		env[0] = "MULTICA_SERVER_URL=" + tt.url
		_, err := Load(env, []byte(`{`+profilesJSON+`}`))
		if tt.okURL {
			require.NoErrorf(t, err, "URL %q should be accepted", tt.url)
		} else {
			require.Errorf(t, err, "URL %q should be rejected", tt.url)
			require.Contains(t, err.Error(), "must be https")
		}
	}
}

func TestLoadEnvDefaults(t *testing.T) {
	c, err := Load(requiredEnv, []byte(`{`+profilesJSON+`}`))
	require.NoError(t, err)
	require.Equal(t, "Multica Substrate", c.Multica.BridgeName)
	require.Equal(t, 3, c.Multica.MaxConcurrency)
	require.Equal(t, 168*time.Hour, c.Substrate.ActorTTL)
	require.Equal(t, time.Hour, c.Substrate.RunDeadline)
	require.Equal(t, "sqlite", c.Journal.Backend)
	require.Equal(t, "/var/lib/multica-substrate/journal.db", c.Journal.Path)
	require.Equal(t, "MEMORY", c.Substrate.SnapshotFidelity)
	require.Equal(t, "https://m.example", c.Multica.ServerURL)
	require.Equal(t, []string{"github.com", "api.github.com"}, c.Profiles["p"].GitHosts)
}

func TestLoadActorTemplateFields(t *testing.T) {
	c, err := Load(requiredEnv, []byte(`{`+profilesJSON+`}`))
	require.NoError(t, err)
	require.Empty(t, c.Substrate.ActorImage, "config.Load does not require an actor image")
	require.Equal(t, int32(2048), c.Substrate.ActorMemoryMB)
	require.Equal(t, int32(2000), c.Substrate.ActorCPUMillis)

	env := append(append([]string(nil), requiredEnv...),
		"SUBSTRATE_ACTOR_IMAGE=ghcr.io/x/y@sha256:"+strings.Repeat("a", 64),
		"SUBSTRATE_ACTOR_MEMORY_MB=1024",
		"SUBSTRATE_ACTOR_CPU_MILLIS=500",
	)
	c, err = Load(env, []byte(`{`+profilesJSON+`}`))
	require.NoError(t, err)
	require.Equal(t, "ghcr.io/x/y@sha256:"+strings.Repeat("a", 64), c.Substrate.ActorImage)
	require.Equal(t, int32(1024), c.Substrate.ActorMemoryMB)
	require.Equal(t, int32(500), c.Substrate.ActorCPUMillis)

	c, err = Load(env, []byte(`{`+profilesJSON+`,"substrate":{"actor_image":"file@sha256:`+strings.Repeat("b", 64)+`","actor_memory_mb":8192,"actor_cpu_millis":3000}}`))
	require.NoError(t, err)
	require.Equal(t, "file@sha256:"+strings.Repeat("b", 64), c.Substrate.ActorImage)
	require.Equal(t, int32(8192), c.Substrate.ActorMemoryMB)
	require.Equal(t, int32(3000), c.Substrate.ActorCPUMillis)

	_, err = Load(append(append([]string(nil), requiredEnv...), "SUBSTRATE_ACTOR_MEMORY_MB=nope"), []byte(`{`+profilesJSON+`}`))
	require.ErrorContains(t, err, "SUBSTRATE_ACTOR_MEMORY_MB")
}

func TestLoadProfileModelAuthFields(t *testing.T) {
	c, err := Load(requiredEnv, []byte(`{
		"provider_profiles": {
			"p": {
				"actor_template": "a",
				"model": "m",
				"model_provider": "anthropic",
				"model_auth_header": "x-tenant-key",
				"model_auth_prefix": "Key "
			}
		},
		"default_profile": "p"
	}`))
	require.NoError(t, err)
	require.Equal(t, "anthropic", c.Profiles["p"].ModelProvider)
	require.Equal(t, "x-tenant-key", c.Profiles["p"].ModelAuthHeader)
	require.Equal(t, "Key ", c.Profiles["p"].ModelAuthPrefix)

	// Omitted fields stay empty (provider defaults apply downstream).
	c, err = Load(requiredEnv, []byte(`{`+profilesJSON+`}`))
	require.NoError(t, err)
	require.Empty(t, c.Profiles["p"].ModelAuthHeader)
	require.Empty(t, c.Profiles["p"].ModelAuthPrefix)
}

func TestLoadUnknownKeyRejected(t *testing.T) {
	_, err := Load(nil, []byte(`{"provider_profiles":{},"default_profile":"x","bogus":1}`))
	require.ErrorContains(t, err, `unknown config key "bogus"`)
}

func TestLoadMissingRequiredField(t *testing.T) {
	env := []string{
		"MULTICA_SERVER_URL=https://m.example", "MULTICA_TOKEN=t", "MULTICA_WORKSPACE_ID=w",
		"SUBSTRATE_API_ENDPOINT=a", "SUBSTRATE_ROUTER_ENDPOINT=r",
		"SUBSTRATE_CREDENTIAL_NAMESPACE=c",
	}
	_, err := Load(env, nil)
	require.ErrorContains(t, err, "missing required field SUBSTRATE_ATESPACE")
}

func TestLoadFileOverridesEnv(t *testing.T) {
	env := append(append([]string(nil), requiredEnv...), "MULTICA_BRIDGE_NAME=A")
	c, err := Load(env, []byte(`{`+profilesJSON+`,"multica":{"bridge_name":"B"}}`))
	require.NoError(t, err)
	require.Equal(t, "B", c.Multica.BridgeName)
}

func TestLoadInvalidDuration(t *testing.T) {
	_, err := Load(requiredEnv, []byte(`{`+profilesJSON+`,"substrate":{"actor_ttl":"not-a-duration"}}`))
	require.ErrorContains(t, err, "actor_ttl")
}

func TestLoadMaxConcurrencyValidation(t *testing.T) {
	// An explicit large value passes through unchanged — the worker pool bounds
	// real concurrency, not the bridge.
	c, err := Load(requiredEnv, []byte(`{`+profilesJSON+`,"multica":{"max_concurrency":100}}`))
	require.NoError(t, err)
	require.Equal(t, 100, c.Multica.MaxConcurrency)

	for _, bad := range []string{"0", "-1"} {
		_, err := Load(requiredEnv, []byte(`{`+profilesJSON+`,"multica":{"max_concurrency":`+bad+`}}`))
		require.ErrorContains(t, err, "max_concurrency")
	}

	_, err = Load(append(append([]string(nil), requiredEnv...), "MAX_CONCURRENCY=0"), []byte(`{`+profilesJSON+`}`))
	require.ErrorContains(t, err, "MAX_CONCURRENCY")
}

func TestLoadRejectsEmptyJournalPath(t *testing.T) {
	env := append(append([]string(nil), requiredEnv...), "JOURNAL_PATH=")
	_, err := Load(env, []byte(`{`+profilesJSON+`}`))
	require.ErrorContains(t, err, "journal.path")
}

func TestLoadRejectsNonPositiveDurations(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  string
		file string
	}{
		{"env ttl", "SUBSTRATE_ACTOR_TTL=-1h", ""},
		{"env deadline", "SUBSTRATE_RUN_DEADLINE=-1h", ""},
		{"file ttl", "", `"substrate":{"actor_ttl":"-1h"}`},
		{"file deadline", "", `"substrate":{"run_deadline":"-1h"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := append([]string(nil), requiredEnv...)
			if tc.env != "" {
				env = append(env, tc.env)
			}
			var doc []byte
			if tc.file != "" {
				doc = []byte(`{` + tc.file + `}`)
			}
			_, err := Load(env, doc)
			require.ErrorContains(t, err, "must be positive")
		})
	}
}

// Valid profiles are required: setup enforces actor_template, model and the
// shared template inputs, so an invalid value must fail at load too.
func TestLoadRejectsInvalidProfile(t *testing.T) {
	tests := []struct {
		name        string
		profileJSON string
		wantErr     string
	}{
		{"missing actor_template", `{"model":"m"}`, `profile "p" has no actor_template`},
		{"missing model", `{"actor_template":"a"}`, `profile "p" has no model`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc := []byte(`{"provider_profiles":{"p":` + tt.profileJSON + `},"default_profile":"p"}`)
			_, err := Load(requiredEnv, doc)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestLoadAcceptsValidProfile(t *testing.T) {
	env := append(append([]string(nil), requiredEnv...),
		"SUBSTRATE_SNAPSHOT_FIDELITY=VOLUMES",
		"SUBSTRATE_ACTOR_MEMORY_MB=2048",
		"SUBSTRATE_ACTOR_CPU_MILLIS=1000",
	)
	c, err := Load(env, []byte(`{`+profilesJSON+`}`))
	require.NoError(t, err)
	require.Equal(t, "a", c.Profiles["p"].ActorTemplate)
	require.Equal(t, "m", c.Profiles["p"].Model)
	require.Equal(t, "VOLUMES", c.Substrate.SnapshotFidelity)
	require.Equal(t, int32(2048), c.Substrate.ActorMemoryMB)
	require.Equal(t, int32(1000), c.Substrate.ActorCPUMillis)
}

// Invalid shared template inputs are rejected like setup does.
func TestLoadRejectsInvalidTemplateInputs(t *testing.T) {
	tests := []struct {
		name string
		env  string
		file string
		want string
	}{
		{"env fidelity", "SUBSTRATE_SNAPSHOT_FIDELITY=RESUME", "", "snapshot_fidelity"},
		{"file fidelity", "", `"snapshot_fidelity":"DISK"`, "snapshot_fidelity"},
		{"memory", "SUBSTRATE_ACTOR_MEMORY_MB=0", "", "actor_memory_mb"},
		{"cpu zero", "SUBSTRATE_ACTOR_CPU_MILLIS=0", "", "actor_cpu_millis"},
		{"cpu too large", "SUBSTRATE_ACTOR_CPU_MILLIS=1000000", "", "actor_cpu_millis"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := append([]string(nil), requiredEnv...)
			if tc.env != "" {
				env = append(env, tc.env)
			}
			var doc []byte
			if tc.file != "" {
				doc = []byte(`{` + tc.file + `}`)
			}
			_, err := Load(env, doc)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestLoadProviderProfilesRequired(t *testing.T) {
	_, err := Load(requiredEnv, nil)
	require.ErrorContains(t, err, "provider_profiles")
}

func TestLoadDefaultProfileNotInProfiles(t *testing.T) {
	_, err := Load(requiredEnv, []byte(`{"provider_profiles":{"p":{"actor_template":"a","model":"m"}},"default_profile":"nope"}`))
	require.ErrorContains(t, err, "default_profile")
}

func TestProfileFor(t *testing.T) {
	c, err := Load(requiredEnv, []byte(`{
		"provider_profiles": {
			"default": {"actor_template": "d", "model": "m1"},
			"special": {"actor_template": "s", "model": "m2"}
		},
		"default_profile": "default",
		"agent_bindings": {
			"agent-2": {"profile": "special"}
		}
	}`))
	require.NoError(t, err)

	p, err := c.ProfileFor("agent-2")
	require.NoError(t, err)
	require.Equal(t, "m2", p.Model)

	p, err = c.ProfileFor("agent-1")
	require.NoError(t, err)
	require.Equal(t, "m1", p.Model)

	c.DefaultProfile = "nonexistent"
	_, err = c.ProfileFor("agent-1")
	require.ErrorContains(t, err, "agent-1")
}

// Fails at load, not per-task at runtime.
func TestLoadRejectsUnknownBindingProfile(t *testing.T) {
	_, err := Load(requiredEnv, []byte(`{`+profilesJSON+`,"agent_bindings":{"agent-9":{"profile":"nope"}}}`))
	require.ErrorContains(t, err, `agent_bindings: agent "agent-9" bound to unknown profile "nope"`)
}

func TestLoadTrailingDataRejected(t *testing.T) {
	_, err := Load(requiredEnv, []byte(`{`+profilesJSON+`} {}`))
	require.ErrorContains(t, err, "trailing data")

	_, err = Load(requiredEnv, []byte(`{`+profilesJSON+`} trailing`))
	require.Error(t, err)
}

func TestLoadNestedUnknownKeyRejected(t *testing.T) {
	_, err := Load(requiredEnv, []byte(`{`+profilesJSON+`,"multica":{"server_url":"s","bogus":1}}`))
	require.ErrorContains(t, err, `unknown config key "bogus"`)
}

func TestLoadInvalidMaxConcurrencyEnv(t *testing.T) {
	env := append(append([]string(nil), requiredEnv...), "MAX_CONCURRENCY=abc")
	_, err := Load(env, []byte(`{`+profilesJSON+`}`))
	require.ErrorContains(t, err, "MAX_CONCURRENCY")
}

func TestLoadInvalidEnvDuration(t *testing.T) {
	env := append(append([]string(nil), requiredEnv...), "SUBSTRATE_ACTOR_TTL=not-a-duration")
	_, err := Load(env, []byte(`{`+profilesJSON+`}`))
	require.ErrorContains(t, err, "SUBSTRATE_ACTOR_TTL")

	env = append(append([]string(nil), requiredEnv...), "SUBSTRATE_RUN_DEADLINE=bad")
	_, err = Load(env, nil)
	require.ErrorContains(t, err, "SUBSTRATE_RUN_DEADLINE")
}

func TestLoadRejectsSecretsInConfigFile(t *testing.T) {
	_, err := Load(requiredEnv, []byte(`{`+profilesJSON+`,"multica":{"token":"mat_secret"}}`))
	require.ErrorContains(t, err, "multica.token")

	_, err = Load(requiredEnv, []byte(`{`+profilesJSON+`,"journal":{"postgres_url":"postgres://u:p@db/x"}}`))
	require.ErrorContains(t, err, "journal.postgres_url")

	// Rejected even empty/null: a ConfigMap presence invites a secret pasted in later.
	for _, doc := range []string{
		`{` + profilesJSON + `,"multica":{"token":""}}`,
		`{` + profilesJSON + `,"multica":{"token":null}}`,
		`{` + profilesJSON + `,"journal":{"postgres_url":""}}`,
		`{` + profilesJSON + `,"journal":{"postgres_url":null}}`,
	} {
		if _, err := Load(requiredEnv, []byte(doc)); err == nil {
			t.Fatalf("Load accepted a secret key present in the config file: %s", doc)
		}
	}
}

func TestLoadProfileAgentConfig(t *testing.T) {
	// A valid fragment loads verbatim; the motivating websearch/webfetch
	// disable is the shape operators will paste.
	c, err := Load(requiredEnv, []byte(`{
		"provider_profiles": {
			"p": {
				"actor_template": "a",
				"model": "m",
				"agent_config": {
					"websearch": false,
					"permissions": [
						{ "action": "webfetch", "resource": "*", "effect": "deny" }
					]
				}
			}
		},
		"default_profile": "p"
	}`))
	require.NoError(t, err)
	require.JSONEq(t, `{"websearch":false,"permissions":[{"action":"webfetch","resource":"*","effect":"deny"}]}`,
		string(c.Profiles["p"].AgentConfig))

	// Absent and null stay absent (the per-run merge skips them).
	for _, doc := range []string{`{` + profilesJSON + `}`, `{` + profilesJSON + `,"provider_profiles":{"p":{"actor_template":"a","model":"m","agent_config":null}},"default_profile":"p"}`} {
		c, err = Load(requiredEnv, []byte(doc))
		require.NoErrorf(t, err, "doc %s should be accepted", doc)
		require.Nil(t, c.Profiles["p"].AgentConfig)
	}

	rejects := []struct {
		fragment string
		want     string
	}{
		{`"agent_config":[]`, "must be a JSON object"},
		{`"agent_config":"no"`, "must be a JSON object"},
		{`"agent_config":42`, "must be a JSON object"},
		{`"agent_config":{"mcp":{}}`, "reserved key \"mcp\""},
		{`"agent_config":{"skills":[]}`, "reserved key \"skills\""},
	}
	for _, tc := range rejects {
		doc := `{"provider_profiles":{"p":{"actor_template":"a","model":"m",` + tc.fragment + `}},"default_profile":"p"}`
		_, err = Load(requiredEnv, []byte(doc))
		require.Errorf(t, err, "agent_config %s should be rejected", tc.fragment)
		require.Contains(t, err.Error(), tc.want)
		require.Contains(t, err.Error(), `profile "p"`)
	}

	// A fragment over the sanity cap fails at load.
	big := `{"note":"` + strings.Repeat("x", 66<<10) + `"}`
	doc := `{"provider_profiles":{"p":{"actor_template":"a","model":"m","agent_config":` + big + `}},"default_profile":"p"}`
	_, err = Load(requiredEnv, []byte(doc))
	require.Error(t, err)
	require.Contains(t, err.Error(), "exceeds 65536 bytes")
}

func TestLoadProfileMCPServersAndAuth(t *testing.T) {
	c, err := Load(requiredEnv, []byte(`{
		"provider_profiles": {
			"p": {
				"actor_template": "a",
				"model": "m",
				"model_provider": "gw.internal",
				"mcp_servers": {
					"tools": { "url": "https://mcp.example.com/v1" },
					"search": { "url": "https://mcp.example.com/search" }
				},
				"mcp_auth": { "mcp.example.com": {} }
			}
		},
		"default_profile": "p"
	}`))
	require.NoError(t, err)
	require.Equal(t, "https://mcp.example.com/v1", c.Profiles["p"].MCPServers["tools"].URL)
	// One gateway host may serve several servers, and the operator may list
	// it in both declarations and allowlist: one rule per host.
	require.Contains(t, c.Profiles["p"].MCPAuth, "mcp.example.com")
	require.Equal(t, "", c.Profiles["p"].MCPAuth["mcp.example.com"].Header)

	// Auth keys normalize to lowercase hostnames.
	c, err = Load(requiredEnv, []byte(`{
		"provider_profiles": {
			"p": {
				"actor_template": "a",
				"model": "m",
				"mcp_auth": { "  MCP.Example.com ": { "header": "X-Key" } }
			}
		},
		"default_profile": "p"
	}`))
	require.NoError(t, err)
	require.Contains(t, c.Profiles["p"].MCPAuth, "mcp.example.com")

	rejects := []struct {
		doc  string
		want string
	}{
		{`{"provider_profiles":{"p":{"actor_template":"a","model":"m","mcp_servers":{"x":{"url":"http://m.example.com"}}}},"default_profile":"p"}`, "must be https"},
		{`{"provider_profiles":{"p":{"actor_template":"a","model":"m","mcp_servers":{"x":{"url":"not a url"}}}},"default_profile":"p"}`, "unusable url"},
		{`{"provider_profiles":{"p":{"actor_template":"a","model":"m","mcp_servers":{" ":{"url":"https://m.example.com"}}}},"default_profile":"p"}`, "empty server name"},
		{`{"provider_profiles":{"p":{"actor_template":"a","model":"m","mcp_auth":{" ":{}}}},"default_profile":"p"}`, "empty host"},
		{`{"provider_profiles":{"p":{"actor_template":"a","model":"m","mcp_auth":{"m.example.com":{}}},"agent_bindings":{},"default_profile":"p"},"git_hosts":[]}`, ""},
	}
	for _, tc := range rejects {
		if tc.want == "" {
			continue
		}
		_, err = Load(requiredEnv, []byte(tc.doc))
		require.Errorf(t, err, "doc should be rejected: %s", tc.doc)
		require.Contains(t, err.Error(), tc.want)
	}

	// A git host overlapping mcp_auth fails at load, naming both sources.
	_, err = Load(requiredEnv, []byte(`{"provider_profiles":{"p":{"actor_template":"a","model":"m","git_hosts":["github.com"],"mcp_auth":{"github.com":{}}}},"default_profile":"p"}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), `host "github.com" is declared twice (git_hosts and mcp_auth)`)

	// The model host overlapping an operator server fails at load.
	_, err = Load(requiredEnv, []byte(`{"provider_profiles":{"p":{"actor_template":"a","model":"m","model_provider":"gw.internal","mcp_servers":{"tools":{"url":"https://gw.internal/mcp"}}}},"default_profile":"p"}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), `declared twice (model_provider and`)

	// mcp_share_model_host exempts the model host explicitly.
	_, err = Load(requiredEnv, []byte(`{"provider_profiles":{"p":{"actor_template":"a","model":"m","model_provider":"gw.internal","mcp_share_model_host":true,"mcp_servers":{"tools":{"url":"https://gw.internal/mcp"}}}},"default_profile":"p"}`))
	require.NoError(t, err)

	// An agent-binding credential overlapping mcp_auth fails at load.
	_, err = Load(requiredEnv, []byte(`{
		"provider_profiles": {"p": {"actor_template":"a","model":"m","mcp_auth":{"mcp.example.com":{}}}},
		"agent_bindings": {"agent-1": {"profile":"p","credentials":[{"host":"mcp.example.com"}]}},
		"default_profile": "p"
	}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), `declared twice (agent_bindings credentials (agent "agent-1") and mcp_auth)`)

	// The Multica server host overlapping mcp_auth fails at load.
	_, err = Load(requiredEnv, []byte(`{"provider_profiles":{"p":{"actor_template":"a","model":"m","mcp_auth":{"m.example":{}}}},"default_profile":"p"}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), `declared twice (the Multica server host and mcp_auth)`)
}
