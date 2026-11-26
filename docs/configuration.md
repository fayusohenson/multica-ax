# Configuration

How the bridge reads its settings, profiles and agent credentials, and the rules
config load enforces.

## Environment and config file

The bridge reads env vars, then an optional JSON file (`--config`) that
overrides them. Unknown keys are rejected. `MULTICA_TOKEN`,
`MULTICA_AGENT_SERVER_PASSWORD` and `JOURNAL_POSTGRES_URL` are env-only. SIGHUP
reloads profiles and bindings; other changes need a restart, and a reload that
adds or removes a profile or changes its `harness` or `runtime_name` is refused
as a whole, since runtimes are registered at startup.

| Variable | Default | Description |
|---|---|---|
| `MULTICA_SERVER_URL` | | Multica public https URL |
| `MULTICA_TOKEN` | | Multica user token |
| `MULTICA_WORKSPACE_ID` | | Workspace to register into |
| `MULTICA_BRIDGE_NAME` | `Multica AX` | Part of every runtime's identity; a new name registers new runtimes |
| `MULTICA_AGENT_SERVER_PASSWORD` | | Agent server Basic-auth password (visible inside tasks) |
| `MAX_CONCURRENCY` | `3` | Concurrent runs; size the WorkerPool to match |
| `AX_SERVER_ENDPOINT` / `AX_ATESPACE` | | ax-server gRPC `host:port` (plaintext; `https://` for TLS) / atespace for tasks |
| `AX_TASK_IMAGE` | | Digest-pinned default task image |
| `AX_TASK_MEMORY_MB` / `AX_TASK_CPU_MILLIS` | `2048` / `2000` | Task resources |
| `AX_TASK_TTL` / `AX_RUN_DEADLINE` | `168h` / `1h` | Idle task TTL, also the age at which terminal journal runs are pruned / per-run deadline |
| `AX_API_TOKEN_FILE` / `AX_API_CA_FILE` | SA token / system roots | Bearer token and TLS roots for an `https://` endpoint |
| `ATENET_ROUTER_ENDPOINT` | | Router CONNECT-TLS listener URL |
| `ATENET_ROUTER_CA_FILE`, `_CLIENT_CERT_FILE`, `_CLIENT_KEY_FILE`, `_SERVER_NAME` | | Router TLS material and SNI override |
| `CREDENTIAL_NAMESPACE` | | Namespace of the credential Secrets |
| `CREDENTIAL_PROVIDER_NAMESPACE` | `ate-system` | Substrate credential provider namespace |
| `CREDENTIAL_PROVIDER_DEPLOYMENT` | `k8s-credential-provider` | Credential provider Deployment that `setup` restarts after a namespace policy change |
| `JOURNAL_BACKEND` / `JOURNAL_PATH` / `JOURNAL_POSTGRES_URL` | `sqlite` / `/var/lib/multica-ax/journal.db` / | Journal |

`MULTICA_AGENT_SERVER_PASSWORD` is in each task's `spec.env`, which `ax get
task` shows in plain text, so scope it to one deployment and rotate it
deliberately.

`ATENET_ROUTER_ENDPOINT` is the router's CONNECT-TLS listener (default port
8444), by its short service name (`https://atenet-router.ate-system.svc:8444`):
the router's certificate does not cover the `cluster.local` FQDN. The tunnel
is always TLS. Optional overrides:
`ATENET_ROUTER_CLIENT_KEY_FILE` (separate key file) and
`ATENET_ROUTER_SERVER_NAME` (for example `atenet-router.ate-system.svc` when
port-forwarding).

Profiles and bindings live in the config file:

```json
{
  "provider_profiles": {
    "default": { "harness": "opencode", "model": "anthropic/claude-sonnet-4", "model_provider": "anthropic" }
  },
  "agent_bindings": {
    "<agent-id>": { "credentials": [{ "host": "api.example.com" }] }
  }
}
```

With the chart, profiles live under `config.provider_profiles`; chart values and
rollouts: [`deploy/README.md`](../deploy/README.md).

## Profiles

A profile selects the harness and its `task_image`, the model and provider, git
and MCP hosts and their credentials, the egress preset (`developer` or `locked`)
and harness-native `agent_config`.

Each profile gets its own Multica runtime of type `opencode`, `claude` or
`codex`, named by `runtime_name` (default `<Harness> (AX, <profile>)`). An agent
runs with the profile of the runtime it is bound to; bind it in Multica.

### Harness (`harness`, `task_image`)

`harness` selects the agent CLI (`opencode` default, `claude-code`, `codex`);
`task_image` pins its actor image (`multica-ax-actor-<harness>`) and overrides
`ax.task_image`. Set it on every profile whose harness differs from the
default image.

```yaml
provider_profiles:
  claude:
    harness: claude-code
    task_image: ghcr.io/fayusohenson/multica-ax-actor-claude-code@sha256:<64-hex>
    model: anthropic/claude-sonnet-4-5
    model_provider: anthropic
```

Config load enforces each harness's constraints:

| Harness | `model_provider` | Model auth | `agent_config` | `agents` |
|---|---|---|---|---|
| `opencode` | any | any | OpenCode config | yes |
| `claude-code` | `anthropic` or an Anthropic-compatible gateway | `x-api-key`, or a bearer token through `ANTHROPIC_BASE_URL` for a gateway | Claude Code settings | no |
| `codex` | `openai` or an OpenAI-compatible gateway | `Authorization: Bearer` only (no `model_auth_header`) | not supported | no |

`agents` (OpenCode only) names OpenCode agents; each session starts with the
first one.

`model` keeps the `provider/id` form; harnesses other than OpenCode use the
id. For a gateway, the task env carries `ANTHROPIC_BASE_URL=https://<host>`
(Claude Code) or `OPENAI_BASE_URL=https://<host>/v1` (Codex), and the gateway
injects the real credential. OpenCode sends its family's default header
(see [Model provider auth headers](#model-provider-auth-headers)) and gets a
gateway as `https://<host>/v1` through `OPENCODE_CONFIG_CONTENT`. Claude Code
sends `x-api-key` to Anthropic and, for a gateway, a bearer token from the
placeholder `ANTHROPIC_AUTH_TOKEN`. Codex always sends `Authorization:
Bearer` with the placeholder `CODEX_API_KEY`.

The OpenCode harness supervises one loopback `opencode serve` child and
passes its config in `OPENCODE_CONFIG_CONTENT`, which ranks above a
repository's `opencode.json`, restarting the child between turns when the
config changes. A repository can add MCP servers and skills but not override
the bridge's. The Codex harness gives each workdir its own `CODEX_HOME`
under the agent server's state directory, with a harness-owned provider in
`config.toml` (`supports_websockets = false`, bounded retries) whose
`base_url` is `OPENAI_BASE_URL` and whose key is `CODEX_API_KEY`, so no user
config leaks in.

A harness contacts only its model host, so no harness needs the `developer`
preset:

- `opencode`: the image turns off the models.dev fetch and auto-update;
  `websearch` (a third-party search API) and `question` are denied.
- `claude-code`: the image turns off update checks, telemetry and marketplace
  auto-install; `skipWebFetchPreflight: true` skips WebFetch's
  `api.anthropic.com` domain check. WebSearch runs through the model API.
- `codex`: `config.toml` turns off analytics, plugin marketplace sync and
  `request_user_input`. `web_search` runs through the model API.

URL fetch tools reach only the hosts egress allows. `web_tools: off`
(`spec.webTools: Off`) turns off each harness's own fetch and search tools,
for example when MCP servers provide them; `agent_config` cannot re-enable
them. It applies from the next run.

### Model provider auth headers

`model_provider` selects both the model egress host and the header the
gateway injects:

| `model_provider` | Host | Header | Prefix |
|---|---|---|---|
| `anthropic`, `anthropic-*` | `api.anthropic.com` | `x-api-key` | none |
| `google`, `gemini`, `google-*` | `generativelanguage.googleapis.com` | `x-goog-api-key` | none |
| `openai`, `openrouter`, `mistral`, `<family>-*` | provider API host | `Authorization` | `Bearer ` |
| a bare hostname | that host | `Authorization` | `Bearer ` |

The model Secret (`multica-<profile>-model`, key `api-key`) holds the raw key.
`model_auth_header` and `model_auth_prefix` override the defaults. An empty
value falls back to the default, so `model_auth_prefix` cannot remove a
`Bearer ` default. A hostname must be bare (no scheme, port or path). Config
load rejects anything else.

### Git credentials (`git_hosts`, `git_auth`)

Each `git_hosts` entry gets a credential rule when its Secret
(`multica-<profile>-git-<host>`, key `token`, holding `base64("<user>:<pat>")`)
exists and is not the setup placeholder, and a pass-through rule otherwise, so
public clones keep working. Only credentialed hosts get a placeholder header in
the task's git config (the gateway replaces it), so changing a git Secret's
presence recreates the profile's tasks. `git_auth` overrides a git host's
header and prefix (default `Authorization: Basic `) and its Secret:

```json
"git_hosts": ["github.com", "git.internal.example"],
"git_auth": {
  "git.internal.example": { "header": "X-Git-Token", "prefix": "Token ", "secret_name": "forge-pat" }
}
```

Agent-binding `credentials` accept the same `secret_name` and `secret_key`.

### Network preset (`network_profile`)

`developer` (default) adds pass-through rules for package registries (npm,
yarn, PyPI, Go, crates.io, RubyGems), Debian, GitHub content hosts, mise and
Sigstore (`developerPresetHosts` in `internal/ax/derive.go`). `allowed_hosts`
adds, `blocked_hosts` removes; credentialed rules are never affected. `locked`
keeps only credentialed rules.

The preset is not a secrecy boundary: a task can write to any reachable
registry. See [SECURITY.md](../SECURITY.md).

`extra_gateway_rules` takes raw `ateapi.v1.EgressRule` JSON objects that are
appended to the derived rules. Config load validates each one and rejects a
rule that selects a host with a credentialed rule.

### Debug shell (`debug`)

`debug: true` sets `spec.debug` on the profile's tasks, so cluster admins with
`ax ssh` access can open a shell in the sandbox. It is part of the task
fingerprint, so changing it recreates the profile's tasks.

### Operator agent config (`agent_config`)

A harness-native config fragment applied on every run. For Claude Code it is
passed as `--settings` (for example `{"permissions": {"deny": ["WebFetch"]}}`).
Codex rejects it at load. For OpenCode its top-level keys replace those of the
harness config, which ranks above a repository's `opencode.json`; `mcp` and
`skills` are rejected at load. A `permission` key replaces the default
`{"*": "allow", "question": "deny", "websearch": "deny"}`; a permission
prompt fails the turn. Claude Code settings keys likewise replace the
bridge's `skipWebFetchPreflight`.

This is hygiene, not enforcement; the gateway stays the boundary. Check keys
against the harness version pinned in its image's Dockerfile. The fragment is
part of the task fingerprint, so changing it recreates tasks.

### Operator MCP servers

`mcp_servers` declares operator-owned remote MCP servers, written into the
harness's MCP config every run; they win name collisions with
agent-configured servers and allowlist their host. `mcp_hosts` applies only to
agent-configured servers. Agent-configured local (command) servers are dropped
unless `mcp_local: true`.

```json
"mcp_servers": {
  "tools": { "url": "https://mcp-gw.example.com/v1" }
}
```

`mcp_auth` gives a host a credential that the gateway injects. The task sends
only a placeholder header:

```json
"mcp_auth": {
  "mcp-gw.example.com": { "header": "Authorization", "prefix": "Bearer " }
}
```

The Secret is `multica-<profile>-mcp-<host>` (key `token`) unless
`secret_name`/`secret_key` say otherwise. `setup` creates a placeholder and
warns until the real value is set. Any header value the agent supplies for a
credentialed host is replaced by the gateway.

| Posture | Use when |
|---|---|
| `mcp_auth` | Default. The sandbox holds no credential material. |
| `mcp_share_model_host` | MCP is served from the model provider's host. MCP traffic uses the model rule, and the upstream must accept the model key for MCP. |
| headers in the agent's `mcp_config` | Last resort. The value is visible to the task. |

## Agent bindings

A binding holds only the agent's `credentials`, which apply only to that agent's
tasks.

## Egress collisions

One hostname may have only one credentialed rule: config load fails when a git
host, the model host, the Multica host or an `mcp_auth` host overlaps another,
or one agent binding names a host twice, the Multica host or a host a profile's
`extra_gateway_rules` select. Resolve with `mcp_auth` or `mcp_share_model_host`.
An agent-binding credential on one of a profile's hosts replaces the profile's
rule for that agent's tasks.
