# Configuration

How the bridge reads its settings, model endpoints, profiles and agent
credentials, and the rules config load enforces.

## Environment and config file

The bridge reads env vars, then an optional JSON file (`--config`) that
overrides them. Unknown keys are rejected. `MULTICA_TOKEN`,
`MULTICA_AGENT_SERVER_KEY` and `JOURNAL_POSTGRES_URL` are env-only. SIGHUP
reloads model endpoints, profiles and bindings; other changes need a restart. A
reload that adds or removes a profile or changes its harnesses or
`display_name` is refused as a whole. Reloaded changes apply from the next run;
changing a profile's credential rules (an endpoint's host or auth, or its
endpoint list) recreates its tasks.

| Variable | Default | Description |
|---|---|---|
| `MULTICA_SERVER_URL` | | Multica public https URL |
| `MULTICA_TOKEN` | | Multica user token |
| `MULTICA_WORKSPACE_ID` | | Workspace to register into |
| `MULTICA_BRIDGE_NAME` | `Multica AX` | Part of every runtime's identity; a new name registers new runtimes |
| `MULTICA_AGENT_SERVER_KEY` | | Key (at least 32 bytes; `openssl rand -hex 32`) deriving each task's agent server token |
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
| `JOURNAL_BACKEND` / `JOURNAL_PATH` / `JOURNAL_POSTGRES_URL` | `sqlite` / `/var/lib/multica-ax/journal/journal.db` / | Journal |

Each task's `spec.env` holds only its own token, an HMAC of the task name under
the key. Rotating the key fails in-flight runs and replaces every task on its
next run.

Address the router by its short service name
(`https://atenet-router.ate-system.svc:8444`); its certificate does not cover
the `cluster.local` FQDN. Set `ATENET_ROUTER_SERVER_NAME` to that name when
port-forwarding.

Model endpoints, profiles and bindings live in the config file:

```json
{
  "model_endpoints": {
    "anthropic": { "type": "anthropic" },
    "openai": { "type": "openai-responses", "include": ["gpt-5*"] }
  },
  "provider_profiles": {
    "default": {
      "model_endpoints": ["anthropic", "openai"],
      "default_model": "anthropic/claude-sonnet-4-5",
      "default_models": { "codex": "openai/gpt-5" }
    }
  },
  "agent_bindings": {
    "<agent-id>": { "credentials": [{ "host": "api.example.com" }] }
  }
}
```

With the chart they live under `config.model_endpoints`,
`config.provider_profiles` and `config.agent_bindings`; chart values and
rollouts: [`deploy/README.md`](../deploy/README.md).

## Model endpoints

A model endpoint is one model API. Its name (a DNS label) prefixes model
references: an agent's model in Multica is `<endpoint>/<model id>` (the id may
contain further slashes).

| `type` | Default `base_url` | Default auth header |
|---|---|---|
| `anthropic` | `https://api.anthropic.com` (no `/v1`) | `x-api-key` |
| `openai-responses` | `https://api.openai.com/v1` | `Authorization: Bearer` |
| `openai-chat` | `https://api.openai.com/v1` | `Authorization: Bearer` |
| `google` | `https://generativelanguage.googleapis.com/v1beta` | `x-goog-api-key` |

- `base_url` must be `https` on the default port, without userinfo, query or
  fragment, on a public host: no IP, and an ICANN TLD with at least one label
  beyond its public suffix (no single-label, `.svc`, `.cluster.local`,
  `.internal` or `.local` name).
- Endpoints of one profile may share a host only with the same effective auth
  header, prefix and Secret. For a multi-API gateway (LiteLLM, OpenRouter,
  Azure AI Foundry, Cloudflare AI Gateway), give each endpoint the same `auth`,
  e.g. `{"header": "Authorization", "secret_name": "litellm"}`.
- `auth.header` / `auth.prefix` override the header and prefix. An unset
  prefix is `Bearer ` on `Authorization` and none on other headers; `""` sends
  the raw key. The header must be an RFC 9110 token and
  not `Host`, `Content-Length`, `Transfer-Encoding`, `Connection`, `Cookie`,
  `Proxy-Authorization`, `TE`, `Upgrade`, `Keep-Alive` or `Trailer`; the prefix
  is printable ASCII.
- The raw key is in Secret `multica-endpoint-<name>`, key `api-key`
  (`auth.secret_name`, `auth.secret_key` override). `setup` creates a
  placeholder.
- `models` is a static catalog (`[{ "id": "...", "label": "..." }]`); ids must
  not contain `#` (OpenCode's variant separator) nor start with `-`.
- Without `models`, the bridge pod discovers models from the endpoint's list
  API (provider order), filtered by `include` globs (`path.Match`: `*` does
  not match `/`), and caches them for 10 minutes. The pod needs egress to the
  endpoint; it dials only public addresses and follows no redirects. A claim
  waits up to 4s for a running discovery, then accepts any model id of the
  endpoint; the picker and run failures name the last discovery error.

## Profiles

A profile is one Multica host, titled `display_name` (default the profile
name), with one runtime per harness. An agent runs with the profile and
harness of the runtime it is bound to in Multica.

| Field | Meaning |
|---|---|
| `model_endpoints` | Endpoints the profile's runs may use, in picker order; required |
| `harnesses` | Harnesses to register; default every harness with a compatible endpoint |
| `default_model` | `endpoint/model` default of each harness that can use its endpoint |
| `default_models` | Per-harness default, keyed by harness |
| `task_image` | Overrides `ax.task_image`; must carry the profile's harnesses |
| `agent_config` | Harness-native config fragment, keyed by harness |
| `agents` | OpenCode agents; each session starts with the first |

Each harness's default is `default_models[harness]`, else `default_model` if
the harness can use its endpoint, else the first static model of its first
compatible endpoint. If that endpoint uses discovery, one of the first two is
required.

### Harnesses and models

The task image (`multica-ax-actor-task`) carries all three harnesses. A
harness uses an endpoint only when it speaks its API and sends the header the
gateway replaces:

| Harness | Endpoints | `agent_config` |
|---|---|---|
| `opencode` | every type | OpenCode config |
| `claude-code` | `anthropic` with `x-api-key` or `Authorization: Bearer` | Claude Code settings |
| `codex` | `openai-responses` with `Authorization: Bearer` only | not supported |

- The model picker lists each compatible endpoint's `endpoint/model` entries
  in profile order, with thinking levels (Codex: service tiers); the default
  is always listed. With several compatible endpoints each label ends in
  the endpoint's API (or its name when two share a type).
- A run uses the agent's model if the runtime offers it, else the default with
  a notice. A bare id without `endpoint/` runs on the first compatible endpoint
  listing it.
- Switching model keeps the task; within one endpoint it also keeps the
  conversation, across endpoints it starts a new one (with a notice).
- On an `anthropic` endpoint other than `https://api.anthropic.com`, Claude
  Code's `ANTHROPIC_DEFAULT_{HAIKU,SONNET,OPUS,FABLE}_MODEL` and
  `ANTHROPIC_SMALL_FAST_MODEL` are set to the run's model unless
  `agent_config` sets them in `env`.
- Usage reports carry token counts only; Multica prices them.
- Harnesses send only placeholder keys; repository config (e.g.
  `opencode.json`) can add MCP servers and skills but not override the
  bridge's.

A harness contacts only its model hosts, so none needs the `developer` preset:

- `opencode`: the image turns off the models.dev fetch and auto-update;
  `websearch` (a third-party search API) and `question` are denied.
- `claude-code`: the image turns off update checks, telemetry and marketplace
  auto-install; `skipWebFetchPreflight: true` skips WebFetch's
  `api.anthropic.com` check. WebSearch runs through the model API.
- `codex`: analytics, plugin marketplace sync and `request_user_input` are off.
  `web_search` runs through the model API.

URL fetch tools reach only hosts egress allows. `web_tools: off`
(`spec.webTools: Off`) turns off each harness's own fetch and search tools,
from the next run; `agent_config` cannot re-enable them.

### Git credentials (`git_hosts`, `git_auth`)

Each `git_hosts` entry gets a credential rule when its Secret
(`multica-<profile>-git-<host>`, key `token`, holding `base64("<user>:<pat>")`)
exists, is not the setup placeholder and, in a shared credential namespace,
opts in ([below](#network-preset-network_profile)); otherwise it gets a
pass-through rule, so public clones work. Adding or removing a git Secret
recreates the profile's tasks. `git_auth` overrides a host's header, prefix
(default `Authorization: Basic `) and Secret. On every credential an unset
`prefix` is `Bearer ` (git `Basic `) on `Authorization`, none on other headers;
`""` sends the raw value:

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
Sigstore (`developerPresetHosts` in `internal/gateway/gateway.go`). `allowed_hosts`
adds, `blocked_hosts` removes; credentialed rules are never affected. `locked`
keeps only credentialed rules.

The preset is not a secrecy boundary: a task can write to any reachable
registry. See [SECURITY.md](../SECURITY.md).

`extra_gateway_rules` appends raw `ateapi.v1.EgressRule` JSON objects to the
derived rules. Config load rejects a rule selecting a credentialed host, two
extra rules naming one host, and a `credentialUri` other than
`ate-secret://k8s.io/default/<namespace>/<secret>/<key>` in the credential
namespace.

When the credential namespace is shared (the operator sets
`BRIDGE_NAMESPACE`), every Secret the gateway injects or model discovery reads
(endpoint, MCP, agent and extra-rule credentials) must list the bridge's
namespace in `multica-ax.dev/allowed-namespaces` and each host of its rule in
`multica-ax.dev/allowed-hosts` (comma-separated, `*` for any), or the claim
fails naming the Secret. A git Secret that does not gets a pass-through rule
with a warning (the operator instead rejects the profile, see
[operator](operator.md#shared-credential-namespaces)). The task token Secret is
exempt.

### Debug shell (`debug`)

`debug: true` sets `spec.debug` on the profile's tasks, so cluster admins with
`ax ssh` access can open a shell in the sandbox. Changing it recreates the
profile's tasks.

### Operator agent config (`agent_config`)

A harness-native config fragment per harness, applied on every run; changing
it recreates tasks. It is hygiene, not enforcement: the gateway stays the
boundary. Check keys against the harness version pinned in its image's
Dockerfile. Neither harness can reroute the model through it.

- Claude Code: passed as `--settings`, e.g.
  `{"claude-code": {"permissions": {"deny": ["WebFetch"]}}}`; its keys replace
  the bridge's (e.g. `skipWebFetchPreflight`).
- OpenCode: top-level keys replace the harness config's; `mcp` and `skills`
  are rejected. `permission` replaces the default
  `{"*": "allow", "question": "deny", "websearch": "deny"}`; a permission
  prompt fails the turn.
- Codex: rejected at load.

### Operator MCP servers

`mcp_servers` declares operator-owned remote MCP servers, added every run;
they win name collisions with agent-configured servers and allowlist their
host. `mcp_hosts` applies only to
agent-configured servers. Agent-configured local (command) servers are dropped
unless `mcp_local: true`.

```json
"mcp_servers": {
  "tools": { "url": "https://mcp-gw.example.com/v1" }
}
```

`mcp_auth` gives a host a gateway-injected credential:

```json
"mcp_auth": {
  "mcp-gw.example.com": { "header": "Authorization", "prefix": "Bearer " }
}
```

The Secret is `multica-<profile>-mcp-<host>` (key `token`) unless
`secret_name`/`secret_key` say otherwise; `setup` creates a placeholder. The
gateway replaces any header value the agent supplies for that host.

| Posture | Use when |
|---|---|
| `mcp_auth` | Default. The sandbox holds no credential material. |
| `mcp_share_model_host` | MCP is served from a model endpoint's host. MCP traffic uses that endpoint's rule, and the upstream must accept its key for MCP. |
| headers in the agent's `mcp_config` | Last resort. The value is visible to the task. |

## Agent bindings

A binding holds only the agent's `credentials`, which apply only to that agent's
tasks.

## Egress collisions

One hostname may have only one credentialed rule: config load fails when a git
host, a model endpoint host, the Multica host or an `mcp_auth` host overlaps another,
or one agent binding names a host twice, the Multica host or a host a profile's
`extra_gateway_rules` select. Resolve with `mcp_auth` or `mcp_share_model_host`.
An agent-binding credential on one of a profile's hosts replaces the profile's
rule for that agent's tasks.
