# Deploying multica-ax

Reference for the `multica-ax` chart
(`oci://ghcr.io/fayusohenson/multica-ax-chart/multica-ax`) and profile options.
Install steps and cluster prerequisites: [README](../README.md).

## Requirements

- Kubernetes 1.37+ with the `ClusterTrustBundle`, `ClusterTrustBundleProjection`
  and `PodCertificateRequest` feature gates for router mTLS (`.mise/tasks/kind-up`
  has a working kind config).
- An env Secret with `MULTICA_TOKEN`, `MULTICA_AGENT_SERVER_PASSWORD` and, for
  Postgres, `JOURNAL_POSTGRES_URL`.

## Install

```sh
helm install multica-ax oci://ghcr.io/fayusohenson/multica-ax-chart/multica-ax \
  --version <release without the v prefix> \
  --namespace multica-system --create-namespace \
  --set config.multica.workspace_id=<workspace-id> \
  --set config.multica.server_url=https://multica.example.com \
  --set config.ax.server_endpoint=ax-server.ax-system:8080 \
  --set config.atenet.router_endpoint=https://atenet-router.ate-system.svc:8444 \
  --set config.ax.atespace=<atespace> \
  --set config.ax.task_image=ghcr.io/fayusohenson/multica-ax-actor-opencode@sha256:<64-hex> \
  --set image.digest=sha256:<64-hex>
```

The chart expects the env Secret `<fullname>-env` (`multica-ax-env` for this
release name, as in `deploy/env-secret.example.yaml`). Use
`env.existingSecret=<name>` for another name, or `env.create=true` with
`env.values.*` to render it from values. Without a Secret the pod stays in
`CreateContainerConfigError`.

Without Helm in the cluster, render with the same flags and apply:

```sh
helm template multica-ax deploy/helm/multica-ax --namespace multica-system <flags> \
  | kubectl apply -n multica-system -f -
```

`deploy/setup-job.example.yaml` runs `setup` with the release's ServiceAccount,
Secret and ConfigMap. Its names match a release named `multica-ax`.

### Notable values

| Value | Default | Notes |
|---|---|---|
| `image.digest` | `""` | Renders `repository@digest`. Use it in production. |
| `image.pullPolicy` | `""` | Empty: `IfNotPresent` for a digest, `Always` for a tag. |
| `replicaCount` | `1` | Values above 1 fail to render: one bridge per journal. |
| `journal.backend` | `sqlite` | `postgres` renders no PVC. Keep `journal.path` in its own directory. |
| `credentials.namespace` | release namespace | A different namespace gets its own Secret Role. |
| `credentials.providerNamespace` | `ate-system` | Must match the credential provider's install namespace. |
| `routerTLS.enabled` | `true` | `false` drops the projected certificate and the `ATENET_ROUTER_*` env. |
| `networkPolicy.enabled` | `false` | Allows ingress to port 8085 only, from `networkPolicy.fromLabels` pods. |

Changing `config.*` rolls the pods (`checksum/config`). With
`env.create=true` it also carries `checksum/secret-keys`, which hashes the
key names only. After rotating a Secret value, run
`kubectl rollout restart deployment/<fullname>`.

### Runtime user

The bridge image is distroless nonroot (UID/GID 65532), and the chart sets
`runAsNonRoot`, `fsGroup` 65532 and `RuntimeDefault` seccomp. For SQLite, an
init container (`journal-ownership`) chowns the journal volume. The journal
directory must be owned by the bridge (it is chmodded to `0700`), and
`fsGroup` sets only the group. The root filesystem is read-only, with an
`emptyDir` at `/tmp`.

### Router TLS

With `routerTLS.enabled`, the chart projects the router CA
(`servicedns.podcert.ate.dev/identity`) and a client credential bundle
(`podidentity.podcert.ate.dev/identity`, ECDSA P-256) into
`/var/run/atenet-router`, and sets `ATENET_ROUTER_CA_FILE` and
`ATENET_ROUTER_CLIENT_CERT_FILE`. The bridge's ServiceAccount must be in
Substrate's `--ingress-allowed-spiffe-ids`.

`ATENET_ROUTER_ENDPOINT` is the router's CONNECT-TLS listener (default port
8444), by its short service name (`https://atenet-router.ate-system.svc:8444`):
the router's certificate does not cover the `cluster.local` FQDN. The tunnel
is always TLS. Optional overrides:
`ATENET_ROUTER_CLIENT_KEY_FILE` (separate key file) and
`ATENET_ROUTER_SERVER_NAME` (for example `atenet-router.ate-system.svc` when
port-forwarding).

### Ports

Router ingress forwards only to task port 80 (the runner's probes and
ax-server's task push). The agent server listens on 4096, reachable only
through the CONNECT tunnel.

### Credential provider restart

The credential provider reads its namespace policy only at startup. After
`setup` grants the atespace access to the credential namespace, it restarts
the provider Deployment (`credentials.providerDeployment`); the operator does
the same for each runtime. If RBAC denies the restart, restart it yourself:

```sh
kubectl -n ate-system rollout restart deployment/k8s-credential-provider
```

`setup --check` verifies AX connectivity, the credential Secrets, the
namespace policy and workspace access. It does not resolve `ate-secret://`
URIs through the gateway, so run one issue after provisioning before relying
on the install.

## Profiles

Profiles live under `config.provider_profiles` (or in the JSON config file).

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

`model` keeps the `provider/id` form; harnesses other than OpenCode use the
id. For a gateway, the task env carries `ANTHROPIC_BASE_URL=https://<host>`
(Claude Code) or `OPENAI_BASE_URL=https://<host>/v1` (Codex), and the gateway
injects the real credential.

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
agent-configured servers.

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

One hostname may have only one credentialed rule: config load fails when a git
host, the model host, the Multica host or an `mcp_auth` host overlaps another,
or an agent-binding credential overlaps one of its profile's. Resolve with `mcp_auth` or
`mcp_share_model_host`.
