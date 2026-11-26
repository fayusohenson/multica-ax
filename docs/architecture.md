# Architecture

multica-ax is a Multica `runtime_mode=cloud` runtime. It speaks Multica's
daemon protocol on one side and AX's `ax.v1alpha1` gRPC API on the other, and
runs each agent turn in an AX task: an Agent Substrate sandbox (gVisor or
microVM) with a per-task egress gateway.

```
Multica server
  │ daemon protocol
  ▼
multica-ax bridge ──── SQLite / Postgres journal
  │ gRPC         │ CONNECT tunnel via atenet router
  ▼              ▼
ax-server        task: ax-runner (PID 1)
  │                └─ multica-agent-server
  ▼                     └─ OpenCode, Claude Code or Codex
Agent Substrate (actors, snapshots, egress gateway, atenet router)
```

The bridge never speaks a harness's own API. Every actor image runs
`multica-agent-server`, which serves one neutral protocol
(`internal/agentapi`) and drives the agent CLI the profile's `harness`
selects.

## Components

| Component | Source | Role |
|---|---|---|
| Bridge | `cmd/multica-ax` | Registers its runtimes, claims tasks, drives runs, reports results. One per workspace. |
| Operator | `cmd/multica-ax-operator`, `internal/controller` | Optional. Renders bridge workers from `MulticaAX*` resources ([operator](operator.md)). |
| Task runner | `cmd/ax-runner` | PID 1 (`/usr/local/bin/ax-runner`), wrapping `github.com/google/ax/runner`: probes on `:80`, takes ax-server's task push there, supervises the agent server, forwards SIGTERM. |
| Agent server | `cmd/multica-agent-server`, `internal/agentserver` | Serves `internal/agentapi` on `:4096` behind Basic auth; owns sessions, event IDs, turns and file access. A per-harness adapter runs each turn and writes the run config into the CLI's native config. |
| Actor images | `images/base`, `images/<harness>` | Debian with pinned toolchains, the multica CLI, gh, the runner, the agent server and one harness: `multica-ax-actor-opencode`, `-claude-code`, `-codex`. Custom images build on `multica-ax-actor-base`. |
| Test images | `images/fixture`, `images/opencode-mock-model` | Kind suite: a scripted fixture harness, and real OpenCode with a mock model. |

Bridge packages (under `internal/`):

- `multicaclient`: the daemon protocol (register, heartbeat, claim,
  start/messages/complete/fail, issue updates).
- `orchestrator`: the run state machine (claim, hydrate, ensure the task,
  prompt, stream, submit, finalize), reconcile, cancellation, TTL reaper,
  shutdown.
- `journal`: durable run state (SQLite or Postgres).
- `ax`: AX client, error classification, gateway rule derivation, AX naming
  and gateway validation, router dial.
- `kube`: Secrets (credentials, task tokens), the credential provider's
  namespace policy, task env projection.
- `provider`, `provider/agentclient`: the session abstraction the
  orchestrator drives, over `agentapi`.
- `agentapi`: the neutral protocol: sessions, prompts, an SSE event stream
  with durable sequence IDs, per-run config, file access.
- `config`: env and JSON config, strictly validated at load.
- `setup`: the one-shot `setup` command (placeholder Secrets, namespace
  policy, registration, `--check`).

## Runtimes

The bridge registers one runtime per profile, typed as the harness's
Multica provider (so Multica shows its model, thinking-level and
service-tier pickers). Multica keys runtimes on (workspace, daemon ID,
provider), so each gets a daemon ID derived from the workspace, bridge name
and profile, stable across restarts. Claims, heartbeats and model lists are
per runtime: each claim round polls every runtime, and the wake socket
subscribes to all. A claim runs with its runtime's profile; the agent's
binding adds only credentials for that agent's tasks (see
[Egress collisions](configuration.md#egress-collisions) for a host both
authenticate).

A model list offers the profile's model (default) and every model it can
route, with the harness's thinking levels:

| Harness | Provider | Thinking levels | Reaches the CLI as |
|---|---|---|---|
| OpenCode | `opencode` | low, medium, high | `#variant` of a new session's model (ignored without a model) |
| Claude Code | `claude` | low to max | `--effort` |
| Codex | `codex` | minimal to xhigh | `model_reasoning_effort` in `config.toml` |

Codex adds the `priority` (Fast) and `default` (Standard) service tiers,
as `service_tier`. OpenCode applies a level at session creation, so a change
reaches the next new session. A level outside the list (OpenCode takes any
well-formed variant) or a malformed tier is dropped with a notice, and the
harness default applies.

## Data flow of one issue run

1. **Claim.** `ClaimLoop` long-polls Multica with the
   [capabilities](#capabilities) below and journals a claimed task before
   any side effect. The start echoes the claim's `runtime_id` and
   `dispatched_at`, so it is replay-safe and a stale claim (409) is skipped.
   Wake hints over a WebSocket (`/api/daemon/ws`: new task, supplement,
   runtime gone) trigger claims at once; polling remains the correctness
   path, every 30s while the socket is up, else 3s.
2. **Ensure the task.** The bridge names the task ([run
   kinds](#run-kinds)), creates its Gateway from the profile's derived rules,
   then the Task (suspended) with the profile's image (`task_image`, else
   `ax.task_image`), resources and env. The env names the harness
   (`MULTICA_AGENT_HARNESS`), its model route and the credentialed git hosts
   (`MULTICA_GIT_AUTH`), for which the entrypoint sets a placeholder header
   the gateway replaces. Later runs resume the task, returning once
   ax-server has pushed it to the runner and the agent server is up.
3. **Rotate the task token.** The run's task-scoped Multica token is written
   to a Kubernetes Secret that the gateway's Multica rule references.
4. **Converse.** The bridge tunnels plain HTTP to the agent server (port
   4096) through the router's CONNECT-TLS listener. It attaches to the
   journaled session the claim's `prior_session_id` names, or starts one,
   re-runs the idempotent [bootstrap](#workspace-bootstrap) and pins it in
   Multica (`POST /api/daemon/tasks/{id}/session`, reported again on
   completion). It sets the run config (`PUT /v1/sessions/{id}/config`: the
   agent's MCP servers and skills, `agent_config`, thinking level, Codex
   service tier) and sends the prompt, with the model in the harness's form.
5. **Stream.** Events arrive over SSE; each is posted to the transcript
   before the durable cursor advances, so a restart resumes after the last
   reported event. A dropped stream (router restart or partition, worker
   loss while Substrate re-places the actor) is re-opened from the cursor
   for up to 5 minutes. Past that, once the actor crashed or lost the
   session, or after a minute in which the router cannot reach the agent
   server, the run fails with one error transcript. Multica never pushes a
   cancellation; the bridge polls the task's status.
6. **Finalize.** On the final `turn_end` the bridge reports per-model usage
   (journaled with each terminal event) once, since Multica sums every
   report, then completes the task, moves the issue to `in_review`, clears
   the task token and suspends the task. The bridge makes the issue moves
   (also `todo` or `backlog` to `in_progress` at start) because the server
   does so only for its Qoder provider. The TTL reaper deletes idle tasks
   and their gateways, then prunes terminal runs older than the TTL, keeping
   each live task's latest ready run.

### Capabilities

Sent as `X-Client-Capabilities` on every claim request. Unsupported claim
fields: [Limitations](operations.md#limitations).

| Value | What it changes |
|---|---|
| `coalesced-comments-v1` | Follow-ups arrive as `coalesced_comments`, not folded into the trigger comment |
| `skill-bundles-v1` | Skills arrive as `skill_refs` the bridge resolves |
| `source_context_quick_create_v1` | Quick-create carries its source context |
| `doc-comment-v1` | Doc discussions are dispatched, not failed at claim |
| `joined-wakeups-v1` | Wakeups fired while a run waited arrive as `wakeup_joined` and join its prompt |

### Workspace bootstrap

An existing clone is fetched. One repository is cloned into the workspace
root, several each into `./<name>` (a shared name prefixed with the URL's
owner); one with an invalid URL or no name is skipped with a notice.

### Follow-up comments

Issue and chat runs negotiate supplements (follow-up comments on a running
task) at start and claim them while the turn streams and at its end.
Harnesses take no mid-turn input, so queued supplements go out as one more
prompt at the next turn boundary of the same session, until a turn ends
with none queued. A follow-up that is undeliverable, fails, hits the run
deadline or is cut off by a restart leaves the run completed with the
earlier turn's result. Unreceived supplements need no journaling: Multica
itself fails pending ones when the task ends and replays them as follow-up
runs.

### Run kinds

Task names derive from the bridge's identity (workspace, bridge name) and
the kind's IDs, hash-shortened to 63 characters: a task keeps its identity
whichever runtime a claim arrives on, and agents on one issue or runtimes
sharing an atespace never share one. Labels `multica.io/kind`,
`multica.io/agent` and `multica.io/issue` (or `multica.io/doc`,
`multica.io/chat-session`, `multica.io/task`) show through the AX API (AX
has no label selector). Per-run tasks are never resumed by another run;
the TTL sweep reaps them.

| Kind | Task identity | Prompt | What is different |
|---|---|---|---|
| Issue | `multica-<runtime>-issue-<agent>-<issue>` | Workspace context, project description and workflow, parent issue, custom statuses, requester and comment author types | The flow above |
| Wakeup | The issue's task | The handoff note sits inside the wakeup block, in place of the plain Handoff section | Otherwise an issue run |
| Chat | Per chat session (itself per agent) | The user's message | Takes supplements; no issue moves |
| Doc discussion | `multica-<runtime>-doc-<agent>-<doc>` | The doc and discussion | Resumed like an issue; replies with `multica doc comment add` |
| Quick-create ("Create with agent") | Per run | Prefixed with the per-run env (the task env is fixed) | No issue: the agent runs one `multica issue create`, linked to the run by its origin stamp |
| Run-only autopilot | Per run | Instructions and trigger payload | No issue; the prompt guards against issue commands unless the instructions ask |
| Squad | Per run | The issue, for the leader to coordinate | The bridge posts the leader's delegation comment and records its evaluation |

## Key design decisions

**AX as the only control plane.** The bridge never calls Substrate's ateapi.
ax-server owns task and gateway state and creates the atespace on the first
task, so setup needs no Substrate access. AX's generated `v1alpha1` types
are used directly, and AX API changes stay inside `internal/ax`.

**One gateway per task.** AX copies a gateway's rules into a task at
creation, and `UpdateGateway` has no version precondition, so with a shared
gateway one claim's update could land in another task's snapshot and leak
its token reference. A per-task gateway has one writer and dies with its
task.

**Fingerprinted task specs.** Rules are fixed at creation, so a profile
change reaches an entity only through a new task. The journal fingerprints
the profile's name and settings (except `web_tools`, which reaches the
harness per run), the claim's repositories (URL and ref), the image,
resources, env and derived rules. A mismatch, such as a changed repository or
ref, deletes the task and creates a new one.

**Crashes mean delete and recreate.** A crashed sandbox's task is `FAILED`
(Ready reason `SandboxCrashed`); the bridge replaces it. A resume that meets
a full worker pool or a briefly unavailable ax-server is retried with backoff
for up to a minute. A new task's agent server gets up to five minutes to come
up (a cold worker may pull a large image); attaching to an existing task's
agent server is retried only briefly.

**An exited agent server is not a crash.** Substrate reports a crash only
when the whole sandbox dies, and AX does not watch the task's command, so
the task stays `WORKING`. The runner keeps the sandbox up, the run in
flight fails, and its suspend lets the next resume restart the agent
server. If the task is still `WORKING` and the agent server stays
unreachable after the attach retries, the next run suspends and resumes it,
keeping its disk.

**Cold resume keeps the session.** A resumed task boots a fresh process
tree; only its disk survives, and the agent server keeps sessions, events
and each harness's conversation state there, so the journaled session ID
still attaches. If the session is gone, the bridge starts a new one,
re-bootstraps it and resets the cursor.

**One protocol, many harnesses.** The bridge's state machine, journal,
egress derivation and reporting are identical for every harness; an adapter
in the task only maps a turn and a run config onto its CLI
([harness configuration](configuration.md#harness-harness-task_image)):

| Harness | MCP servers | Skills | `agent_config` | Token usage from |
|---|---|---|---|---|
| OpenCode | `mcp` in `OPENCODE_CONFIG_CONTENT` | `skills` in `OPENCODE_CONFIG_CONTENT` | [`OPENCODE_CONFIG_CONTENT`](configuration.md#operator-agent-config-agent_config) | Sum of the turn's `session.step.*` and compaction events |
| Claude Code | `--mcp-config` with `--strict-mcp-config`, per turn | Linked into `~/.claude/skills` | [`--settings`](configuration.md#operator-agent-config-agent_config), per turn | The result's `modelUsage`, else `usage` |
| Codex | `mcp_servers` in `$CODEX_HOME/config.toml` | Linked into `$CODEX_HOME/skills` | Not supported | `turn.completed` |

Per-run skills win a name collision with the image's baked skills
(`/opt/multica/skills`). The agent server, not the harness or the bridge,
picks the turn's answer (the `turn_end` text and the history's assistant
message): the last text segment, a tool call starting a new one, unless the
harness reports its own.

**Agent server port.** The router's regular ingress always forwards to port
80, which the runner owns, so the agent server listens on 4096, reachable
only through the CONNECT tunnel.

**Journal first, at most once.** Intent is persisted before every external
side effect; an ambiguous outcome is resolved by reading state, never by
blind retry. Each bridge is its journal's single writer, so the chart
refuses `replicaCount > 1`. On start the bridge registers its runtimes, then
heartbeats and recovers journaled runs in the background while claiming. A
heartbeat 404 or a runtime-gone hint during operation means a runtime row was
deleted: readiness degrades until a restart registers it again. On shutdown
it drains, suspends idle tasks and deregisters, so Multica marks it offline
at once, not after Multica's runtime stale threshold of about 150 seconds. A
restart has no task token, so recovery never submits a turn: a run Multica
already ended is torn down without reattaching, a streaming run is
reattached and finished, and a run whose task crashed fails so Multica can
retrigger it with a fresh token. A recovered issue run completes without
the move to `in_review`, which needs the lost token, and posts a notice
saying so.

**Fail at load, not at claim.** Profiles, extra gateway rules (strict
protojson, checked against AX's documented rejection list), host
collisions, image digest pinning and the `agent_config` size cap are
validated at config load, so a bad config never reaches a claim. AX naming
rules and the task spec size limit depend on the claim, so they are checked
when the task is created.

**Operator as a controller of workers.** The operator holds no run state
and renders the config the manual path uses, validated by the bridge's
`config.Load`. Install settings live once in a cluster-scoped
`MulticaAXBridgeClass`; a `MulticaAXBridge` holds only its workspace
connection and profiles. Separate status reconcilers report each profile's
bridges and apply each agent's credentials, so bridges never race on one
status. A managed bridge delegates Multica-side settings to
multica-operator through one `MulticaRuntime` per profile (matched by daemon
ID and provider, runtime IDs read from status), handled as unstructured
objects so multica-operator is not a dependency. See
[Operator](operator.md).

## Security model

- **No credentials in the sandbox.** Git PATs, model keys, MCP credentials
  and the task-scoped Multica token live in Kubernetes Secrets; the gateway
  injects them in flight through
  `ate-secret://k8s.io/default/<namespace>/<secret>/<key>` rules (`default`
  is the provider's locator segment). The task sees only placeholders, so a
  prompt-injected agent can make only the requests its rules allow and never
  sees the values. MCP credentials in Multica's agent config (inline
  headers, local server env) are stripped; declare them as profile or agent
  egress credentials.
- **Model credentials and harness egress.** The model rule replaces the
  credential header each harness sends with a placeholder; see
  [Harness](configuration.md#harness-harness-task_image) for the hosts each
  harness contacts.
- **Deny-by-default egress.** Only hosts with a rule are reachable. The
  default `developer` preset adds credential-free pass-through rules for
  package registries and code hosts; that list is the exfiltration surface,
  and `locked` removes it.
- **Agent server auth.** Every agent server requires Basic auth with
  `MULTICA_AGENT_SERVER_PASSWORD`; the bridge refuses to start without it.
  The password is visible inside tasks; see
  [Configuration](configuration.md#environment-and-config-file).
- **Router allowlist.** Any allowlisted identity may reach any actor on any
  port, and the runner takes the first task pushed to it without checking
  the sender. Another bridge could push its own task to a new actor before
  ax-server does and run it under that task's egress rules (ax-server then
  fails the task), or CONNECT to another task's agent server, guarded only
  by `MULTICA_AGENT_SERVER_PASSWORD`. Treat bridges sharing a router as one
  trust domain and allowlist only them, ax-server and `atenet-client`.
- **Debug shells.** Off by default; see
  [Debug shell](configuration.md#debug-shell-debug).
- **Transport.** The router tunnel is always TLS, mTLS through projected
  pod certificates by default. ax-server serves unauthenticated plaintext
  gRPC behind its NetworkPolicy, so the bridge dials it in plaintext unless
  the endpoint is `https://`. Multica must be https (`http://` only on
  loopback, for development); tasks reach it through an https gateway rule
  on the URL's port. `tls-guard` blocks other weakened TLS in CI.
- **Least-privilege RBAC.** The chart's Secrets Role lives only in the
  credential namespace: the bridge can get, create, update and delete Secrets
  there but not list them, so it reaches only Secrets whose names it derives.
  In the credential provider's namespace, get and update on the policy
  ConfigMap and get and patch on the provider Deployment are name-scoped;
  ConfigMap create is not, because RBAC cannot scope create to a name. It
  has no pod exec and no cluster-wide roles.
- **Supply chain.** Base images are digest-pinned, every downloaded binary
  is checksum-verified, and builds are pure Go with `CGO_ENABLED=0`.

## Known limitations

See [Limitations](operations.md#limitations).
