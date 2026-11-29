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
(`internal/agentapi`) and drives the agent CLI of the runtime's harness.

## Components

| Component | Source | Role |
|---|---|---|
| Bridge | `cmd/multica-ax` | Registers its runtimes, claims tasks, drives runs, reports results. One per workspace. |
| Operator | `cmd/multica-ax-operator`, `internal/controller` | Optional. Renders bridge workers from `MulticaAX*` resources ([operator](operator.md)). |
| Task runner | `cmd/ax-runner` | PID 1 (`/usr/local/bin/ax-runner`), wrapping `github.com/google/ax/runner`: probes on `:80`, takes ax-server's task push there, supervises the agent server, forwards SIGTERM. |
| Agent server | `cmd/multica-agent-server`, `internal/agentserver` | Serves `internal/agentapi` on `:4096` behind Basic auth; owns sessions, event IDs, turns and file access. A per-harness adapter runs each turn and writes the run config into the CLI's native config. |
| Actor images | `images/base`, `images/task` | Debian with pinned toolchains, the multica CLI, gh, the runner, the agent server and every harness: `multica-ax-actor-task`, which runs the harness in `MULTICA_AGENT_HARNESS`. Custom images build on `multica-ax-actor-task`; `multica-ax-actor-base` lacks the runner and agent server. |
| Test images | `images/fixture`, `images/opencode-mock-model` | Kind suite: a scripted fixture harness, and real OpenCode with a mock model. |

Bridge packages (under `internal/`):

- `multicaclient`: the daemon protocol and Multica's vocabulary (task kinds,
  statuses, transcript types).
- `prompt`: the agent prompt text, supplements, and the squad leader's
  OUTCOME/REASON grammar.
- `identity`: daemon IDs, runtime registrations and shortened resource names
  derived from config.
- `orchestrator`: the run state machine, reconcile, cancellation, TTL reaper,
  shutdown.
- `journal`: durable run state (SQLite or Postgres).
- `ax`: AX client, error classification, task names, router dial.
- `gateway`: a task gateway's egress rule derivation.
- `egress`: AX egress rule facts: rule validation, hostnames, credential URIs.
- `kube`: credential Secret access, the credential provider's namespace
  policy and Deployment restart.
- `workerpod`: the bridge pod contract the chart and operator share.
- `agentclient`: the bridge's HTTP client for an agent server.
- `agentapi`: the neutral protocol: sessions, prompts, an SSE event stream
  with durable sequence IDs, per-run config, file access.
- `config`: env and JSON config, strictly validated at load; credential
  Secret names and the inventory of those a profile injects.
- `setup`: the one-shot `setup` command.

## Runtimes

Each profile is one Multica host, registered under a daemon ID derived from
the workspace, bridge name and profile (stable across restarts), with one
runtime per harness typed as the harness's Multica provider. Claims,
heartbeats and model lists are per runtime; the wake socket subscribes to
all. A claim runs with its runtime's profile and harness; the agent's binding
adds only credentials ([egress collisions](configuration.md#egress-collisions)).

A runtime's model list is the `endpoint/model` catalog of each profile
endpoint its harness can use ([model endpoints](configuration.md#model-endpoints)),
each entry with the harness's thinking levels:

| Harness | Provider | Thinking levels | Reaches the CLI as |
|---|---|---|---|
| OpenCode | `opencode` | low, medium, high | `#variant` of the model, set with the model every turn |
| Claude Code | `claude` | low to max | `--effort` |
| Codex | `codex` | minimal to xhigh | `model_reasoning_effort` in `config.toml` |

Codex adds the `priority` (Fast) and `default` (Standard) service tiers
(`service_tier`). An unknown level (OpenCode takes any well-formed variant)
or tier is dropped with a notice.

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
   then the Task (suspended) with the profile's image, resources and env.
   The gateway carries a rule for every endpoint of the profile, so a model
   switch keeps the task.
   The env names the harness (`MULTICA_AGENT_HARNESS`) and the credentialed
   git hosts (`MULTICA_GIT_AUTH`), which get a placeholder header the gateway
   replaces. Later runs resume the task, returning once
   ax-server has pushed it to the runner and the agent server is up.
3. **Rotate the task token.** The run's task-scoped Multica token is written
   to a Kubernetes Secret that the gateway's Multica rule references.
4. **Converse.** The bridge tunnels plain HTTP to the agent server (port
   4096) through the router's CONNECT-TLS listener. It attaches to the
   journaled session the claim's `prior_session_id` names (unless the
   agent's model moved to another endpoint), or starts one, runs the
   idempotent [bootstrap](#workspace-bootstrap) unless the attached session's
   last one succeeded, and pins it in Multica
   (`POST /api/daemon/tasks/{id}/session`). It replaces the session's skills
   (`/v1/sessions/{id}/skills`), sets the run config
   (`PUT /v1/sessions/{id}/config`: MCP servers, `agent_config`, model
   endpoint and model, thinking level, Codex service tier), from which the
   agent server derives the CLI's model, and sends the prompt under a
   journaled prompt ID.
5. **Stream.** Events arrive over SSE; each is posted to the transcript
   before the durable cursor advances, so a restart resumes after the last
   reported event. A dropped stream (router restart or partition, worker
   loss while Substrate re-places the actor) is re-opened from the cursor
   for up to 5 minutes. Past that, once the actor crashed or lost the
   session, or after a minute in which the router cannot reach the agent
   server, the run fails with one error transcript. Multica never pushes a
   cancellation; the bridge polls the task's status.
6. **Finalize.** On the final `turn_end` the bridge reports per-model usage
   once (Multica sums every report), then completes the task, moves the
   issue to `in_review` (and `todo` or `backlog` to `in_progress` at start,
   which the server does only for its Qoder provider; only when the issue is assigned to the task's own agent and has no project workflow), clears the task token
   and suspends the task. The TTL reaper deletes idle tasks
   and their gateways, including this bridge's AX tasks the journal has no
   record of once AX shows them idle past the TTL, then prunes terminal runs older than the TTL, keeping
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

The bridge sends the repositories to `PUT /v1/sessions/{id}/workspace` and
waits for the session to go idle, polling the task's status so a cancel
aborts the clone; the agent server runs git itself, with the credential
placeholders the image entrypoint configured. An existing clone is fetched; a
failed fetch keeps it with a notice. One repository is cloned into the workspace root, several each into
`./<name>` (a shared name prefixed with the URL's owner); one with an invalid
URL or no usable name (`.git`, `.clone.*`) is skipped with a notice in the
task prompt. A failed clone fails the run; the next run clones again.

### Follow-up comments

Issue and chat runs claim supplements (follow-up comments on a running
task) while the turn streams. Harnesses take no mid-turn input, so queued
supplements go out as one more prompt at the next turn boundary, until a
turn ends with none queued. A follow-up that fails, hits the run deadline or
is cut off by a restart leaves the run completed with the earlier turn's
result; Multica replays unreceived supplements as follow-up runs.

### Run kinds

Task names derive from the workspace, bridge name, harness and the kind's
IDs, hash-shortened to 63 characters, so a task is the same whichever runtime
of one harness a claim arrives on, while agents on one issue or bridges
sharing an atespace never share one.
Each (agent, issue, harness) has its own task, so an agent rebound to another harness and back resumes its first workspace.
Labels `multica.io/kind`,
`multica.io/agent` and `multica.io/issue` (or `multica.io/doc`,
`multica.io/chat-session`, `multica.io/task`) show through the AX API (AX
has no label selector). Per-run tasks are never resumed by another run;
the TTL sweep reaps them.

| Kind | Task identity | Prompt | What is different |
|---|---|---|---|
| Issue | `multica-<runtime>-issue-<agent>-<harness>-<issue>` | Workspace context, project description and workflow, parent issue, custom statuses, requester and comment author types | The flow above |
| Wakeup | The issue's task | The handoff note sits inside the wakeup block, in place of the plain Handoff section | Otherwise an issue run |
| Chat | Per chat session (itself per agent) | The user's message | Takes supplements; no issue moves |
| Doc discussion | `multica-<runtime>-doc-<agent>-<harness>-<doc>` | The doc and discussion | Resumed like an issue; replies with `multica doc comment add` |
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
the profile's name, harness and settings (except `web_tools` and default
models, applied per run), the claim's repositories (URL and ref), the image,
resources, env (except the agent server token, which is checked against the
live task) and derived rules. A mismatch deletes the task and creates a
new one.

**Crashes mean delete and recreate.** A crashed sandbox's task is `FAILED`
(Ready reason `SandboxCrashed`); the bridge replaces it. A resume that meets
a full worker pool or a briefly unavailable ax-server is retried with backoff
for up to a minute. A new task's agent server gets up to five minutes to come
up (a cold worker may pull a large image); attaching to an existing task's
agent server is retried only briefly.

**An exited agent server is not a crash.** The task stays `WORKING` (AX
does not watch its command); the run in flight fails and the next resume
restarts the agent server. If it stays unreachable after the attach retries,
the next run suspends and resumes the task, keeping its disk.

**Cold resume keeps the session.** Only a resumed task's disk survives,
and the agent server keeps sessions, events and each harness's conversation
state there, so the journaled session ID still attaches. If the session is gone, the bridge starts a new one,
re-bootstraps it and resets the cursor.

**One protocol, many harnesses.** The bridge's state machine, journal,
egress derivation and reporting are identical for every harness; an adapter
in the task only maps a turn and a run config onto its CLI
([harness configuration](configuration.md#harnesses-and-models)):

| Harness | MCP servers | Skills | `agent_config` | Token usage from |
|---|---|---|---|---|
| OpenCode | `mcp` in `OPENCODE_CONFIG_CONTENT` | `skills` in `OPENCODE_CONFIG_CONTENT` | [`OPENCODE_CONFIG_CONTENT`](configuration.md#operator-agent-config-agent_config) | Sum of the turn's `session.step.*` and compaction events |
| Claude Code | `--mcp-config` with `--strict-mcp-config`, per turn | Linked into `~/.claude/skills` | [`--settings`](configuration.md#operator-agent-config-agent_config), per turn | The result's `modelUsage`, else `usage` |
| Codex | `mcp_servers` in `$CODEX_HOME/config.toml` | Linked into `$CODEX_HOME/skills` | Not supported | `turn.completed` |

Skills live in the session's state directory, outside the workspace, and win
a name collision with the image's baked skills (`/opt/multica/skills`). The agent server, not the harness or the bridge,
picks the turn's answer (the `turn_end` text): the last text segment, a tool
call starting a new one, unless the harness reports its own. The session's
`turn` records the latest prompt ID and, once it ended, its terminal event,
from which the bridge recovers a turn that ended unobserved.

**Agent server port.** The router's regular ingress always forwards to port
80, which the runner owns, so the agent server listens on 4096, reachable
only through the CONNECT tunnel.

**Journal first, at most once.** Intent is persisted before every external
side effect; an ambiguous outcome is resolved by reading state, never by
blind retry. An ambiguous prompt send is resent with the same ID, which the
agent server admits once; after a restart the session's turn tells whether
the journaled prompt ID landed, and it is never resent. Each bridge is its journal's single writer, so the chart
refuses `replicaCount > 1`. A heartbeat 404 or a runtime-gone hint during operation means a runtime row was
deleted: readiness degrades, and the runtime's next claim gets a 404 that
exits the bridge, so the restart registers every runtime again. On shutdown
it drains, suspends idle tasks and deregisters, so Multica marks it offline
at once rather than after about 150 seconds. A
restart has no task token, so recovery never submits a turn: a run Multica
already ended is torn down without reattaching, a streaming run is
reattached and finished, a run whose answer is journaled completes even if
its task crashed, and any other crashed run fails so Multica can retrigger it
with a fresh token. A recovered issue run completes without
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
`MulticaAXBridgeClass` (which can also [place workers](operator.md#worker-placement));
a `MulticaAXBridge` holds only its workspace connection; profiles name their
bridge. Separate status reconcilers report profiles and agent credentials, so
bridges never race on one status. A managed bridge delegates Multica-side
settings to multica-operator through one `MulticaRuntime` per profile and
harness, handled as unstructured objects so multica-operator is not a
dependency. See [Operator](operator.md).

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
- **Model credentials and harness egress.** Each endpoint's rule replaces
  the placeholder credential header the harness sends; see
  [Harnesses and models](configuration.md#harnesses-and-models) for the
  hosts each harness contacts. Endpoint URLs must be public https hosts and
  discovery dials only public addresses, so an endpoint cannot point a
  credential at the cluster. Shared credential namespaces require
  [opt-in annotations](operator.md#shared-credential-namespaces).
- **Deny-by-default egress.** Only hosts with a rule are reachable. The
  default `developer` preset adds credential-free pass-through rules for
  package registries and code hosts; that list is the exfiltration surface,
  and `locked` removes it.
- **Agent server auth.** Every agent server requires Basic auth with
  a per-task token derived from `MULTICA_AGENT_SERVER_KEY`, which never
  enters a task; see
  [Configuration](configuration.md#environment-and-config-file).
- **Router allowlist.** Any allowlisted identity may reach any actor on any
  port, and the runner takes the first task pushed to it without checking
  the sender. Another bridge could push its own task to a new actor before
  ax-server does and run it under that task's egress rules (ax-server then
  fails the task), or CONNECT to another task's agent server, guarded only
  by that task's token. Treat bridges sharing a router as one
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
