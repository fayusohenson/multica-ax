# Architecture

multica-ax is a Multica `runtime_mode=cloud` runtime. It speaks Multica's daemon
protocol on one side and AX's `ax.v1alpha1` gRPC API on the other, and runs
each agent turn in an AX task: an Agent Substrate sandbox (gVisor or microVM)
with a per-task egress gateway.

```
Multica server ──daemon protocol──▶ multica-ax bridge ──gRPC──▶ ax-server ──▶ Agent Substrate
                                        │   ▲                                   (actors, snapshots,
                                        │   └── SQLite / Postgres journal        egress gateway,
                                        │                                        atenet router)
                                        └──CONNECT tunnel via atenet router──▶ task: ax-runner (PID 1)
                                                                                     └─ multica-agent-server
                                                                                          └─ OpenCode, Claude Code or Codex
```

The bridge never speaks a harness's own API. Every actor image runs
`multica-agent-server`, which serves one neutral protocol (`internal/agentapi`)
and drives the agent CLI the profile's `harness` selects.

## Components

| Component | Source | Role |
|---|---|---|
| Bridge | `cmd/multica-ax` | Registers the runtime, claims tasks, drives runs, reports results. One instance per workspace. |
| Operator | `cmd/multica-ax-operator`, `internal/controller` | Optional. Renders one bridge Deployment plus its config Secret per `MulticaRuntime`, from its cluster-scoped `MulticaRuntimeClass` and the `MulticaAgentBinding`s and `MulticaProfile`s it adopts. |
| Task runner | `cmd/ax-runner` | PID 1 in every actor image (`/usr/local/bin/ax-runner`). Wraps `github.com/google/ax/runner`: probes on `:80`, takes the task ax-server pushes there, supervises the agent server, forwards SIGTERM. |
| Agent server | `cmd/multica-agent-server`, `internal/agentserver` | Serves `internal/agentapi` on `:4096` behind Basic auth. Owns sessions, event IDs, turn lifecycle and file access; a per-harness adapter runs each turn and writes the run config into the CLI's native config. |
| Actor images | `images/base`, `images/<harness>` | Debian base with pinned toolchains, the multica CLI and gh, plus one harness, the agent server and the runner: `multica-ax-actor-opencode`, `-claude-code`, `-codex`. Build custom harness images from `multica-ax-actor-base`. |
| Test images | `images/fixture`, `images/opencode-mock-model` | The agent server with a scripted fixture harness, and the real OpenCode with a mock model, both for the kind suite. |

Bridge packages:

- `internal/multicaclient`: the daemon protocol (register, heartbeat, claim,
  start/messages/complete/fail, issue updates).
- `internal/orchestrator`: the run state machine (claim, hydrate, ensure the
  task, prompt, stream, submit, finalize), plus reconcile, cancellation, the
  TTL reaper and shutdown.
- `internal/journal`: durable run state (SQLite or Postgres).
- `internal/ax`: the AX client, error classification, gateway rule
  derivation, AX's naming and gateway validation rules, and the CONNECT-tunnel
  router dial.
- `internal/kube`: Kubernetes Secrets (credentials and task tokens), the
  credential provider's namespace policy, and task env projection.
- `internal/provider`, `internal/provider/agentclient`: the session
  abstraction the orchestrator drives, implemented over `internal/agentapi`.
- `internal/agentapi`: the neutral wire protocol: sessions, prompts, an SSE
  event stream with durable sequence IDs, per-run config and file access.
- `internal/config`: env and JSON config with strict, load-time validation.
- `internal/setup`: the one-shot `setup` command (placeholder Secrets,
  namespace policy, registration, `--check`).

## Data flow of one issue run

1. **Claim.** `ClaimLoop` long-polls Multica. A claimed task is journaled
   before any side effect.
2. **Ensure the task.** Each (agent, issue) pair and each chat session (itself
   per agent) maps to one long-lived AX task, named deterministically from the
   runtime's identity (workspace, bridge name, provider) and those IDs
   (`multica-<runtime>-issue-<agent>-<issue>`, hash-shortened to 63
   characters), so agents on one issue and runtimes sharing an atespace never
   share a task. Tasks carry `multica.io/kind`, `multica.io/agent` and
   `multica.io/issue` (or `multica.io/chat-session`, `multica.io/task`)
   labels on the Task (visible through the AX API; AX has no label
   selector).
   Squad and quick-create runs get one task per
   run, never resumed by another run and reaped by the TTL sweep. The bridge
   derives the gateway rules from the profile, creates the per-task Gateway,
   then creates the Task (suspended) with the profile's image (`task_image`,
   else `ax.task_image`), resources and env.
   The env names the harness (`MULTICA_AGENT_HARNESS`), its model route and
   the credentialed git hosts (`MULTICA_GIT_AUTH`), for which the entrypoint
   sets a placeholder header the gateway replaces.
   On later turns it resumes the existing task. A resume returns once
   ax-server has pushed the task through the router to the runner and the
   runner has started the agent server.
3. **Rotate the task token.** The run's task-scoped Multica token is written
   to a Kubernetes Secret that the gateway's Multica rule references.
4. **Converse.** The bridge dials the atenet router's CONNECT-TLS listener and
   tunnels plain HTTP to the agent server on port 4096. It attaches to the
   journaled session when the claim's `prior_session_id` names it, else starts
   a new one on the kept task and re-runs the idempotent bootstrap (a fetch in
   an existing clone), pins it in Multica
   (`POST /api/daemon/tasks/{id}/session`) and reports it again on completion,
   applies the run config (`PUT /v1/sessions/{id}/config`: the agent's MCP
   servers, skill directories and the profile's `agent_config`), and sends
   the prompt with the model in the harness's form.
5. **Stream.** Events stream over SSE. Each transcript post happens before the
   durable cursor advances, so a restart resumes after the last reported
   event. A dropped stream (router restart or partition, worker loss while
   Substrate re-places the actor) is re-opened from the cursor for up to 5
   minutes; past that, or once the actor crashed or lost the session, the run
   fails with one error transcript. A router that cannot reach a running
   task's agent server for a minute means it exited, and fails the run sooner.
6. **Finalize.** On `turn_end` the bridge completes the Multica task, moves the
   issue to `in_review`, clears the task token, and suspends the task. The
   TTL reaper deletes idle tasks and their gateways.

A quick-create run ("Create with agent") has no issue: the agent runs one
`multica issue create`, with its per-run env as a prompt prefix since the task
env is fixed, and Multica links the issue to the run by its origin stamp.

## Key design decisions

**AX as the only control plane.** The bridge calls only AX's API. It never
talks to Substrate's ateapi. ax-server owns task and gateway state and creates
the atespace on the first task, so setup needs no Substrate access. AX's
generated `v1alpha1` types are used directly, with no mirror types, and AX API
changes stay inside `internal/ax`.

**One gateway per task.** AX copies a gateway's rules into a task at creation
and `UpdateGateway` has no version precondition. A gateway shared between
tasks would race: one claim's update could land in another task's snapshot
and leak that task's token reference. Per-task gateways have one writer and
are deleted with the task.

**Fingerprinted task specs.** Rules are fixed when a task is created, so a
profile change can only reach an entity through a new task. The journal
stores a fingerprint of the profile, image, resources, env and derived rules. A
mismatch deletes the task and creates a new one.

**Crashes mean delete and recreate.** A task whose sandbox crashed is
`FAILED` with Ready reason `SandboxCrashed`. The bridge deletes it and
creates a new one. A full worker pool, an unavailable ax-server or a runner
that did not take the push in time is retried with backoff for up to a minute.

**An exited agent server is not a crash.** Substrate reports a crash only
when the whole sandbox dies, and AX does not watch the task's command, so an
agent server that exits leaves its task `WORKING`. The runner keeps the
sandbox up, the run in flight fails and its suspend lets the next resume
restart the agent server. If the task is still `WORKING` and its agent server
stays unreachable after the attach retries, the next run suspends and resumes
it, keeping its disk.

**Cold resume keeps the session.** A resumed task boots a fresh process tree,
and only the task's disk survives. The agent server stores sessions, events
and each harness's conversation state there, so attaching by the journaled
session ID works after resume. If the session
is gone, the bridge starts a new session, re-bootstraps it and resets the
cursor.

**One protocol, many harnesses.** Harness differences stay inside the task.
The bridge's run state machine, journal, egress derivation and reporting are
identical for every harness; a harness adapter only maps a turn and a run
config onto its CLI:

| Harness | MCP servers | Skills | `agent_config` |
|---|---|---|---|
| OpenCode | `mcp` in `OPENCODE_CONFIG_CONTENT` | `skills` in `OPENCODE_CONFIG_CONTENT` | Top-level keys in `OPENCODE_CONFIG_CONTENT` (`mcp`, `skills` reserved) |
| Claude Code | `--mcp-config` with `--strict-mcp-config`, per turn | Linked into `~/.claude/skills` | `--settings`, per turn |
| Codex | `mcp_servers` in `$CODEX_HOME/config.toml` | Linked into `$CODEX_HOME/skills` | Not supported |

The OpenCode harness supervises one loopback `opencode serve` child and passes
its config in `OPENCODE_CONFIG_CONTENT`, above a repository's `opencode.json`,
restarting the child between turns when it changes. A repository can add MCP
servers and skills but not override the bridge's. The default permission is
`{"*": "allow", "question": "deny", "websearch": "deny"}` (which `agent_config` may override); a
permission ask fails the turn, since nobody can answer it. The Codex harness gives each workdir its own `CODEX_HOME`
under the agent server's state directory, with a harness-owned provider in
`config.toml` (`supports_websockets = false`, bounded retries) whose
`base_url` is `OPENAI_BASE_URL` and whose key is `CODEX_API_KEY`, so no user
config leaks in.

Per-run skills win a name collision with the image's baked skills
(`/opt/multica/skills`).

**Agent server port.** The router's regular ingress always forwards to actor
port 80, which the runner owns for its probes and ax-server's task push. The
agent server therefore listens on 4096 and is reachable only through the
CONNECT tunnel.

**Journal first, at most once.** Intent is persisted before every external
side effect. An ambiguous outcome is resolved by reading state, never by
retrying blindly. Each bridge is the single writer of its journal, which is
why the chart refuses `replicaCount > 1`. On start the bridge heartbeats, then
recovers journaled runs in the background while it claims new work. A restart
has no task token, so recovery never submits a turn: a run Multica already
ended is torn down without reattaching, a streaming run is reattached and
finished, and a run whose task crashed meanwhile fails so Multica can trigger
it again with a fresh token.

**Fail at load, not at claim.** Profiles, extra gateway rules (parsed strictly
with protojson and checked against AX's documented rejection list), host
collisions, naming rules and the task spec size limit are all validated when
config loads. A bad config never reaches a claim.

**Operator as a controller of workers.** The operator holds no run state; its
only Multica calls read and set the visibility of the runtime its worker
registered. It renders the config the manual path uses, validated by the
bridge's `config.Load`, and reports input errors without touching a running
worker. Install settings live once in a cluster-scoped `MulticaRuntimeClass`;
a `MulticaRuntime` holds only the workspace binding. Separate status
reconcilers report each profile's and binding's adopters, so runtimes never
race to write one status.

## Security model

- **No credentials in the sandbox.** Git PATs, model keys, MCP credentials
  and the task-scoped Multica token live in Kubernetes Secrets. The egress
  gateway injects them in flight through `ate-secret://k8s.io/<ns>/<name>/<key>`
  rules. The task sees placeholders only, so a prompt-injected agent can make
  only the requests its rules allow, and never sees the values.
- **Model credentials per harness.** The model rule replaces the provider's
  credential header. OpenCode uses the family default (`x-api-key` for
  Anthropic, `Authorization: Bearer` otherwise) and gets custom gateways as
  `https://<host>/v1` through `OPENCODE_CONFIG_CONTENT`. Claude Code sends
  `x-api-key` to Anthropic; for a gateway the task gets `ANTHROPIC_BASE_URL`
  and a placeholder `ANTHROPIC_AUTH_TOKEN`, so it sends a bearer token the
  gateway replaces. Codex always sends `Authorization: Bearer` with the
  placeholder `CODEX_API_KEY`, to `OPENAI_BASE_URL` for a gateway.
- **Harness egress.** Each harness contacts only its model host, so `locked`
  needs no harness rule; see [Harness](../deploy/README.md#harness-harness-task_image).
- **Deny-by-default egress.** Only hosts with a rule are reachable. The
  default `developer` network profile adds pass-through rules (no
  credentials) for package registries and code hosts. That list is the
  exfiltration surface. `locked` removes it.
- **Agent server auth.** Every harness's agent server requires Basic auth with
  `MULTICA_AGENT_SERVER_PASSWORD`. The bridge refuses to start without it. The
  password is in the task's `spec.env`, which `ax get task` shows in plain
  text, so scope it to one deployment and rotate it deliberately.
- **Router allowlist.** Any allowlisted identity may reach any actor on any
  port, and the runner takes the first task pushed to it without checking the
  sender. Another runtime's bridge could push its own task to a new actor
  before ax-server does and run it under that task's egress rules (ax-server
  then fails the task), or CONNECT to another task's agent server, guarded
  only by `MULTICA_AGENT_SERVER_PASSWORD`. Treat all bridges sharing a router
  as one trust domain and allowlist only them, ax-server and `atenet-client`.
- **Debug shells.** A profile's `debug` sets `spec.debug`, so cluster admins
  with `ax ssh` access can open a shell in its tasks. Off by default.
- **Transport.** The router tunnel is always TLS, with mTLS through projected
  pod certificates by default. ax-server serves unauthenticated plaintext
  gRPC and relies on its NetworkPolicy, so the bridge dials it in plaintext
  unless the endpoint is `https://`. The Multica server
  must be https (plain `http://` only on loopback, for local development);
  tasks reach it through an https gateway rule on the URL's port. `tls-guard`
  blocks other weakened TLS in CI.
- **Least-privilege RBAC.** The bridge can get, create, update and delete
  Secrets in its own namespace and the credential namespace, but not list
  them, so it can only reach Secrets whose names it derives. Its access to
  the credential provider's policy ConfigMap and Deployment is name-scoped.
  It has no pod exec and no cluster-wide roles.
- **Supply chain.** Base images are digest-pinned, every downloaded binary is
  checksum-verified, and builds are pure Go with `CGO_ENABLED=0`.

## Known limitations

- A Postgres failover can release the journal's advisory lock until the
  bridge restarts.
- A resume blocks for up to about 15 seconds while the runner takes the push,
  and the agent server then needs a moment to accept connections. The
  bridge's dial retries cover this.
- The AX API is pre-stable. `github.com/google/ax` is pinned to a commit and
  bumped deliberately, together with `AX_REF` in `.mise/tasks/kind-up`.
- Only the latest session of a task resumes: a rerun whose
  `prior_session_id` names an older one starts a new conversation. Issue
  tasks from v0.3.0 and earlier were shared by all agents on an issue; they
  are left idle and reaped by the TTL sweep, and each agent's first run after
  the upgrade clones a fresh workspace. Those versions never reported
  sessions, so the first chat turn after the upgrade starts a new
  conversation.
