# Operations

Running a bridge: health and metrics, troubleshooting and known limitations.

## Health and metrics

The bridge serves `/healthz`, `/readyz` and `/metrics` on port 8085. `/readyz` fails
while the journal is unreachable or the last Multica heartbeat is missing or older than
60 seconds. `/metrics` is unauthenticated; `networkPolicy.enabled` in the chart
restricts ingress to it. The bridge exports:

| Metric | Type | Meaning |
|---|---|---|
| `multica_runs_total{state}` | counter | Runs that reached a terminal state (`done`, `failed`, `cancelled`) |
| `multica_runs_in_flight` | gauge | Runs currently executing (one per occupied concurrency slot) |
| `multica_claim_to_actor_seconds` | histogram | From a claimed task until its actor is ready |
| `multica_actor_resume_seconds` | histogram | Resuming an existing or crashed actor |
| `multica_sse_event_lag_seconds` | histogram | Between a provider event's timestamp and its processing |
| `multica_transcript_post_failures_total` | counter | Transcript posts that exhausted their retry budget |
| `multica_reconcile_total{result}` | counter | Reconciled runs by result (`ok`, `error`) |

The operator serves metrics on `metricsBindAddress` (default `:8080`, `"0"` disables
it) and `/healthz` and `/readyz` on `healthProbeBindAddress` (default `:8081`).

## Troubleshooting

The credential provider reads its namespace policy only at startup. After
`setup` grants the atespace access to the credential namespace, it restarts
the provider Deployment (`credentials.providerDeployment`); the operator does
the same for each bridge. If RBAC denies the restart, restart it yourself:

```sh
kubectl -n ate-system rollout restart deployment/k8s-credential-provider
```

`setup --check` verifies AX connectivity, the credential Secrets, the
namespace policy and workspace access. It does not resolve `ate-secret://`
URIs through the gateway, so run one issue after provisioning before relying
on the install.

## Limitations

- https-only egress (no SSH git remotes).
- One bridge per journal.
- Plugin hook tools, remote MCP connections and the agent's custom env and CLI
  arguments are ignored with a notice to the agent, as is a service tier outside
  Codex.
- A follow-up comment on a running task reaches the agent at its next turn boundary,
  not mid-turn.
- A Postgres failover can release the journal's advisory lock until the
  bridge restarts.
- A resume blocks for up to about 15 seconds while the runner takes the push,
  and the agent server then needs a moment to accept connections. The
  bridge's dial retries cover this.
- The AX API is pre-stable. `github.com/google/ax` is pinned to a commit and
  bumped deliberately; `.mise/tasks/kind-up` follows go.mod.
- Only the latest session of a task resumes: a rerun whose
  `prior_session_id` names an older one starts a new conversation.
- The bridge refuses a journal written by an earlier release; start it with
  an empty journal.

A worker that restart-loops shows up on the bridge's `Ready` condition as
`worker container restart-looping (exit N): <message>: <error>`, so a startup
failure is visible without reading pod logs.

`kubectl scale --replicas=0` on a bridge's worker Deployment pauses the
bridge: the operator sets replicas only on create and clamps values above 1.
Recreating the Deployment (placement move, manual delete) restores 1 replica.
