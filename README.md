# multica-ax

A [Multica](https://github.com/multica-ai/multica) cloud runtime (`runtime_mode=cloud`)
that runs each agent turn in an [AX](https://github.com/google/ax) task on
[Agent Substrate](https://github.com/agent-substrate/substrate): a gVisor or microVM
sandbox whose egress gateway injects credentials in flight. Tasks run OpenCode, Claude
Code or Codex. An optional operator manages runtimes declaratively.

Design and security model: [`docs/architecture.md`](docs/architecture.md).

> Community project, not affiliated with Multica, Agent Substrate or AX.

## Prerequisites

- Kubernetes 1.37+.
- Agent Substrate with the `k8s.io` credential provider, the bridge's and ax-server's
  ServiceAccounts in the router's ingress allowlist, and a WorkerPool with at least one
  replica:

  ```sh
  # from a Substrate checkout
  go run ./cmd/ate-setup deploy ate-system \
    --credential-provider='{"name":"k8s.io"}' \
    --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-system/sa/atenet-client,spiffe://cluster.local/ns/ax-system/sa/ax-server,spiffe://cluster.local/ns/multica-system/sa/multica-ax
  ```

  Re-running `ate-setup` replaces the list, so keep ax-server's ID: without it no task
  starts. Operator-managed workers run as `multica-ax-<runtime>` (see below). Worker
  limits must exceed the task resources.
- AX at `775f5ad` (`AX_REF` in `.mise/tasks/kind-up`):
  `ax install --server-image <image@sha256:...>` (`make images` in that checkout).
  Actor images must match the multica-ax release. Without `ax install`, grant the
  ax-server ServiceAccount a Substrate bootstrap owner and the router allowlist entry,
  and let it reach the router (`ATENET_ROUTER_ADDR` plus the pod-identity and router CA
  certificates AX's `deploy/ax-server.yaml` projects).
- A Multica workspace ID, a user token (PAT) and the `multica` CLI.
- A digest-pinned actor image per harness: `ghcr.io/fayusohenson/multica-ax-actor-{opencode,claude-code,codex}`.

## Quick start

1. Create the namespace and env Secret (token, agent server password):

   ```sh
   kubectl create namespace multica-system
   cp deploy/env-secret.example.yaml deploy/env-secret.yaml   # fill in REPLACE_ME
   kubectl apply -f deploy/env-secret.yaml && rm deploy/env-secret.yaml
   ```

2. Install the bridge (chart values: [`deploy/README.md`](deploy/README.md)):

   ```sh
   helm install multica-ax oci://ghcr.io/fayusohenson/multica-ax-chart/multica-ax \
     --version <version> --namespace multica-system \
     --set image.digest=sha256:<digest> \
     --set config.multica.server_url=https://multica.example.com \
     --set config.multica.workspace_id=<workspace-id> \
     --set config.ax.server_endpoint=ax-server.ax-system:8080 \
     --set config.ax.atespace=<atespace> \
     --set config.ax.task_image=ghcr.io/fayusohenson/multica-ax-actor-opencode@sha256:<digest> \
     --set config.atenet.router_endpoint=https://atenet-router.ate-system.svc:8444
   ```

3. Provision and register. `setup` creates placeholder credential Secrets, grants the
   atespace access to the credential namespace, restarts the credential provider and
   registers the runtime. The example Job runs `setup --check` (read-only); remove
   `--check` and pin the image digest to provision:

   ```sh
   kubectl apply -f deploy/setup-job.example.yaml
   kubectl -n multica-system wait --for=condition=complete job/multica-ax-setup
   kubectl -n multica-system logs job/multica-ax-setup   # prints runtime_id
   kubectl -n multica-system delete job multica-ax-setup
   ```

4. Replace the placeholder Secrets (model: `multica-<profile>-model`, key `api-key`;
   git: `multica-<profile>-git-<host>`, key `token`), bind an agent and assign it an
   issue:

   ```sh
   multica agent update <agent-id> --runtime-id <runtime-id>
   kubectl -n multica-system logs deploy/multica-ax -f
   ```

## Configuration

The bridge reads env vars, then an optional JSON file (`--config`) that overrides them.
Unknown keys are rejected. `MULTICA_TOKEN`, `MULTICA_AGENT_SERVER_PASSWORD` and
`JOURNAL_POSTGRES_URL` are env-only. SIGHUP reloads profiles and bindings; other changes
need a restart.

| Variable | Default | Description |
|---|---|---|
| `MULTICA_SERVER_URL` | | Multica public https URL |
| `MULTICA_TOKEN` | | Multica user token |
| `MULTICA_WORKSPACE_ID` | | Workspace to register into |
| `MULTICA_BRIDGE_NAME` / `MULTICA_PROVIDER` | `Multica AX` / `multica_ax` | Runtime name / identity; a new identity registers a new runtime |
| `MULTICA_AGENT_SERVER_PASSWORD` | | Agent server Basic-auth password (visible inside tasks) |
| `MAX_CONCURRENCY` | `3` | Concurrent runs; size the WorkerPool to match |
| `AX_SERVER_ENDPOINT` / `AX_ATESPACE` | | ax-server gRPC `host:port` (plaintext; `https://` for TLS) / atespace for tasks |
| `AX_TASK_IMAGE` | | Digest-pinned default task image |
| `AX_TASK_MEMORY_MB` / `AX_TASK_CPU_MILLIS` | `2048` / `2000` | Task resources |
| `AX_TASK_TTL` / `AX_RUN_DEADLINE` | `168h` / `1h` | Idle task TTL / per-run deadline |
| `AX_API_TOKEN_FILE` / `AX_API_CA_FILE` | SA token / system roots | Bearer token and TLS roots for an `https://` endpoint |
| `ATENET_ROUTER_ENDPOINT` | | Router CONNECT-TLS listener URL |
| `ATENET_ROUTER_CA_FILE`, `_CLIENT_CERT_FILE`, `_CLIENT_KEY_FILE`, `_SERVER_NAME` | | Router TLS material and SNI override |
| `CREDENTIAL_NAMESPACE` | | Namespace of the credential Secrets |
| `CREDENTIAL_PROVIDER_NAMESPACE` | `ate-system` | Substrate credential provider namespace |
| `JOURNAL_BACKEND` / `JOURNAL_PATH` / `JOURNAL_POSTGRES_URL` | `sqlite` / `/var/lib/multica-ax/journal.db` / | Journal |

Profiles and bindings live in the config file:

```json
{
  "provider_profiles": {
    "default": { "harness": "opencode", "model": "anthropic/claude-sonnet-4", "model_provider": "anthropic" }
  },
  "agent_bindings": {
    "<agent-id>": { "profile": "default", "credentials": [{ "host": "api.example.com" }] }
  },
  "default_profile": "default"
}
```

A profile selects the harness and its `task_image`, the model and provider, git and MCP
hosts and their credentials, the egress preset (`developer` or `locked`) and
harness-native `agent_config`. Reference:
[`deploy/README.md#profiles`](deploy/README.md#profiles).

## Operator

```sh
helm install multica-ax-operator \
  oci://ghcr.io/fayusohenson/multica-ax-operator-chart/multica-ax-operator \
  --version <version> --namespace multica-system --create-namespace \
  --set image.digest=sha256:<digest> \
  --set defaults.bridgeImage=ghcr.io/fayusohenson/multica-ax@sha256:<digest> \
  --set defaults.taskImage=ghcr.io/fayusohenson/multica-ax-actor-opencode@sha256:<digest>
```

Edit [`config/samples/`](config/samples) (digests, hosts, token, server URL) and apply
it. The chart installs the CRDs (`crds.install=false` to opt out) and keeps them on
uninstall. `kubectl get multica -A` lists all kinds; `kubectl explain <kind>.spec`
documents every field.

| Kind | Scope | Short | Holds |
|---|---|---|---|
| `MulticaRuntimeClass` | Cluster | `mrtc` | Install settings: AX, router, tasks, worker image, journal, credential namespace |
| `MulticaRuntime` | Namespace | `mrt` | One workspace: class, server URL, token and password Secrets, visibility, adopted bindings |
| `MulticaProfile` | Namespace | `mprof` | Model, toolchain and egress settings |
| `MulticaAgentBinding` | Namespace | `mab` | An agent (`agentID` or `agentIDFrom`), its profile, agent-scoped credentials |

- A runtime renders one worker Deployment and config Secret, validated with the bridge's
  config loader; an invalid input reports `InvalidSpec` and leaves a running worker
  alone. Workers roll only when inputs change; referenced Secrets are re-read every
  minute.
- `agentBindingSelector` selects bindings to adopt (unset: none; `{}`: all in the
  namespace), along with their profiles and `defaultProfileRef`, which is required unless
  every adopted binding names one profile. Of two bindings for one agent, the older wins.
- `tokenSecretRef` names a Secret with keys `token` and, without `spec.workspaceID`,
  `workspaceID`; the workspace ID is fixed once recorded. The agent server password is a
  separate Secret and must differ from the token.
- `agentIDFrom` reads the agent ID from a ConfigMap key (default `agentID`),
  and `runtimeIDConfigMap` publishes the runtime ID under `runtimeID`, so other tools
  can wire agents to runtimes.
- Token, password and Postgres DSN Secrets are read from the runtime's namespace;
  credential Secrets from the class's `credentialNamespace` (default: the runtime's).
  Every namespace with a runtime of a class shares its credential namespace.
- The operator grants each atespace its credential namespace in the credential
  provider's policy and restarts the provider (`credentialProvider.*`, default
  `ate-system/k8s-credential-provider`). Grants outlive their runtime. If Helm or GitOps
  owns the policy ConfigMap, set `credentialProvider.managePolicy=false`: the operator
  then only checks the grant and reports the missing entry as `PolicyUnavailable`.
- The operator does not run `setup`. Per runtime, add
  `spiffe://cluster.local/ns/<ns>/sa/multica-ax-<runtime>` to the router's
  `--ingress-allowed-spiffe-ids`, and create the credential Secrets its profiles and
  bindings name.

## Operation

- A runtime is `Ready` once its worker is available and registered with the declared
  `visibility`; `status.runtimeID` reports it. Other reasons: `Pending`, `RemoteError`,
  `InvalidSpec`, `ClassUnavailable`, `SecretUnavailable`, `ProfileUnavailable`,
  `AgentUnavailable` (agent ID source missing), `AgentUnresolved` (empty),
  `AgentConflict`, `ConfigMapConflict`, `WorkerConflict` (a same-named object the
  runtime does not manage) and `PolicyUnavailable` (policy grant missing or failed, or
  provider restart failed).
- `setup --check` verifies AX, credential Secrets, the namespace policy and workspace
  access. Restart the credential provider after changing its policy.
- "Create with agent" needs the bundled `multica` CLI; a custom `task_image` must ship
  the same or newer.
- Limitations: https-only egress (no SSH git remotes); one bridge per journal; run
  history is never pruned.

## Development

```sh
mise run build                # bin/multica-ax
mise run test && mise run lint
mise run generate             # after changing api/ or RBAC markers
mise run kind-up              # kind cluster with Substrate and AX
KUBECONFIG="$PWD/.state/.kubeconfig" mise run integration
mise run kind-down
```

See [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`SECURITY.md`](SECURITY.md).

## License

Apache-2.0. See [`LICENSE`](LICENSE).
