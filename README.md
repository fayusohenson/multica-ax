# multica-substrate

A standalone bridge that gives [Multica](https://github.com/multica-ai/multica) a
cloud runtime backed by [Agent Substrate](https://github.com/agent-substrate/substrate).
The bridge registers a `runtime_mode=cloud` runtime over Multica's daemon protocol. A
workspace registers the runtime like any other runtime and binds agents to it. Assigned
issues, chat turns, and squad-leader turns then run in Substrate sandbox actors on the
operator's Kubernetes cluster. Multica drives progress and result reporting.

The bridge claims tasks, runs an agent server inside each actor, and reports transcripts,
comments, and results back with crash recovery and at-most-once semantics. It replaces a
proprietary managed execution API with gVisor/microVM sandbox actors, suspend/resume
snapshotting, and egress-gateway credential injection. The agent server is provider-based;
OpenCode V2 is the current provider.

> **Non-affiliation.** This is a community project. It is not affiliated with, endorsed
> by, or sponsored by Multica or Agent Substrate. "Multica" and "Agent Substrate" are the
> names of their respective projects and are used only to describe compatibility.

## Five-minute path

Prerequisites: a Kubernetes cluster (step 1 installs Substrate), a Multica workspace with
a Multica user token and workspace ID, and an actor image published by digest.

1. **Install Substrate** (cluster-admin; see the
   [Substrate quickstart](https://github.com/agent-substrate/substrate)). Run this from the
   Substrate checkout. The egress gateway must run with the `k8s.io` credential provider.
   The bridge's ServiceAccount must be in the router ingress allowlist:

   ```sh
   go run ./cmd/ate-setup deploy ate-system \
     --credential-provider='{"name":"k8s.io"}' \
     --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-system/sa/atenet-client,spiffe://cluster.local/ns/multica-system/sa/multica-substrate
   ```

2. **Create the namespace and the env Secret** (never in a ConfigMap or values
   file):

   ```sh
   kubectl create namespace multica-system --dry-run=client -o yaml | kubectl apply -f -
   cp deploy/env-secret.example.yaml deploy/env-secret.yaml
   $EDITOR deploy/env-secret.yaml   # replace REPLACE_ME
   kubectl apply -f deploy/env-secret.yaml
   rm deploy/env-secret.yaml
   ```

3. **Deploy the bridge** with Helm from the published OCI chart (see
   [`deploy/README.md`](deploy/README.md) for the raw manifests and the full value
   reference):

   ```sh
   helm install multica-substrate \
     oci://ghcr.io/fayusohenson/multica-substrate-chart/multica-substrate \
     --version <version without the v prefix, e.g. 1.0.0> \
     --namespace multica-system \
     --set config.multica.workspace_id=<workspace-id> \
     --set config.multica.server_url=https://multica.example.com \
     --set config.substrate.api_endpoint=<ateapi-endpoint> \
     --set config.substrate.router_endpoint=<router-endpoint> \
     --set config.substrate.atespace=<atespace> \
     --set config.substrate.actor_image=ghcr.io/fayusohenson/multica-substrate-actor-opencode@sha256:<64-hex> \
     --set substrate.credentialNamespace=<credential-namespace> \
     --set image.digest=sha256:<64-hex>
   ```

4. **Provision** templates, placeholder Secrets, the namespace policy, and the runtime
   registration, in two explicit phases. The example Job ships with `setup --check`
   (check only: no writes, no registration), so the first phase is safe to run as-is.
   The example Job is not part of the manifest directory apply set.

   **4a. Check** (optional but recommended):

   ```sh
   kubectl apply -f deploy/setup-job.example.yaml
   kubectl -n multica-system wait --timeout=300s --for=condition=complete job/multica-substrate-setup
   kubectl -n multica-system logs job/multica-substrate-setup
   kubectl -n multica-system delete job multica-substrate-setup
   ```

   **4b. Provision for real.** Edit `deploy/setup-job.example.yaml` to drop `--check` from
   `args`. Set its image to the digest the bridge runs. A Job's pod template is
   immutable, so delete the Job first if 4a ran. Then apply it and read the report:

   ```sh
   $EDITOR deploy/setup-job.example.yaml   # remove --check; pin the image digest
   kubectl apply -f deploy/setup-job.example.yaml
   kubectl -n multica-system wait --timeout=300s --for=condition=complete job/multica-substrate-setup
   kubectl -n multica-system logs job/multica-substrate-setup
   kubectl -n multica-system delete job multica-substrate-setup
   ```

   The report ends with the runtime ID and the exact agent-update lines:

   ```
   setup report:
     template multica-opencode (opencode-default): created
     secret multica-system/multica-opencode-default-model/api-key: created (placeholder)
     namespace policy: granted-by-setup
     ateapi: ok
     workspace: ok
     runtime_id: <runtime-id>
     multica agent update <agent-id> --runtime-id <runtime-id>
   ```

   Copy `<runtime-id>` from this output; step 5 needs it. `setup` does not create egress
   policies; the bridge creates and updates them per actor when a run starts. After the
   first `setup`, restart the credential provider so it loads the new namespace policy
   (see below).

5. **Bind an agent and assign an issue**:

   ```sh
   multica agent update <agent-id> --runtime-id <runtime-id>
   ```

   Assign an issue to that agent. The bridge claims it, resumes (or creates) the actor,
   and runs the turn. It posts transcripts and moves the issue to `in_review`.

## Cluster-admin prerequisites

The bridge cannot grant these to itself:

- The Substrate egress gateway installed with
  `--credential-provider='{"name":"k8s.io"}'`.
- Actors trusting the gateway CA (the egress trust bundle is projected into the actor
  template by `setup`).
- The bridge ServiceAccount in the router's `--ingress-allowed-spiffe-ids` (the
  `atenet-client` identity is the upstream quickstart default).

`setup` patches the atespace→namespace policy so the bridge's atespace may read Secrets
in the credential namespace. The credential provider loads that policy once at startup;
`setup` restarts the provider Deployment itself (the chart's RBAC grants get/patch on
`k8s-credential-provider`). When RBAC denies the restart, or the deployment is named
differently (`SUBSTRATE_CREDENTIAL_PROVIDER_DEPLOYMENT`), `setup` warns and the manual
step stands:

```sh
kubectl -n ate-system rollout restart deployment/k8s-credential-provider
```

## Configuration

Configuration comes from environment variables or a private JSON file (`--config`).
File fields override env. Unknown keys are rejected. Create the file with mode
`0600` — the bridge reads it as-is and does not chmod it. The file must never contain
`multica.token` or `journal.postgres_url`; the bridge rejects them there. Put them in the
environment (backed by a Kubernetes Secret). Keys are `MULTICA_*`
for the server/token/workspace/bridge name, `MAX_CONCURRENCY` (legacy, unprefixed),
`SUBSTRATE_*`, and `JOURNAL_*`. Each key is matched exactly.

| Variable | Role |
|---|---|
| `MULTICA_SERVER_URL` | Multica server base URL |
| `MULTICA_TOKEN` | Multica user token (the PAT a user generates in Multica) |
| `MULTICA_WORKSPACE_ID` | Workspace the runtime registers into |
| `MULTICA_BRIDGE_NAME` | Runtime display name (default `Multica Substrate`) |
| `MULTICA_PROVIDER` | Runtime identity the server keys registration on (default `multica_substrate`) |
| `MAX_CONCURRENCY` | Concurrent runs (default 3; no cap — size the worker pool for it, see deploy/README) |
| `SUBSTRATE_API_ENDPOINT` | ateapi gRPC endpoint + auth (in-cluster Service DNS + K8s identity) |
| `SUBSTRATE_ROUTER_ENDPOINT` | atenet-router for actor ingress |
| `SUBSTRATE_ATESPACE` | atespace the bridge owns |
| `SUBSTRATE_CREDENTIAL_NAMESPACE` | namespace holding referenced K8s Secrets |
| `SUBSTRATE_CREDENTIAL_PROVIDER_NAMESPACE` | namespace where Substrate's k8s.io credential provider is installed (default `ate-system`) |
| `SUBSTRATE_ACTOR_TTL` | idle actor TTL (default `168h`) |
| `SUBSTRATE_SNAPSHOT_FIDELITY` | `MEMORY` (default), `VOLUMES`, or `ROOTFS` |
| `SUBSTRATE_RUN_DEADLINE` | per-run deadline (default `1h`) |
| `SUBSTRATE_ACTOR_IMAGE` | digest-pinned actor image (required by `setup`) |
| `SUBSTRATE_ACTOR_MEMORY_MB` / `SUBSTRATE_ACTOR_CPU_MILLIS` | actor resources (default 2048 / 2000) |
| `JOURNAL_BACKEND` | `sqlite` (default) or `postgres` |
| `JOURNAL_PATH` | sqlite path (default `/var/lib/multica-substrate/journal.db`) |
| `JOURNAL_POSTGRES_URL` | Postgres DSN when `JOURNAL_BACKEND=postgres` |

Router TLS (only for an `https` router endpoint; never downgraded):

| Variable | Role |
|---|---|
| `SUBSTRATE_ROUTER_CA_FILE` | PEM bundle added to the router TLS roots |
| `SUBSTRATE_ROUTER_CLIENT_CERT_FILE` | key-first credential bundle (or certificate chain with a separate key) |
| `SUBSTRATE_ROUTER_CLIENT_KEY_FILE` | separate private key when the cert file is certificate-only |
| `SUBSTRATE_ROUTER_SERVER_NAME` | SNI/verification name override (e.g. when port-forwarding) |

Provider profiles and agent bindings live in the same JSON config:

```json
{
  "provider_profiles": {
    "opencode-default": {
      "actor_template": "multica-opencode",
      "model": "litellm/z-ai/glm-5.3-flash",
      "model_provider": "litellm.internal",
      "mcp_hosts": ["mcp.example.com"],
      "agents": ["build"]
    }
  },
  "agent_bindings": {
    "<multica-agent-uuid>": {
      "profile": "opencode-default",
      "credentials": [{ "host": "api.example.com" }]
    }
  },
  "default_profile": "opencode-default"
}
```

- Multica agents bind to the runtime with `multica agent update <agent-id>
  --runtime-id <runtime-id>`; unlisted agents use `default_profile`.
- `model` is an OpenCode model reference: `provider/id[#variant]`, split on the
  FIRST slash. For a custom model gateway (`model_provider` set to a hostname),
  the bridge projects an OpenCode provider config into the actor template with
  that provider key, `https://<host>/v1` as the base URL, and `id` as the
  upstream's canonical model name (slashes are legal; the key is sent
  verbatim). Built-in providers (`anthropic`, `google`, …) need no projection:
  the actor image already carries their placeholder credential env.
- The bridge reports the profiles' models to Multica's model catalog, so the
  agent form's Model picker lists them; a per-agent model chosen there (the
  claim's `agent.model`) overrides the profile's model for that run.
- A profile sets `network_profile` (default `developer`) to select the preset
  of pass-through egress hosts — package registries, the Debian repos, GitHub
  content hosts, mise's host — so builds, dependency installs and toolchain
  downloads work out of the box; `allowed_hosts` extends and `blocked_hosts`
  carves out of the preset, and `"locked"` restores credential-rules-only
  egress. Credentialed rules always win over the preset. See deploy/README's
  "Network preset (`network_profile`)".
- The actor image bakes the toolchains (Node, Python, Go via exact-pinned
  mise, the multica CLI, gh, and build tools), so a run never needs the
  network to compile or test. The multica CLI reaches the Multica API with
  the run's task-scoped credential injected at the egress gateway: the actor
  can comment on its issue and update it; no token enters the sandbox.
- A profile may set `agent_config` — a raw OpenCode config fragment (JSON
  object) merged into the actor workspace's `opencode.json` on every run,
  under the bridge-owned `mcp`/`skills` keys. Canonical use: disable
  OpenCode's built-in `webfetch`/`websearch` in a locked-down install. It is
  hygiene, not enforcement (the egress gateway stays the boundary), and keys
  should be verified against the pinned OpenCode version. Details in
  deploy/README's "Operator OpenCode config (`agent_config`)".
- A profile may set `git_hosts` (default `github.com` and `api.github.com`);
  the bridge registers git credential egress for those hosts. A git credential
  is optional: when its Secret is absent or still the setup placeholder, the
  host's egress rule carries no credential injection — the host stays
  reachable, so public repositories clone anonymously. (The policy is
  deny-by-default, so the rule must exist for the host to be reachable at
  all.)
- The custom-model projection lands in the actor template's environment as
  `OPENCODE_CONFIG_CONTENT` — inline JSON, evaluated at actor-server start.
  `OPENCODE_CONFIG` is a different key (a config file path); setting it has no
  effect. This distinction cost us a debugging cycle — you get to skip it.
- `mcp_hosts` allowlists the hostnames of remote MCP servers an agent may
  configure; `mcp_local: true` additionally allows local (command) servers in
  the sandbox (off by default). Agent-configured servers outside the allowlist
  are dropped and named in the run's prompt notices. `mcp_servers` declares
  operator-owned servers in git (written every run, winning name collisions);
  `mcp_auth` gives a host a gateway-injected credential so the workspace never
  carries credential material; `mcp_share_model_host` explicitly rides MCP
  traffic on the model provider's rule. Host overlaps with differing
  credential semantics fail at load, never at claim time. See deploy/README's
  "Operator MCP servers".
- Per-agent `credentials` in a binding declare egress credentials scoped to
  that agent only (deterministic Secrets under
  `multica-agent-cred-<agent-id>-<host>`, key `token`; value follows the
  prefix — raw key for `Bearer `, `base64("user:pat")` for `Basic `). They are
  the supported way to give one agent a credential the profile's other agents
  never see; the bridge rejects agent `custom_env`/`custom_args` outright —
  env is fixed at actor-server start, and secret-bearing env would enter the
  sandbox.
- The profile records a fingerprint in the journal; a profile change triggers a fresh
  actor rather than resuming a mismatched one.
- The bridge links agents to profiles; it never creates or edits remote resources.
- `setup` is idempotent. It creates the ActorTemplates from the profile config,
  patches the atespace→namespace policy, creates the placeholder Secrets for
  the required credentials, and then registers, printing `runtime_id`. Actor
  templates carry a version suffix derived from every template input, so a
  config change selects a fresh immutable template instead of drifting into a
  dead end — and the bridge provisions the resolved template at claim time and
  waits for its golden snapshot, so an actor-image bump or a config change
  self-heals on the next run with no operator step. Old templates become
  unreferenced and can be removed manually. Egress policies are per-actor and
  are applied by the bridge when a run starts, not by `setup`.
- A profile selects the agent provider. OpenCode V2 is the current implementation; the
  profile and template names are conventions, not requirements.

### Runtime identity and migration

Multica keys runtime registration on (workspace_id, daemon_id, provider), and the
register endpoint upserts per provider. `MULTICA_PROVIDER` (default
`multica_substrate`) selects that identity:

- Re-running `setup` with the **same** provider re-registers onto the same runtime row,
  so the printed `runtime_id` (and every agent bound to it) is stable.
- **Changing** the provider — as the 0.1.0→0.1.1 rename from `qoder_cloud` to
  `multica_substrate` did — registers a new runtime row. Agents stay bound to the old
  row and receive nothing. Two migration paths:
  - keep the old identity by setting `MULTICA_PROVIDER=qoder_cloud` (the register
    upsert then reuses the existing row and its bound agents), or
  - accept the new identity and rebind every agent with
    `multica agent update <agent-id> --runtime-id <new-runtime-id>`, then delete the
    superseded runtime row.

## Security model

The actor holds no Multica, git, or model credentials. Git PATs, model API keys, and the
task-scoped Multica token live in K8s Secrets and are injected by the egress gateway on
requests the actor's `EgressPolicy` allows. A prompt-injected actor can only make requests
the policy already permits, and those injected values never enter the sandbox, its
snapshots, or its logs. The default `developer` network profile adds hostname-wide
pass-through rules for package registries and code hosts — reachable, never
credential-injected — so builds work out of the box; that host list is the exfiltration
surface, and `network_profile: "locked"` removes it. The one shared secret that is
expected in the sandbox is the
template-level `OPENCODE_SERVER_PASSWORD` for the actor's own agent server. The
bridge refuses to start without it, and `setup` fails with an explicit error
when it is unset, because the actor agent server would otherwise run
unauthenticated — so scope it to the deployment and rotate it with the template.
Agent-configured skills and MCP servers are materialized into the actor
workspace per run; their network access stays bounded by the egress policy
(remote MCP hosts must be allowlisted in the profile), and no agent-supplied
value is ever treated as a credential.

## Limitations

- **HTTPS-only egress.** The runtime emits no `http` rules. SSH git is unsupported by
  construction.
- **Single instance per configuration.** The journal is the only state. SQLite is
  single-writer, and the chart refuses `replicaCount > 1` for either journal backend.
  Postgres is supported for the journal, but the bridge still assumes one active
  instance; a failover can release the advisory lock until restart.
- **No managed in-app configuration.** Runtime cards, encrypted credentials in Postgres,
  supervisor elections, and migrations are out of scope; they belong in Multica's server.
- **No model shipping or proxying.** Model credentials belong to the operator; the bridge
  only registers them for egress injection.
- **Unbounded run history.** The journal's runs table is never pruned — it is the audit
  record. At the expected volume (a workspace's agent tasks) it stays small for years;
  prune terminal rows (`status` in `done`, `failed`, `cancelled`) during maintenance if
  retention matters.

## Development

```sh
mise run build      # bin/multica-substrate
mise run vet
mise run test       # go test -race ./...
mise run lint
mise run tls-guard  # weakened-TLS check
mise run actionlint # .github/workflows
mise run image-bridge
```

The kind integration suite is build-tagged and needs a cluster:

```sh
mise run kind-up    # create the cluster, install Substrate, push the fixture image
KUBECONFIG="$PWD/.state/.kubeconfig" mise run integration
mise run kind-down
```

See [`CONTRIBUTING.md`](CONTRIBUTING.md).

## License

Apache-2.0. See [`LICENSE`](LICENSE).
