# multica-substrate deployment

Two equivalent deployment paths:

- Raw manifests in `deploy/manifests/` (namespace `multica-system`, image tag
  `:latest`) for a quick example install.
- The Helm chart in `deploy/helm/multica-substrate/` for anything reusable.

## Prerequisites

- A Kubernetes cluster and `kubectl`. The chart requires Kubernetes 1.37 or newer. Its
  default router mTLS path projects a `PodCertificateRequest` bundle and a
  `ClusterTrustBundle`. Those APIs need the `ClusterTrustBundle`,
  `ClusterTrustBundleProjection`, and `PodCertificateRequest` feature gates enabled.
  Older kubelets reject the gate names (`.mise/tasks/kind-up` shows the config).
  `routerTLS.enabled=false` skips the projection for a plaintext or
  externally-terminated router. It does not lower the chart's `kubeVersion`. On older
  clusters use the raw manifests and remove the `atenet-router-tls` volume plus its
  `SUBSTRATE_ROUTER_*` envs.
- The Substrate control plane installed, including the egress gateway started
  with `--credential-provider='{"name":"k8s.io"}'`, and actors trusting the
  gateway CA. The bridge cannot grant these cluster-admin prerequisites itself.
- A Multica workspace with a user token (the PAT a user generates in Multica) and a workspace ID.
- The agent server password (`OPENCODE_SERVER_PASSWORD`, required) shared with
  the actor image. `setup` refuses to provision without it (the actor agent
  server would run unauthenticated), and the bridge refuses to start.
- The published image `ghcr.io/fayusohenson/multica-substrate`, or a local build of
  it (default tag `:latest`; pin a digest or release tag in production).

### Runtime user

The published bridge image is distroless nonroot and runs as UID/GID
65532 by default. The chart and raw manifests set `runAsNonRoot: true`,
`runAsUser`/`runAsGroup` 65532, `podSecurityContext.fsGroup` 65532, and
`seccompProfile.type: RuntimeDefault` (pod and container).

For the SQLite journal, the rendered pod includes an initContainer
(`journal-ownership`, digest-pinned busybox) that chowns the journal volume to
65532:65532. The reason: `journal.NewSQLite` chmods the journal
directory to `0700`, which requires directory ownership. A PVC mount is
root-owned, so `fsGroup` alone is not sufficient. The Postgres journal avoids the volume but the image
UID still matters. No code path reads `HOME`, so no writable home directory is
required.

`readOnlyRootFilesystem: true` is a supported hardening option but is not set
by default: mount an `emptyDir` at `/tmp` alongside it so temporary files keep
working.

## Credentials (never in ConfigMap or values)

The bridge reads credentials only from the environment. Create the namespace
first (`kubectl apply -f deploy/manifests/namespace.yaml`) and then the Secret,
before the Deployment:

```sh
cp deploy/env-secret.example.yaml deploy/env-secret.yaml
$EDITOR deploy/env-secret.yaml   # replace REPLACE_ME
kubectl apply -f deploy/env-secret.yaml
rm deploy/env-secret.yaml        # never commit it
```

Required keys: `MULTICA_TOKEN`, `OPENCODE_SERVER_PASSWORD` (`setup` fails
without the password — see Prerequisites); add
`JOURNAL_POSTGRES_URL` for the Postgres journal. Optional:
`SUBSTRATE_API_TOKEN_FILE` (defaults to the projected ServiceAccount token) and
`SUBSTRATE_API_CA_FILE`. `deploy/env-secret.example.yaml` is an example only and
lives outside `deploy/manifests/`, so `kubectl apply -f deploy/manifests/` does
not include it. Never run `kubectl apply -f deploy/` (or `-R`). That directory
also contains this example and the example setup Job, and kubectl applies every
`*.yaml` it finds. Apply the files listed below explicitly.

With Helm, either create that Secret yourself and set
`--set env.existingSecret=<name>`, or let the chart render one with
`--set env.create=true --set env.values.MULTICA_TOKEN=...`. Put placeholders only in
committed files; prefer `--set-file`/an external Secret manager.

## Model provider auth headers

Each `provider_profiles.<name>.model_provider` drives both the model egress host
and the header the egress gateway injects:

| `model_provider` | Host | Header | Prefix |
|---|---|---|---|
| `anthropic` (or `anthropic-*`) | `api.anthropic.com` | `x-api-key` | *(none)* |
| `google`, `gemini` (or `google-*`) | `generativelanguage.googleapis.com` | `x-goog-api-key` | *(none)* |
| `openai`, `openrouter`, `mistral` (or `<family>-*`) | provider API host | `Authorization` | `Bearer ` |
| a bare hostname (contains a dot) | that hostname | `Authorization` | `Bearer ` |

The model Secret (`multica-<profile>-model`, key `api-key`) always holds the raw
provider key; the selected header/prefix is applied by the gateway. If a
compatible endpoint needs different values, set the optional profile fields
`model_auth_header` and `model_auth_prefix`. An empty or unset field falls back to the provider default above. Fallback caveat:
`model_auth_prefix` cannot express "no prefix" for a provider whose default is
`Bearer `. Work around it by setting `model_auth_header` to the provider's header
and using a provider name whose default prefix is empty, or extend
`substrate.ModelAuthHeader`. Unknown bare provider names produce a
setup error/warning rather than a guessed host. A literal hostname must be
bare — no scheme, port or path: load rejects anything else, because the
emitted egress rule would never match gateway traffic otherwise.

## Operator OpenCode config (`agent_config`)

Each `provider_profiles.<name>.agent_config` is a raw OpenCode config fragment
(JSON object) the bridge merges into the actor workspace's `opencode.json` on
every run. The bridge-owned keys (`mcp`, `skills`) are written after the
fragment and always win; the fragment's other keys are top-level
**replacements** (no deep merge), and keys the agent wrote in earlier runs
survive unless the fragment overrides them. The canonical use is disabling
OpenCode's built-in `webfetch`/`websearch` tools in a locked-down install, so
the model stops wandering into tools the egress gateway cannot serve:

```json
"agent_config": {
  "websearch": false,
  "permissions": [
    { "action": "webfetch", "resource": "*", "effect": "deny" },
    { "action": "websearch", "resource": "*", "effect": "deny" }
  ]
}
```

Boundaries worth knowing:

- **Hygiene, not enforcement.** The merge lands in the workdir config file,
  which the agent can edit mid-run (the next run rewrites it). The egress
  gateway remains the enforcement layer.
- **Verify keys against the pinned OpenCode version** (`images/opencode`
  Dockerfile, `OPENCODE_VERSION`), not current upstream docs. No schema
  validation happens here: OpenCode tolerates unknown keys, and the reserved
  keys `mcp`/`skills` are rejected at load (`config.Load`).
- **Changing `agent_config` recreates affected actors on their next run** —
  the fragment is part of the journal fingerprint — and rolls the bridge pod
  when shipped through the chart (ConfigMap checksum annotation). The
  first run after a change also waits for the recreated template's golden
  snapshot (claim-time provisioning).

## Network preset (`network_profile`)

`network_profile` (default `developer`) selects the pass-through egress hosts
— no credential injection — a profile gets beyond its credential rules. The
`developer` preset makes builds and dependency installs work out of the box:
package registries (npm, PyPI, Go proxy, crates.io, RubyGems, yarn), the
Debian repositories, GitHub content hosts (raw/codeload/release assets),
mise's version host plus its core toolchain upstreams (nodejs.org,
dl.google.com), and Sigstore.

- `allowed_hosts` appends pass-through hosts; `blocked_hosts` carves hosts
  out of the preset. A host that already carries a credentialed rule (git,
  model, Multica, agent or MCP credential) keeps it — the preset never
  duplicates or weakens it, and the gateway rejects shared hostnames.
- `network_profile: "locked"` restores credential-rules-only egress (the
  pre-preset behavior).
- The preset is hygiene, not a secrecy boundary: a registry host is
  reachable, so a prompt-injected actor can write to it. See SECURITY.md.
- The preset list lives in `substrate.DeveloperPresetHosts`; it changes with
  the bridge, not the config.

## Operator MCP servers

`provider_profiles.<name>.mcp_servers` declares operator-owned remote MCP
servers in git (HelmRelease values), instead of per-agent workspace edits:
```json
"mcp_servers": {
  "tools":  { "url": "https://mcp-gw.example.com/v1" },
  "search": { "url": "https://mcp-gw.example.com/search" }
}
```

Every run writes them into the actor workspace's `opencode.json` under the
bridge-owned `mcp` key, merged alongside the agent's own configured servers;
on a name collision the **operator entry wins**. Declaring a server here IS
its allowlisting — no separate `mcp_hosts` entry is needed, and the agent's
`mcp_hosts` continue to govern agent-configured servers only. One gateway
host may serve many servers, and a host may appear in both declarations and
allowlist: rules are one per host.

### MCP auth (`mcp_auth`)

`mcp_auth` gives a host a gateway-injected credential — the actor sends a
placeholder header, the egress gateway replaces it with the Secret's value in
flight. The actor workspace never carries credential material:

```json
"mcp_auth": {
  "mcp-gw.example.com": { "header": "Authorization", "prefix": "Bearer " }
}
```

- `header` defaults to `Authorization` with the `Bearer ` prefix; a set
  header without a prefix sends the credential value unprefixed.
- The credential Secret is deterministic (`multica-<profile>-mcp-<host>`,
  key `token`) unless `secret_name`/`secret_key` point at an
  operator-managed Secret. `setup` provisions a placeholder for it and warns
  until the real value is set — exactly like the model credential.
- Entries on a credentialed host (operator-declared or agent-configured)
  carry the placeholder automatically. Agent-supplied header **values** on a
  credentialed host are discarded by the gateway and replaced — never treat
  an agent-supplied header as the auth for such a host.

Auth postures, in priority order:

| Posture | When | Notes |
|---|---|---|
| `mcp_auth` gateway injection | the default | zero credential material in the sandbox; rotate the Secret |
| `mcp_share_model_host` | MCP lives on the model provider's host | MCP traffic rides the model rule; the model credential must be granted MCP access by the upstream gateway — `setup` warns, the operator owns that grant |
| agent-supplied headers in `mcp_config` | escape hatch | the header value is written into the workspace and visible to the actor — discouraged |

### Host collisions

The egress gateway rejects two rules sharing a hostname, so `config.Load`
fails — never the first claim — when a host is declared twice with differing
credential semantics: a git host, the model host, the Multica host, an
agent-binding credential, or an `mcp_auth` host may not overlap another
credentialed declaration. The remedy is `mcp_auth` (one credential rule per
host) or `mcp_share_model_host` for the model host. `agent_bindings`
credentials remain the supported way to give one agent a personal credential
the profile's other agents never see.

## Router TLS (atenet ingress)

When the Substrate install authenticates router clients by SPIFFE identity, the
bridge must present a client certificate and verify the `atenet-router` serving
certificate. The chart's `routerTLS.enabled` (default `true`) projects:

- `servicedns.podcert.ate.dev/identity` at `/var/run/atenet-router/ca.crt`
  (trust bundle for the router server certificate; selected by signer name and
  the `podcert.ate.dev/canarying: live` label), and
- `podidentity.podcert.ate.dev/identity` at
  `/var/run/atenet-router/credential-bundle.pem` (key-first credential bundle,
  `ECDSAP256`).

and sets `SUBSTRATE_ROUTER_CA_FILE` / `SUBSTRATE_ROUTER_CLIENT_CERT_FILE` to
those paths. The bridge ServiceAccount must be added to the Substrate install's
ingress allowlist (the `atenet-client` identity is the upstream quickstart
default):

```sh
go run ./cmd/ate-setup deploy ate-system \
  --credential-provider='{"name":"k8s.io"}' \
  --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-system/sa/atenet-client,spiffe://cluster.local/ns/multica-system/sa/multica-substrate
```

Optional envs: `SUBSTRATE_ROUTER_CLIENT_KEY_FILE` (separate key when the cert
file is certificate-only) and `SUBSTRATE_ROUTER_SERVER_NAME` (SNI/verification
name override, e.g. `atenet-router.ate-system.svc` when port-forwarding). TLS is
applied only to an `https` router endpoint; setting any of these envs with an
`http` endpoint is a hard error. There is no insecure-skip-verify mode.

`routerTLS.enabled=false` renders no projected certificate/trust-bundle volume
and no `SUBSTRATE_ROUTER_*` envs. Use it when TLS is terminated in front of the
router or the router is plaintext. The operator then supplies any equivalent
credentials. This does not lower the chart's Kubernetes 1.37
minimum (see Prerequisites). Because Basic auth is never sent over plaintext, an
`http` router endpoint with a non-empty `OPENCODE_SERVER_PASSWORD` is rejected
when the bridge builds the per-actor client — at the first run (or a
cancel/attach), not during startup. The process starts and stays healthy. The
affected run fails with an explicit error.

## Raw manifests

Apply in this order:

```sh
kubectl apply -f deploy/manifests/namespace.yaml
kubectl apply -f deploy/env-secret.yaml                  # created above
kubectl apply -f deploy/manifests/configmap.yaml
kubectl apply -f deploy/manifests/journal-pvc.yaml
kubectl apply -f deploy/manifests/rbac.yaml
kubectl apply -f deploy/manifests/service.yaml
kubectl apply -f deploy/manifests/deployment.yaml
```

The manifests assume the credential provider is installed in
`ate-system` (its default). If it is installed elsewhere, edit the
credential-provider-policy Role and RoleBinding in `deploy/manifests/rbac.yaml`
to that namespace. Set `SUBSTRATE_CREDENTIAL_PROVIDER_NAMESPACE` in the env
Secret to match (the Helm chart does the same via
`substrate.credentialProviderNamespace`, which feeds both the rendered RBAC and
`config.substrate.credential_provider_namespace`).

If you change `credential_namespace` in the ConfigMap, you must also copy the
task-token Secrets Role and RoleBinding (the `multica-substrate` Role in
`deploy/manifests/rbac.yaml`) into that namespace and bind them to the
bridge's ServiceAccount there. The Helm chart renders these extra Roles
automatically; the raw manifests do not, and setup plus every run will fail
with 403 Forbidden until they exist.

Before starting the bridge, edit `deploy/manifests/configmap.yaml` (or patch the
ConfigMap) and set at least `multica.server_url`, `multica.workspace_id`,
`substrate.api_endpoint`, `substrate.router_endpoint`, `substrate.atespace` and
`substrate.actor_image` (digest-pinned). `multica.workspace_id` is intentionally
empty: the loader rejects the default so a default install cannot register into
the wrong workspace. For Postgres, set `journal.backend` to `postgres` and remove
the PVC and journal volume/mount from the Deployment.

Run provisioning as a one-shot job before (or as an init container around) the
bridge, using the same image, env Secret and ConfigMap. The example Job is
`deploy/setup-job.example.yaml`; kubectl does not apply it as part of
`deploy/manifests/`, so apply it explicitly. It runs `setup --check` (checks the
templates, Secrets, the namespace policy and workspace access without writing or
registering). Run it — and, for real provisioning, the edited Job — with the same
four apply/wait/logs/delete commands as step 4 of the top-level
[README](../README.md). A Job's pod template is immutable, so delete the
finished `--check` Job before creating the edited one.

The example hardcodes the raw-manifest names (`multica-substrate`,
`multica-substrate-env`, `multica-substrate-config`). For a Helm release with a
different name, substitute the rendered `<fullname>` names (and the release
namespace).

`setup` (without `--check`) creates resources and prints the `runtime_id`. Then
bind agents with `multica agent update <agent-id> --runtime-id <runtime-id>`.

`--check` checks the template inputs, that each egress credential Secret and
key exists, the namespace policy, and workspace access. It does not resolve
the `ate-secret://` URIs through the egress gateway (that happens per request
inside an actor, after the credential provider has loaded the policy). A
credential-provider restart that was not performed, or a Secret the provider
still considers out of scope, therefore surfaces at the first run rather than in
`--check`. Run one issue after provisioning before trusting the install.

## Credential-provider restart note

`setup` patches the `k8s-credential-provider-namespace-policy` ConfigMap in
`ate-system` so the bridge's atespace may read Secrets in the credential
namespace. The credential provider loads that policy once at startup.
After `setup` reports `granted-by-setup`, it restarts the provider itself
(the chart's RBAC grants name-scoped `get`/`patch` on the provider
Deployment, `substrate.credentialProviderDeployment`). When RBAC denies the
restart, `setup` warns and the manual step stands:

```sh
kubectl -n ate-system rollout restart deployment/k8s-credential-provider
```

RBAC cannot scope `create` to a resource name, so the bridge's Role has
name-scoped `get`/`update` plus an unrestricted `create` on ConfigMaps in
`ate-system`. No cluster-wide permissions, pod exec, or Secret listing are
granted.

## Helm

Install into `multica-system`. The namespace is not cosmetic. The rendered
`config.substrate.credential_namespace` defaults to the release namespace, and
the RBAC subjects/bindings are namespaced to it. Installing into the wrong
namespace would make the bridge look for task-token Secrets in the wrong place.
It would also render RoleBindings that do not match the ServiceAccount.

```sh
helm install multica-substrate \
  oci://ghcr.io/fayusohenson/multica-substrate-chart/multica-substrate \
  --version <chart version, e.g. 1.0.0 — the release tag without the v prefix> \
  --namespace multica-system --create-namespace \
  --set config.multica.workspace_id=<workspace-id> \
  --set config.multica.server_url=https://multica.example.com \
  --set config.substrate.api_endpoint=<ateapi-endpoint> \
  --set config.substrate.router_endpoint=<router-endpoint> \
  --set config.substrate.atespace=<atespace> \
  --set config.substrate.actor_image=ghcr.io/fayusohenson/multica-substrate-actor-opencode@sha256:<64-hex> \
  --set substrate.credentialNamespace=<credential-namespace> \
  --set image.digest=sha256:<64-hex> \
  --set env.create=true \
  --set env.values.MULTICA_TOKEN=<user-token> \
  --set env.values.OPENCODE_SERVER_PASSWORD=<actor-password>
```

The last three flags create the env Secret inline; prefer the kubectl-created
Secret from step 2 of the [top-level README](../README.md) via
`env.existingSecret=<name>` instead. Without either, the Deployment references
a Secret that does not exist and the pod stalls in `CreateContainerConfigError`.

`helm template` works too; keep the same namespace so the identity matches. From a
repo checkout, replace the OCI chart reference with the local path
`deploy/helm/multica-substrate` (the checkout's chart must be at the release's
version):

```sh
helm template multica-substrate deploy/helm/multica-substrate \
  --namespace multica-system <same --set flags> \
  | kubectl apply -n multica-system -f -
```

Pin the bridge image with `image.digest=sha256:<64 hex>` (renders
`repository@digest`; `tag` is then ignored) or a release `image.tag`. Production
installs should use a digest. The container's `imagePullPolicy` derives from the
image reference unless `image.pullPolicy` is set: `IfNotPresent` for an
immutable digest, `Always` for a mutable tag (`:latest` with `IfNotPresent`
would let a node silently keep a stale cached image across upgrades).

Postgres: `--set journal.backend=postgres` (no PVC, no journal volume; supply
`JOURNAL_POSTGRES_URL` in the env Secret). SQLite (default) mounts the
`<fullname>-journal` PVC at the directory of `journal.path`; keep
`journal.path` under `/var/lib/multica-substrate` unless you also override the
mount. Rendering fails if `replicaCount > 1` for either backend. SQLite is a
single writer, and the Postgres journal serializes with one advisory lock rather
than sharding. The bridge assumes one active instance. A Postgres failover can
release that advisory lock until the next restart (revalidating it is future
work), so do not run two replicas.

The chart requires `config.substrate.actor_image` to be a digest-pinned image
before `setup`. It leaves the value empty by default so no placeholder can be
mistaken for a real digest.

The Deployment carries `checksum/config` (and `checksum/secret-keys` when
`env.create=true`) pod-template annotations. Config is mounted as files and is
not hot-reloaded. Changing `config.*` therefore rolls the pods automatically.
The secret checksum covers key names only — never values, whose sha256 would be
an offline-crackable artifact. Rotating values in the rendered or an
external env Secret therefore requires a manual restart:
`kubectl -n multica-system rollout restart deployment/<fullname>`.

### NetworkPolicy (`networkPolicy`)

`/metrics` is unauthenticated by design (`internal/server/http.go`), and
`networkPolicy.enabled` (default `false`) applies a NetworkPolicy that allows
ingress to the bridge's http port (8085) only. Default off so an upgrade cannot
break existing scrapers. The two values:

| Value | Role |
|---|---|
| `networkPolicy.enabled` | `false` (default) renders nothing; `true` renders a NetworkPolicy selecting the bridge pods |
| `networkPolicy.fromLabels` | label map ingress source pods must match (rendered as `matchLabels`); an empty map allows every pod in the release namespace, and nothing from other namespaces |

Point `fromLabels` at your scraper, e.g.
`--set networkPolicy.enabled=true --set-json
'networkPolicy.fromLabels={"app.kubernetes.io/name":"prometheus"}'`. Health and
readiness probes are kubelet traffic and unaffected.

## Verification without a cluster

The offline gate is Helm itself:

```sh
helm lint deploy/helm/multica-substrate
helm template multica-substrate deploy/helm/multica-substrate \
  --namespace multica-system > /tmp/multica-substrate.yaml
```

`kubectl apply --dry-run=client` is not offline: even with
`--validate=false` kubectl performs API discovery, so it fails without a
reachable cluster/context. Use it only when a context is available. Schema
validation (for example kubeconform) runs in CI, not here.

```sh
# requires a reachable cluster/context
kubectl apply --dry-run=client --validate=false -f /tmp/multica-substrate.yaml
kubectl apply --dry-run=client --validate=false -f deploy/manifests/
```
