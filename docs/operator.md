# Operator

How to install the optional operator, the `MulticaAX*` resources it reconciles into bridge workers, and their status.

## Bridges and profiles

```sh
helm install multica-ax-operator \
  oci://ghcr.io/fayusohenson/multica-ax-operator-chart/multica-ax-operator \
  --version <version> --namespace multica-system --create-namespace \
  --set image.digest=sha256:<digest> \
  --set defaults.bridgeImage=ghcr.io/fayusohenson/multica-ax@sha256:<digest> \
  --set defaults.taskImage=ghcr.io/fayusohenson/multica-ax-actor-task@sha256:<digest>
```

The chart installs the CRDs (`crds.install=false` to opt out) and keeps them on
uninstall. `kubectl get multica -A` lists all kinds; `kubectl explain <kind>.spec`
documents every field.

| Kind (short) | Holds |
|---|---|
| `MulticaAXBridgeClass` (`maxbc`, cluster) | Install settings: AX, router, tasks, worker image, journal, credential and worker namespaces, allowed bridge namespaces |
| `MulticaAXBridge` (`maxb`) | One workspace: class, connection, password Secret |
| `MulticaAXProfile` (`maxp`) | One Multica host of a bridge: endpoints, harnesses, models, toolchain, egress |
| `MulticaAXModelEndpoint` (`maxme`) | A model API and its credential |
| `MulticaAXAgentCredentials` (`maxac`) | One agent's credentials |

- Each bridge renders one worker, validated by the bridge's config loader; invalid
  input reports `InvalidSpec` and leaves a running worker alone. Referenced Secrets are
  re-read every minute. `bridgeName` is part of the runtimes' identity.
- A SQLite journal (the class default) lives on a ReadWriteOnce PVC `<worker>-journal`
  (`journal.sqlite.size`, default `5Gi`; `storageClassName`, applied only on creation),
  recorded in `status.journalClaim`. Revocation keeps it; moves, bridge deletion and a
  switch to Postgres delete it. A terminating claim holds the worker `Pending`.
- `MulticaAXAgentCredentials` apply to every bridge in their namespace. The agent comes
  from `agentID`, a ConfigMap key (`agentIDFrom`, default key `agentID`) or a
  multica-operator `MulticaAgent`'s `status.agentID` (`agentRef`). Of two for one
  agent, the older wins.
- `status.runtimes` lists each runtime's profile, harness and ID; `runtimeIDsConfigMap`
  publishes them keyed `<profile>.<harness>` (e.g. `main.claude-code`).
- Token, password and Postgres DSN Secrets are read from the bridge's namespace;
  credential Secrets (model keys, git, MCP, agent credentials) from the class's
  `credentialNamespace` (default: the bridge's namespace).
- The operator grants each atespace its credential namespace in the credential
  provider's policy and restarts the provider (`credentialProvider.*`, default
  `ate-system/k8s-credential-provider`). Grants outlive their bridge. If Helm or GitOps
  owns the policy ConfigMap, set `credentialProvider.managePolicy=false`. A missing or
  failed grant, or a failed restart, reports `PolicyUnavailable`.
- The operator does not run `setup`. Per bridge, add `status.workerSPIFFEID`
  (`spiffe://cluster.local/ns/<worker ns>/sa/<worker>`; the trust domain is always
  `cluster.local`) to the router's `--ingress-allowed-spiffe-ids`, and create the
  credential Secrets its profiles and agent credentials name.

## Profiles and model endpoints

A `MulticaAXModelEndpoint` has a `type` (`Anthropic`, `OpenAIResponses`, `OpenAIChat`,
`Google`), an optional https `baseURL` on a public host, and `auth` (`header`,
`prefix`, `secretRef`; default Secret `multica-endpoint-<endpoint>`, key `api-key`, in
the credential namespace). `models` is a static catalog; otherwise the worker discovers
models, optionally filtered by `include` globs (needs egress from the worker pod).
`models` and `include` are mutually exclusive. Endpoints report `Accepted` and
`status.profiles`.

A `MulticaAXProfile` is one Multica host, titled `displayName`, of the bridge its
`bridgeRef` names ([rules](configuration.md#profiles)):

- `modelEndpoints`: endpoints in its namespace, no two on one host.
- `harnesses`: default every harness an endpoint
  [supports](configuration.md#harnesses-and-models).
- `defaultModel` (`<endpoint>/<model>`); `defaultModels` (keyed `OpenCode`,
  `ClaudeCode`, `Codex`) overrides it per harness.
- `agentConfig.openCode` / `agentConfig.claudeCode`: harness-native settings.
- `mcpShareModelHost`: MCP may use any of its endpoints' egress rules.

A profile reports `Accepted`, `status.bridge` and `status.runtimes`. It also reports an informational `GitCredentials` condition (`Configured`, or `Placeholder` when an existing default-named git Secret is empty or holds the placeholder; omitted when none exist, since those hosts clone anonymously) that never affects `Accepted`. It is not Accepted
when its bridge is missing (`BridgeUnavailable`) or cannot run a worker
(`ClassUnavailable`, `BridgeNamespaceNotAllowed`, `InvalidSpec`), an endpoint is
missing (`EndpointUnavailable`), the config loader rejects it (`InvalidSpec`), or a
shared-namespace Secret is missing or not opted in (`SecretUnavailable`,
`SecretNotAllowed`). The bridge leaves it out of the worker but keeps its runtimes, so
a typo never deletes a Multica runtime. A missing endpoint is treated as transient like a
[missing Secret](#shared-credential-namespaces): the bridge reports `EndpointUnavailable`
and leaves its worker exactly as it is. With no Accepted profile the bridge reports
`NoProfiles` and its worker is removed as on [revocation](#worker-placement).

## Shared credential namespaces

When a bridge's credential namespace is not its own, every Secret there that its
profiles, endpoints, agent credentials or `extraGatewayRules` `credentialUri`s
reference must exist and opt in to the bridge's namespace and each host it is
injected for:

```yaml
metadata:
  annotations:
    multica-ax.dev/allowed-namespaces: team-a,team-b   # or "*"
    multica-ax.dev/allowed-hosts: api.anthropic.com    # or "*"
```

- Not opted in: the profile or agent credentials report `SecretNotAllowed` (naming
  field, Secret and annotation) and are left out. This includes git Secrets,
  which a bridge run without the operator would only skip with a warning.
- Missing: treated as transient. Profile and bridge report `SecretUnavailable` and the
  worker is left exactly as it is until the Secret exists or the reference is removed.
  Only a default-named git Secret may be missing (that host is then reached
  anonymously).
- A `credentialUri` must name the credential namespace, shared or not, else
  `InvalidSpec`.

## Worker placement

By default a worker runs in its bridge's namespace as `multica-ax-<bridge>`. Class
fields:

- `workerNamespace` runs the class's workers in one existing namespace (until it
  exists: `WorkerNamespaceMissing`), named
  `multica-ax-<bridge namespace>-<bridge>-<hash>` (shortened to 63 characters, 8-hex
  hash of `<bridge namespace>/<bridge>`; a clash reports `WorkerConflict`). Copy
  `status.workerSPIFFEID` (or the `SPIFFE ID` column of `kubectl get maxb -A -o wide`)
  into the router allowlist. The token, password and DSN Secrets are mirrored there;
  everything else stays in the bridge's namespace.
- `allowedBridgeNamespaces`: `from: All` (default) or `from: Selector` with a label
  `selector` on the bridge's `Namespace`. A bridge elsewhere reports
  `BridgeNamespaceNotAllowed` and its worker is revoked until the namespace matches.

The provider policy grants each atespace its `credentialNamespace`, not its
`workerNamespace`. For a platform setup use a dedicated worker namespace (e.g.
`multica-workers`) and a separate credential namespace (e.g. `multica-credentials`).
Violations of these rules report `InvalidSpec` on the bridge (worker removed) and
`Accepted=False` on the class:

- A shared credential namespace requires a `workerNamespace`.
- A bridge's effective worker and credential namespaces must differ.
- With `--watch-namespace`, `workerNamespace` must be the watched namespace.

Bridges sharing a credential namespace can overwrite each other's Secrets there: use
one per trust boundary.

Objects outside the bridge's namespace are labelled and removed by the
`multica-ax.dev/worker` finalizer, including the credential Role and RoleBinding in the
namespace recorded in `status.credentialNamespace` (also removed from there when it
changes) and a journal claim recorded in `status.journalClaim`:

```sh
kubectl get deploy -A -l multica-ax.dev/bridge=<bridge>,multica-ax.dev/bridge-namespace=<bridge namespace>
```

A recorded worker Deployment (`status.workerDeployment`) that lost these labels is not
deleted; the bridge reports `WorkerConflict` and keeps its finalizer until you restore
the labels or delete it.

Revocation deletes the worker Deployment, ServiceAccount, copied and config Secrets,
keeping the journal PVC, credential Role and RoleBinding, `MulticaRuntime`s, runtime IDs
ConfigMap and Multica runtimes.
Revocation and moves (a new `workerNamespace` or class) drain the old worker before a
new one starts (`Pending` meanwhile). A bridge deleted and recreated under the same name
may briefly run beside its draining old worker.

## Connections

A bridge has exactly one connection:

- `standalone`: `serverURL` and `tokenSecretRef` (keys `token` and, unless
  `workspaceID` is set, `workspaceID`). The operator sets the runtimes' visibility
  through the Multica API.
- `managed.tokenRef`: a [multica-operator](https://github.com/fayusohenson/multica-operator)
  `MulticaToken` supplying token, workspace and, via its `MulticaServer`'s
  `status.publicURL`, the server URL. Runtimes are declared as `MulticaRuntime`s
  with the bridge's visibility. Deleting a `MulticaToken` with the default
  `deletionPolicy: Delete` revokes the token and stops the bridge: use
  `deletionPolicy: Orphan` or delete the bridge first.

The server URL must be reachable from the bridge pod (loopback is `InvalidSpec`). The
workspace ID is fixed once recorded; `atespace` defaults to one derived from it.
`agentServerPasswordSecretRef` (key default `password`) must differ from the token.
`visibility` (`Workspace`, default, or `Private`) is who may bind agents to the
runtimes.

## Runtimes

A managed bridge declares one `MulticaRuntime` per profile and harness, named
`<bridge>-<profile>-<harness>-<hash>` (shortened to 63 characters, 8-hex hash of
`<bridge>/<profile>/<harness>`). Bind `MulticaAgent`s by `runtimeRef` to that name, or
by `runtimeIDFrom` to the `runtimeIDsConfigMap` key `<profile>.<harness>`.

They use `deletionPolicy: Delete`: removing a harness, deleting the profile,
retargeting it to another serving bridge, or deleting the bridge deletes the Multica
runtime. Revocation, moves, `NoProfiles`, non-Accepted profiles and a `bridgeRef` to a
bridge not serving the profile yet keep them. A harness dropped because an endpoint
edit made it incompatible (no explicit `harnesses`) is orphaned: its Multica runtime
stays offline until Multica cleans it up. A changed token ref also orphans the old
`MulticaRuntime` before replacing it.

A deleted runtime with bound agents or running tasks stays `InUse` (re-adding the
harness reports `Pending`) until you rebind or archive them. A runtime Multica refuses
to delete is kept with a Warning Event.

### Upgrading from one runtime per profile

Old profiles have no `bridgeRef`, so after the CRD upgrade every bridge reports
`NoProfiles` and drains its worker. Right after upgrading the CRDs:

1. Add `bridgeRef` and `modelEndpoints` to each profile. The old `<bridge>-<profile>`
   `MulticaRuntime`s are orphaned, then replaced, keeping the runtimes (custom names
   are cleared once).
2. Update `MulticaAgent` `runtimeRef`s and `runtimeIDFrom.key`s to the new names.
3. Delete old `MulticaRuntime`s of dropped profiles by hand.
4. Set `workerNamespace` on every class whose `credentialNamespace` is not its bridges'
   namespace, in the same change, else its bridges report `InvalidSpec` and their workers
   are removed.

## Status

A bridge is `Ready` once its worker is available and every Accepted profile's runtimes
are registered (standalone: with the declared `visibility`). Reasons not described
above: `RemoteError`, `AgentUnavailable` / `AgentUnresolved` (agent ID source missing /
empty), `AgentConflict`, `ConfigMapConflict`, `TokenUnavailable` / `TokenUnresolved`
(managed: `MulticaToken`, its account or server missing, or no `status.publicURL` yet)
and `MulticaOperatorMissing` (multica-operator CRDs not installed).

## Samples

Edit [`config/samples/`](../config/samples) (digests, hosts, token, server URL) and apply
it. The managed bridge sample uses `multicaaxbridgeclass-platform.yaml` (workers in
`multica-workers`, credentials in `multica-credentials`).
