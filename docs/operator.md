# Operator

How to install the optional operator, the `MulticaAX*` resources it reconciles into bridge workers, and their status.

## Bridges and profiles

```sh
helm install multica-ax-operator \
  oci://ghcr.io/fayusohenson/multica-ax-operator-chart/multica-ax-operator \
  --version <version> --namespace multica-system --create-namespace \
  --set image.digest=sha256:<digest> \
  --set defaults.bridgeImage=ghcr.io/fayusohenson/multica-ax@sha256:<digest> \
  --set defaults.taskImage=ghcr.io/fayusohenson/multica-ax-actor-opencode@sha256:<digest>
```

The chart installs the CRDs (`crds.install=false` to opt out) and keeps them on
uninstall. `kubectl get multica -A` lists all kinds; `kubectl explain <kind>.spec`
documents every field.

| Kind | Scope | Short | Holds |
|---|---|---|---|
| `MulticaAXBridgeClass` | Cluster | `maxbc` | Install settings: AX, router, tasks, worker image, journal, credential namespace |
| `MulticaAXBridge` | Namespace | `maxb` | One workspace: class, connection, password Secret, profiles |
| `MulticaAXProfile` | Namespace | `maxp` | Model, toolchain and egress settings; one Multica runtime each |
| `MulticaAXAgentCredentials` | Namespace | `maxac` | An agent (`agentID`, `agentIDFrom` or `agentRef`) and its agent-scoped credentials |

- A bridge renders one worker Deployment and config Secret, validated with the bridge's
  config loader; an invalid input reports `InvalidSpec` and leaves a running worker
  alone. Workers roll only when inputs change; referenced Secrets are re-read every
  minute.
- `spec.profiles` lists the profiles the bridge serves. The worker registers one
  runtime per profile; an agent runs with the profile of the runtime it is bound to.
  `bridgeName` is part of the runtimes' identity.
- Every `MulticaAXAgentCredentials` in the namespace applies to every bridge there. The
  agent comes from `agentID`, a ConfigMap key (`agentIDFrom`, default key `agentID`) or a
  multica-operator `MulticaAgent`'s `status.agentID` (`agentRef`). Of two for one agent,
  the older wins.
- `status.runtimes` lists each profile's runtime ID, and `runtimeIDsConfigMap`
  publishes them keyed by profile name, so other tools can wire agents to runtimes.
- Token, password and Postgres DSN Secrets are read from the bridge's namespace;
  credential Secrets from the class's `credentialNamespace` (default: the bridge's).
  Every namespace with a bridge of a class shares its credential namespace.
- The operator grants each atespace its credential namespace in the credential
  provider's policy and restarts the provider (`credentialProvider.*`, default
  `ate-system/k8s-credential-provider`). Grants outlive their bridge. If Helm or GitOps
  owns the policy ConfigMap, set `credentialProvider.managePolicy=false`: the operator
  then only checks the grant and reports the missing entry as `PolicyUnavailable`.
- The operator does not run `setup`. Per bridge, add
  `spiffe://cluster.local/ns/<ns>/sa/multica-ax-<bridge>` to the router's
  `--ingress-allowed-spiffe-ids`, and create the credential Secrets its profiles and
  agent credentials name.

## Connections

A bridge has exactly one connection: `standalone` names the server URL and a Secret with keys
`token` and, without `workspaceID`, `workspaceID`; the operator finds the runtimes and
sets their `visibility` (default `Workspace`) through the Multica API. `managed.tokenRef` names a
[multica-operator](https://github.com/fayusohenson/multica-operator) `MulticaToken`:
its Secret supplies the token and workspace, its `MulticaServer`'s `status.publicURL`
the server URL, and the operator declares one `MulticaRuntime` per profile, named
`<bridge>-<profile>` (optional `managed.visibility`), without calling Multica itself.
The bridge authenticates with that `MulticaToken`'s token, so deleting the
`MulticaToken` with its default `deletionPolicy: Delete` revokes the token and stops
the bridge (claims fail with 401): give bridge tokens `deletionPolicy: Orphan`, or
delete the bridge first. In both connections the server URL must be reachable from the
bridge pod, so a loopback host is rejected with `InvalidSpec`.
The workspace ID is fixed once recorded, and `atespace` is derived from it when
unset. The agent server password is a separate Secret
(`agentServerPasswordSecretRef`, key default `password`) and must differ from the
token.

## Status

A bridge is `Ready` once its worker is available and every profile's runtime is
registered (standalone: with the declared `visibility`); `status.runtimes` reports
them. Other reasons: `Pending`, `RemoteError`, `InvalidSpec`, `ClassUnavailable`,
`SecretUnavailable`, `ProfileUnavailable`, `AgentUnavailable` (agent ID source
missing), `AgentUnresolved` (empty), `AgentConflict`, `ConfigMapConflict`,
`WorkerConflict` (a same-named object the bridge does not manage), `TokenUnavailable`
and `TokenUnresolved` (managed: `MulticaToken`, its account or server missing, or no
`status.publicURL` yet), `MulticaOperatorMissing` (multica-operator CRDs not
installed) and `PolicyUnavailable` (policy grant missing or failed, or provider
restart failed).

## Samples

Edit [`config/samples/`](../config/samples) (digests, hosts, token, server URL) and apply
it. `multicaaxbridge-standalone.yaml` and `multicaaxbridge-managed.yaml` show the two
connections.
