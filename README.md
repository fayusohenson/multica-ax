# multica-ax

A [Multica](https://github.com/multica-ai/multica) cloud runtime (`runtime_mode=cloud`)
that runs each agent turn in an [AX](https://github.com/google/ax) task on
[Agent Substrate](https://github.com/agent-substrate/substrate): a gVisor or microVM
sandbox whose egress gateway injects credentials in flight. Tasks run OpenCode, Claude
Code or Codex. An optional operator manages runtimes declaratively.

> Community project, not affiliated with Multica, Agent Substrate or AX.

## How it works

1. The bridge registers one Multica runtime per profile and claims its agents' tasks.
2. Each run executes in a long-lived AX task whose gateway holds the credentials.
3. `multica-agent-server` in the task drives the harness; events stream back to Multica.

## Prerequisites

- Kubernetes 1.37+ and Agent Substrate with a WorkerPool.
- AX at the pinned commit ([installation](docs/installation.md#ax)).
- A Multica workspace ID, a user token (PAT) and the `multica` CLI.
- A digest-pinned actor image per harness ([details](docs/installation.md)).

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
     --version <release without the v prefix> --namespace multica-system \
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
   registers one runtime per profile. The example Job runs `setup --check` (read-only); remove
   `--check` and pin the image digest to provision:

   ```sh
   kubectl apply -f deploy/setup-job.example.yaml
   kubectl -n multica-system wait --for=condition=complete job/multica-ax-setup
   kubectl -n multica-system logs job/multica-ax-setup   # prints the runtime IDs
   kubectl -n multica-system delete job multica-ax-setup
   ```

4. Replace the placeholder Secrets (model: `multica-<profile>-model`, key `api-key`;
   git: `multica-<profile>-git-<host>`, key `token`), bind an agent to the runtime of its
   profile and assign it an issue:

   ```sh
   multica agent update <agent-id> --runtime-id <runtime-id-of-profile>
   kubectl -n multica-system logs deploy/multica-ax -f
   ```

## Operator

The operator renders one bridge worker per `MulticaAXBridge`, from a cluster-scoped
`MulticaAXBridgeClass` and the `MulticaAXProfile`s the bridge lists. Install it with
its chart ([`docs/operator.md`](docs/operator.md)), then apply a bridge:

```yaml
apiVersion: multica-ax.dev/v1alpha1
kind: MulticaAXBridge
metadata: { name: workspace-ws-demo-1, namespace: multica-system }
spec:
  bridgeClassName: standard
  standalone:
    serverURL: https://multica.example.com
    tokenSecretRef: { name: workspace-token }
  agentServerPasswordSecretRef: { name: workspace-server-password }
  profiles: [{ name: anthropic-main }]
```

## Documentation

[Installation](docs/installation.md), [configuration](docs/configuration.md) (env,
profiles, credentials, egress), [operator](docs/operator.md), [operations](docs/operations.md)
(health, metrics, troubleshooting, limitations) and [architecture](docs/architecture.md)
(design and security model).

## Development

See [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`SECURITY.md`](SECURITY.md).

## License

Apache-2.0. See [`LICENSE`](LICENSE).
