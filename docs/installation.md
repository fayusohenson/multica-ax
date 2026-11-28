# Installation

The cluster prerequisites the bridge and the operator need before the [quick start](../README.md#quick-start).

## Kubernetes and Agent Substrate

- Kubernetes 1.37+ with the `ClusterTrustBundle`, `ClusterTrustBundleProjection`
  and `PodCertificateRequest` feature gates for router mTLS (`.mise/tasks/kind-up`
  has a working kind config).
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
  starts. Operator-managed workers report their ID in `status.workerSPIFFEID`
  ([operator](operator.md#worker-placement)).
- With an agentgateway egress gateway, set `cacheTtl: 0s` on its `k8s.io` credential
  provider. A task reuses one credential URI for its Multica task token, and the default
  5-minute cache keeps serving the previous run's revoked token, so the next message's
  Multica calls fail with 401 until it expires.

## AX

AX at `775f5ad` (the `github.com/google/ax` version in go.mod):
`ax install --server-image <image@sha256:...>` (`make images` in that checkout).
Without `ax install`, grant the ax-server ServiceAccount a Substrate bootstrap owner and
the router allowlist entry, and let it reach the router (`ATENET_ROUTER_ADDR` plus the
pod-identity and router CA certificates AX's `deploy/ax-server.yaml` projects).

## Actor images and workers

- The digest-pinned task image `ghcr.io/fayusohenson/multica-ax-actor-task` carries every
  harness; each task runs the harness its profile names (`MULTICA_AGENT_HARNESS`). It must
  match the multica-ax release. A profile's `task_image` override must carry that harness
  and its agent server.
- "Create with agent" and doc discussions need the bundled `multica` CLI (0.13.0 or
  newer for doc discussions); a custom `task_image` must ship the same or newer.
- Worker limits must exceed the task resources (`AX_TASK_MEMORY_MB`,
  `AX_TASK_CPU_MILLIS`), and `MAX_CONCURRENCY` sizes the WorkerPool
  ([configuration](configuration.md#environment-and-config-file)).
