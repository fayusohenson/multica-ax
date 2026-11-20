# Contributing

Thanks for helping. This is a standalone community project; it is not affiliated with
Multica or Agent Substrate.

## Prerequisites

- Go 1.27 (managed by [mise](https://mise.jdx.dev/); `mise install` reads `.mise/config.toml`)
- `golangci-lint`, `actionlint`, `helm`, `kind`, `kubectl`, and `goreleaser` (also pinned via mise)
- Docker (for the images and the kind integration suite)
- `shellcheck` for the deployment and integration work

## Build and test

```sh
mise run build        # bin/multica-substrate
mise run vet
mise run test         # go test -race ./...
mise run test-postgres # Postgres journal tests vs a disposable container (needs docker)
mise run lint
mise run actionlint   # .github/workflows
mise run image        # actor images (base + opencode)
mise run image-bridge # the bridge image
```

Before a commit, these tasks must be clean: `build`, `vet`, `test`, `lint`,
`tls-guard`, `actionlint`, and `gofmt -l .` (it must print nothing). The image tasks must also build.
When your change touches `internal/journal`, also run `mise run test-postgres`: the
Postgres backend skips in the plain unit suite.

## Integration suite

The suite is build-tagged and needs a real kind cluster with Substrate installed. Keep
the unit suite cluster-free: Docker/kind tests live behind the `integration` build tag.

```sh
mise run kind-up
KUBECONFIG="$PWD/.state/.kubeconfig" mise run integration
mise run kind-down
```

In CI the same two tasks run on the integration job. It runs on merges to `main` and on
`workflow_dispatch`. It clones the upstream Substrate checkout at the commit pinned in
`.github/workflows/ci.yml` (`SUBSTRATE_REF`) and points `SUBSTRATE_SRC` at it.

`.mise/tasks/kind-up` needs a Substrate checkout at `SUBSTRATE_SRC` (default: a sibling
`../substrate`). It creates the cluster, installs Substrate, and pushes the fixture agent
image. When no cluster is reachable, the suite skips and prints a message that names
the missing prerequisite. It never reports a pass when the tests did not run: the CI
integration job fails if any test skipped, so a skip is always a conscious decision
(rebuild images with `mise run kind-up` if the fixture-agent digest is stale).

Set `INTEGRATION_SUBSTRATE_IMAGE_TAG=v1.0.0` to install the published release images
instead of building Substrate from the checkout (CI does this, pinned to the same
release `go.ate.dev/substrate` compiles against).

Set `INTEGRATION_ACTOR_IMAGE_TAG=<published tag>` (no `v` prefix — image tags) to
build the real-OpenCode test image FROM the published actor image instead of
building the actor chain from the checkout. CI pins the latest release, but the
pin drops automatically whenever `images/base` or `images/opencode` differ from
the pinned release tag, so the suite always tests the checkout's actor chain when
it has changed (`kind-up` also falls back to building the chain when the pull
fails). The `images` CI job builds the checkout's Dockerfiles — including the
test image — on every PR; bump the pin after each release to restore the
shortcut.

What `kind-up` does:

1. Creates a local registry (`kind-registry`, `localhost:5001`) and a kind cluster
   (`multica-it` by default) on `KIND_NODE_IMAGE` (`kindest/node:v1.37.0` by default).
   Kubernetes v1.37+ is required: the bridge chart's `clusterTrustBundle` projection
   is only default-on there, and Substrate's `podcertcontroller` needs the
   `PodCertificateRequest` feature gate. The cluster enables the `ClusterTrustBundle`,
   `ClusterTrustBundleProjection`, and `PodCertificateRequest` feature gates and the
   `certificates.k8s.io/v1beta1` runtime config. It also enables parallel image pulls
   and proxy ARP/NDP. The cluster shape is a minimal port of Substrate's
   [`hack/create-kind-cluster.sh`](https://github.com/agent-substrate/substrate/blob/main/hack/create-kind-cluster.sh)
   (Apache-2.0); that upstream script remains the source of truth for the per-node
   registry and sysctl setup.
2. Creates the `ate-system` and `multica-system` namespaces and pre-seeds the
   `k8s-credential-provider-namespace-policy` ConfigMap so the integration atespace may
   read egress credentials from `multica-system`.
3. Runs `ATE_INSTALL_KIND=true go run ./cmd/ate-setup deploy ate-system` from
   `SUBSTRATE_SRC` with the `k8s.io` credential provider and these ingress SPIFFE IDs:
   - `spiffe://cluster.local/ns/multica-system/sa/multica-substrate`
   - `spiffe://cluster.local/ns/ate-system/sa/atenet-client`
4. Builds and pushes the `ateworker-gvisor`/`ateworker-microvm` images, then creates a
   two-replica gVisor `WorkerPool` in `INTEGRATION_WORKER_NAMESPACE` (default
   `multica-it-workers`) so actors can be scheduled.
5. Builds `images/fixture-agent`, pushes it to the local registry, and writes its
   digest-pinned reference to `.state/.fixture-agent-image`.
6. Prepares the production actor images: builds the chain from the checkout by
   default, or FROMs the pinned published image when
   `INTEGRATION_ACTOR_IMAGE_TAG` is set. Then builds `images/opencode-real`
   (the actor image plus a mock model), pushes it to the local registry, and
   writes its digest-pinned reference to `.state/.opencode-real-image`.

The kubeconfig is written to `.state/.kubeconfig` unless `INTEGRATION_KUBECONFIG` is
set. Files under `.state/` are gitignored.

Useful settings: `KIND_CLUSTER_NAME`, `INTEGRATION_KUBE_CONTEXT`, `INTEGRATION_ATESPACE`
(default `multica-it`), `INTEGRATION_CREDENTIAL_NAMESPACE` (default `multica-system`),
`INTEGRATION_WORKER_NAMESPACE` / `INTEGRATION_WORKER_POOL` / `INTEGRATION_WORKER_REPLICAS`,
`INTEGRATION_ACTOR_IMAGE_TAG`, and `INTEGRATION_FIXTURE_IMAGE`. The egress test points at
`INTEGRATION_EGRESS_URL` (default `https://httpbin.org/anything`); with the
default, an unreachable upstream fails the CI job rather than skipping, so set
a stable upstream when httpbin is unreliable for you.

`kind-down` deletes the kind cluster and the `kind-registry` container and removes the
local kubeconfig/config/digest files.

## Ground rules

Security controls (credentials, TLS, cgo, image pinning) live in
[`SECURITY.md`](SECURITY.md); the CI gate enforces them.

- **Do not import Multica or Substrate internal packages.** The adapter imports only the
  released `go.ate.dev/substrate/api/ateapi/v1` stubs; the upstream source is the wire
  contract. If the source and the code disagree, the source wins. If a capability is
  missing upstream, fix it upstream first. The `depguard` linter enforces this.
- **Journal-first.** Persist intent before every side-effecting step. Resolve an
  ambiguous result by reading state, never by a blind retry.

## Releases

Pushing a `v*` tag runs the release workflow (`.github/workflows/release.yml`). It
publishes linux amd64/arm64 binaries, checksums, and a GitHub release with goreleaser
(`mise run release`). It also pushes the bridge and actor images to ghcr.io, tagged with
the version and its semver aliases, and the Helm chart as an OCI artifact at
`ghcr.io/fayusohenson/multica-substrate-chart` (version and appVersion stamped from the
tag; install reference ends in `/multica-substrate` because Helm appends the chart name
to the push path).

The bridge image does not compile. The binaries job stages the goreleaser
binaries (checksummed for the handoff) and the bridge job copies them into
the distroless base, so the release tarballs and the image carry identical
binaries — one toolchain, one set of ldflags, one version string — and the
arm64 build needs no QEMU emulation. The actor images build from their
Dockerfiles as before.

## Commits

Use a conventional subject (`feat:`, `fix:`, `docs:`, `test:`, `chore:`) and keep each
commit focused. Run the build, vet, test, and lint tasks before committing. Do not commit local cluster state
(`.state/.kubeconfig`, `.state/.kind-config.yaml`, `.state/.fixture-agent-image`) or a real
`deploy/env-secret.yaml`.

## Reporting issues

Include the bridge version (`multica-substrate version`), the Substrate and Multica
versions, the relevant config with secrets redacted, and the failing command's output.
