# Contributing

Start with [`docs/architecture.md`](docs/architecture.md).

## Prerequisites

- [mise](https://mise.jdx.dev/). `mise install` installs the pinned Go,
  golangci-lint, actionlint, goreleaser, helm, kind and kubectl from
  `.mise/config.toml`.
- Docker, for the images and the integration suite.
- shellcheck, for the task and image scripts.

## Build and test

```sh
mise run build          # bin/multica-ax
mise run vet
mise run test           # go test -race ./...
mise run test-postgres  # Postgres journal tests against a throwaway container
mise run lint
mise run tls-guard
mise run actionlint
mise run image-opencode # actor base and opencode images
mise run image-claude-code
mise run image-codex
mise run image-opencode-mock-model # opencode with a mock model, for the kind suite
mise run image-fixture  # fixture-harness test image
mise run image-bridge
mise run image-operator
mise run generate       # after changing api/ or controller RBAC markers; CI checks it
```

Before a pull request, `build`, `vet`, `test`, `lint`, `tls-guard`,
`actionlint` and `gofmt -l .` must pass. Changes to `internal/journal` also need
`test-postgres`.

## Integration suite

The suite is behind the `integration` build tag and needs a kind cluster with
Substrate and AX installed:

```sh
mise run kind-up
KUBECONFIG="$PWD/.state/.kubeconfig" mise run integration
mise run kind-down
```

`kind-up` clones Substrate and `google/ax` at their pinned commits
(`SUBSTRATE_REF`, `AX_REF`) into `.state/src/`; set `SUBSTRATE_SRC` or `AX_SRC` to
use your own checkouts. It creates a kind cluster (`KIND_NODE_IMAGE`, default
`kindest/node:v1.37.0`) with a local registry, installs Substrate
(`INTEGRATION_SUBSTRATE_IMAGE_TAG` uses published images), a gVisor WorkerPool and
AX in namespace `ax-it` (not AX's default `ax-system`, so nothing relies on a
default endpoint), and builds and pushes the test images. Their digest-pinned
references land in `.state/`; `INTEGRATION_{FIXTURE,OPENCODE_MOCK_MODEL,CLAUDE_CODE,CODEX}_IMAGE` override them.

`kind-up` also installs a real Multica server, the published chart pinned by
`MULTICA_CHART_VERSION` (`0.13.0`, app v0.13.0), into namespace `multica`
(`INTEGRATION_MULTICA_NAMESPACE`) with Postgres, no ingress, no frontend replica
and a fixed dev login code. `mise run kind-multica` (re)installs it alone into
the existing cluster, and `INTEGRATION_MULTICA=0` skips it. The
`TestRealMultica*` contract tests reach it through a loopback port-forward and
check that the bridge registers one online cloud runtime per profile with the
harness's provider, that an issue assigned to an agent on that runtime is
claimed and run on the fixture image to a completed task with its transcript,
usage and an `in_review` issue, and that deregistering takes the runtimes
offline. The other tests use a fake Multica server.

Useful settings: `KIND_CLUSTER_NAME`, `INTEGRATION_KUBE_CONTEXT`,
`INTEGRATION_ATESPACE`, `INTEGRATION_CREDENTIAL_NAMESPACE`,
`INTEGRATION_AX_NAMESPACE`, `INTEGRATION_WORKER_REPLICAS`, `INTEGRATION_WORKER_CPU`
(default 1), `INTEGRATION_WORKER_MEMORY` (default `2Gi`) and
`INTEGRATION_EGRESS_URL` (default `https://httpbin.org/anything`).

The `TestRealModel*` tests run the claude-code and codex images against a
real model. They are opt-in: set `INTEGRATION_REAL_MODELS=1` and the model key
(`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`); `INTEGRATION_CLAUDE_CODE_MODEL` and
`INTEGRATION_CODEX_MODEL` override the models. To use one gateway such as a
LiteLLM proxy for both, set `INTEGRATION_MODEL_GATEWAY` to its bare https
hostname and `INTEGRATION_MODEL_GATEWAY_KEY` to its key; set the model
variables to the gateway's model names. A harness can use its own gateway:
`INTEGRATION_CLAUDE_CODE_MODEL_GATEWAY` (for an Anthropic-compatible host) and
`INTEGRATION_CODEX_MODEL_GATEWAY` win over the shared one, each with an optional
`_KEY` that wins over the shared key. Their tasks need 2 CPUs and 2048 MiB,
more than the default worker, so create the cluster with
`INTEGRATION_WORKER_CPU=3 INTEGRATION_WORKER_MEMORY=3Gi mise run kind-up`. Each run
gets a 15-minute deadline (`INTEGRATION_REAL_MODEL_DEADLINE`), so pass `go test`
a `-timeout` above twice that.

When no cluster is reachable, the tests skip with a message that names the
missing prerequisite. CI runs the suite on pushes to `main` that touch its
inputs, and fails if any test other than `TestRealModel*` skipped.

## Ground rules

The security rules (credentials, TLS, cgo, image pinning) are in
[`SECURITY.md`](SECURITY.md). CI enforces them.

- **No upstream internals.** Do not import `github.com/multica-ai/*` or
  `github.com/agent-substrate/substrate` (`depguard` rejects them); use
  `internal/multicaclient` and the released `go.ate.dev/substrate` types. If
  something is missing upstream, fix it upstream.
- Design rules (journal first, fail at load):
  [`docs/architecture.md`](docs/architecture.md#key-design-decisions).

## Releases

Pushing a `v*` tag runs `.github/workflows/release.yml`. goreleaser
publishes linux amd64/arm64 binaries and the GitHub release. The bridge and
operator images copy those same binaries. The actor images are built from
their Dockerfiles. Both Helm charts are pushed to
`oci://ghcr.io/fayusohenson/<chart>-chart`, versioned from the tag.

## Commits

Use conventional subjects (`feat:`, `fix:`, `docs:`, `test:`, `chore:`) and
keep each commit focused. Never commit `.state/` or a filled-in
`deploy/env-secret.yaml`.

## Reporting issues

Include the bridge version (`multica-ax version`), the Kubernetes, Multica,
Substrate and AX versions, the relevant config with secrets redacted, and the
output of the failing command.
