# Deploying multica-ax

Reference for the `multica-ax` chart
(`oci://ghcr.io/fayusohenson/multica-ax-chart/multica-ax`). Install steps:
[README](../README.md#quick-start); cluster prerequisites:
[`docs/installation.md`](../docs/installation.md); profiles, bindings and config rules:
[`docs/configuration.md`](../docs/configuration.md).

## Install

The chart expects the env Secret `<fullname>-env` (`multica-ax-env` for this
release name, as in `deploy/env-secret.example.yaml`) with `MULTICA_TOKEN`,
`MULTICA_AGENT_SERVER_PASSWORD` and, for Postgres, `JOURNAL_POSTGRES_URL`. Use
`env.existingSecret=<name>` for another name, or `env.create=true` with
`env.values.*` to render it from values. Without a Secret the pod stays in
`CreateContainerConfigError`.

Without Helm in the cluster, render with the [quick start](../README.md#quick-start) flags and apply:

```sh
helm template multica-ax deploy/helm/multica-ax --namespace multica-system <flags> \
  | kubectl apply -n multica-system -f -
```

`deploy/setup-job.example.yaml` runs `setup` with the release's ServiceAccount,
Secret and ConfigMap. Its names match a release named `multica-ax`.

## Notable values

| Value | Default | Notes |
|---|---|---|
| `image.digest` | `""` | Renders `repository@digest`. Use it in production. |
| `image.pullPolicy` | `""` | Empty: `IfNotPresent` for a digest, `Always` for a tag. |
| `replicaCount` | `1` | Values above 1 fail to render: one bridge per journal. |
| `journal.backend` | `sqlite` | SQLite is `/var/lib/multica-ax/journal/journal.db` on the PVC; `postgres` renders no PVC. |
| `credentials.namespace` | release namespace | A different namespace gets its own Secret Role. |
| `credentials.providerNamespace` | `ate-system` | Must match the credential provider's install namespace. |
| `routerTLS.enabled` | `true` | `false` drops the projected certificate and the `ATENET_ROUTER_*` env. |
| `networkPolicy.enabled` | `false` | Allows ingress to port 8085 only, from `networkPolicy.fromLabels` pods. |

Model endpoints and profiles live under `config.model_endpoints` and
`config.provider_profiles`; every option is in
[`docs/configuration.md`](../docs/configuration.md#profiles).

Changing `config.*` rolls the pods (`checksum/config`). With
`env.create=true` it also carries `checksum/secret-keys`, which hashes the
key names only. After rotating a Secret value, run
`kubectl rollout restart deployment/<fullname>`.

### Runtime user

The bridge image is distroless nonroot (UID/GID 65532), and the chart sets
`runAsNonRoot`, `fsGroup` 65532 and `RuntimeDefault` seccomp. `fsGroup` makes
the journal volume writable, and the bridge creates its own `0700` `journal/`
directory in it, so the volume's driver must support `fsGroup`. The root
filesystem is read-only, with an `emptyDir` at `/tmp`.

### Router TLS

With `routerTLS.enabled`, the chart projects the router CA
(`servicedns.podcert.ate.dev/identity`) and a client credential bundle
(`podidentity.podcert.ate.dev/identity`, ECDSA P-256) into
`/var/run/atenet-router`, and sets `ATENET_ROUTER_CA_FILE` and
`ATENET_ROUTER_CLIENT_CERT_FILE`. The bridge's ServiceAccount must be in
Substrate's `--ingress-allowed-spiffe-ids`
([installation](../docs/installation.md#kubernetes-and-agent-substrate)). The router
endpoint and overrides: [configuration](../docs/configuration.md#environment-and-config-file).
