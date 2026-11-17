# Bases are digest-pinned so the build is reproducible and a trojaned base
# cannot silently enter the supply chain. Update the digests deliberately, e.g.:
#   docker buildx imagetools inspect golang:1.27-bookworm
FROM golang:1.27-bookworm@sha256:4fa7c968ba93f1635670522dbb01a2c78150443e1385746924566079f36570ea AS build

ARG VERSION=dev
ARG COMMIT=unknown

WORKDIR /src
ENV CGO_ENABLED=0

# Dependencies first, so the module cache layer survives source edits.
COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN go build -trimpath -buildvcs=false \
      -ldflags "-s -w \
        -X github.com/fayusohenson/multica-substrate/internal/version.Version=${VERSION} \
        -X github.com/fayusohenson/multica-substrate/internal/version.Commit=${COMMIT}" \
      -o /out/multica-substrate ./cmd/multica-substrate

# nonroot: the bridge runs as UID/GID 65532 by default (the chart and raw
# manifests set matching podSecurityContext values and an initContainer chowns
# the SQLite journal volume — see deploy/README.md, "Runtime user"). The
# digest IS the :nonroot variant (Config.User=65532); the tag is documentation,
# the digest governs. Never swap it for the root variant.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931

COPY --from=build /out/multica-substrate /multica-substrate
COPY LICENSE /licenses/multica-substrate/LICENSE

EXPOSE 8085
ENTRYPOINT ["/multica-substrate"]
