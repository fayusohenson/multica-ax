# Test-only OpenCode V2 fixture used by test/integration. Not a release image.
# Digest-pinned (golang manifest list; verify with
# `docker buildx imagetools inspect golang:1.27` when updating).
FROM golang:1.27@sha256:ec47ea3725fea0cc88f6de94919aef19f40f12fc1ec0e2d1b3426dbf15ecca04 AS build

WORKDIR /src
COPY main.go /src/main.go
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-s -w" -o /fixture-agent ./main.go

# Digest-pinned; debian13 (trixie) is the current distroless base. Verify with
# `docker buildx imagetools inspect gcr.io/distroless/static-debian13` when
# updating. The digest IS the :nonroot variant (Config.User=65532); the tag is
# documentation, the digest governs.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931

# The fixture talks HTTPS to the egress gateway upstream; keep CA roots.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /fixture-agent /fixture-agent

# atenet-router's normal-HTTPS ingress forwards to port 80, while the OpenCode
# contract is port 4096. The fixture listens on both.
EXPOSE 80 4096

WORKDIR /workspace
ENTRYPOINT ["/fixture-agent"]
