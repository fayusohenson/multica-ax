# Test-only image for test/integration: the agent server with the scripted
# fixture harness, supervised by the production runner. Build context: repo root.
FROM --platform=$BUILDPLATFORM golang:1.27@sha256:205c7636d74e0ffbe3d007162df7d74f859f5a8c8322dfb9f907977686c126cf AS build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/ax-task-runner ./cmd/ax-task-runner
COPY cmd/multica-agent-server ./cmd/multica-agent-server
COPY internal/agentapi ./internal/agentapi
COPY internal/agentserver ./internal/agentserver
RUN CGO_ENABLED=0 GOOS=linux GOARCH="${TARGETARCH}" go build -trimpath -ldflags "-s -w" \
      -o /out/multica-agent-server-bin ./cmd/multica-agent-server \
 && CGO_ENABLED=0 GOOS=linux GOARCH="${TARGETARCH}" go build -trimpath -ldflags "-s -w" \
      -o /out/ax-task-runner ./cmd/ax-task-runner

FROM debian:trixie-slim@sha256:a72b4433de1cf7d6bae0c4cee74d0547f58601a643b3375f070c51600d63b6b2

# The fixture's egress turns dial HTTPS upstreams.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build --chmod=0755 /out/ax-task-runner /out/multica-agent-server-bin /usr/local/bin/
COPY --chmod=0755 images/fixture/multica-agent-server /usr/local/bin/multica-agent-server
# The actor images' UID, which owns the workspace the bridge writes into.
RUN mkdir -p /workspace /var/lib/ax && chown 1000:1000 /workspace /var/lib/ax && chmod 0700 /var/lib/ax
USER 1000:1000
WORKDIR /workspace

# Same runner contract as the production images: the runner is PID 1, owns
# the probes on :80 and supervises the agent server on 4096.
EXPOSE 80 4096
ENTRYPOINT ["/usr/local/bin/ax-task-runner"]
