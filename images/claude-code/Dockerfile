# Release builds pass a digest-pinned base; :dev is for local builds only.
ARG ACTOR_BASE_IMAGE=ghcr.io/fayusohenson/multica-ax-actor-base:dev

# Build context: repo root (the runner and agent server build from this module).
FROM --platform=$BUILDPLATFORM golang:1.27@sha256:205c7636d74e0ffbe3d007162df7d74f859f5a8c8322dfb9f907977686c126cf AS go-build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/ax-runner ./cmd/ax-runner
COPY cmd/multica-agent-server ./cmd/multica-agent-server
COPY internal/agentapi ./internal/agentapi
COPY internal/agentserver ./internal/agentserver
RUN CGO_ENABLED=0 GOOS=linux GOARCH="${TARGETARCH}" \
    go build -trimpath -ldflags "-s -w" -o /ax-runner ./cmd/ax-runner \
 && CGO_ENABLED=0 GOOS=linux GOARCH="${TARGETARCH}" \
    go build -trimpath -ldflags "-s -w" -o /multica-agent-server ./cmd/multica-agent-server

FROM ${ACTOR_BASE_IMAGE}

# The native release binary, verified against the sha256 in that release's
# manifest.json.
ARG CLAUDE_CODE_VERSION=2.1.323
ARG CLAUDE_CODE_SHA256_AMD64=604d29a6869409106b6a1110bdadcc8b72e8654a5a865d23258f938a696e348e
ARG CLAUDE_CODE_SHA256_ARM64=452dddff140b5caf00a5410333a3d6db82c73ea2dec74b1541fae18e97d47dca
ARG TARGETARCH
USER root
RUN case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
      amd64) cc_arch=x64; cc_sha="${CLAUDE_CODE_SHA256_AMD64}" ;; \
      arm64) cc_arch=arm64; cc_sha="${CLAUDE_CODE_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH:-$(dpkg --print-architecture)}" >&2; exit 1 ;; \
    esac \
 && curl -fsSL -o /tmp/claude \
      "https://storage.googleapis.com/claude-code-dist-86c565f3-f756-42ad-8dfa-d59b1c096819/claude-code-releases/${CLAUDE_CODE_VERSION}/linux-${cc_arch}/claude" \
 && echo "${cc_sha}  /tmp/claude" | sha256sum -c - \
 && install -m 0755 /tmp/claude /usr/local/bin/claude \
 && rm -f /tmp/claude \
 && claude --version | grep -q "${CLAUDE_CODE_VERSION}"

# The runner is PID 1 (probes on :80, supervision, signal forwarding); the
# bridge sets the agent server as the task's command.
COPY --from=go-build --chmod=0755 /ax-runner /usr/local/bin/ax-runner
COPY --from=go-build --chmod=0755 /multica-agent-server /usr/local/bin/multica-agent-server-bin
COPY --chmod=0755 images/claude-code/multica-agent-server /usr/local/bin/multica-agent-server

USER agent

# The egress gateway replaces the auth header in flight; never bake a real key.
ENV ANTHROPIC_API_KEY=placeholder-injected-at-egress \
    DISABLE_AUTOUPDATER=1 \
    CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 \
    CLAUDE_CODE_DISABLE_OFFICIAL_MARKETPLACE_AUTOINSTALL=1

# No CMD: the runner would parse it as flags. Binding :80 as UID 1000 relies on
# the runtime allowing unprivileged low ports (ip_unprivileged_port_start=0).
ENTRYPOINT ["/usr/local/bin/ax-runner"]
