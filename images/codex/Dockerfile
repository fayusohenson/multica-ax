# Release builds pass a digest-pinned base; :dev is for local builds only.
ARG ACTOR_BASE_IMAGE=ghcr.io/fayusohenson/multica-ax-actor-base:dev

# Build context: repo root (the runner and agent server build from this module).
FROM --platform=$BUILDPLATFORM golang:1.27@sha256:205c7636d74e0ffbe3d007162df7d74f859f5a8c8322dfb9f907977686c126cf AS go-build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/ax-task-runner ./cmd/ax-task-runner
COPY cmd/multica-agent-server ./cmd/multica-agent-server
COPY internal/agentapi ./internal/agentapi
COPY internal/agentserver ./internal/agentserver
RUN CGO_ENABLED=0 GOOS=linux GOARCH="${TARGETARCH}" \
    go build -trimpath -ldflags "-s -w" -o /ax-task-runner ./cmd/ax-task-runner \
 && CGO_ENABLED=0 GOOS=linux GOARCH="${TARGETARCH}" \
    go build -trimpath -ldflags "-s -w" -o /multica-agent-server ./cmd/multica-agent-server

FROM ${ACTOR_BASE_IMAGE}

# The static musl release binary, verified against the GitHub release asset
# sha256 digest. internal/agentserver/codex is written against this release.
ARG CODEX_VERSION=0.171.0
ARG CODEX_SHA256_AMD64=01baa2e47809f8597be5b2f8abd4e4dfe3fb5bcb6e504c2fbaaad97056c15e8d
ARG CODEX_SHA256_ARM64=bcf50b836385e51bd2976ab2bbe92b1b08a1cbe37712eb8dbe378aa78d24871c
ARG TARGETARCH
USER root
RUN case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
      amd64) cx_arch=x86_64; cx_sha="${CODEX_SHA256_AMD64}" ;; \
      arm64) cx_arch=aarch64; cx_sha="${CODEX_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH:-$(dpkg --print-architecture)}" >&2; exit 1 ;; \
    esac \
 && curl -fsSL -o /tmp/codex.tar.gz \
      "https://github.com/openai/codex/releases/download/rust-v${CODEX_VERSION}/codex-${cx_arch}-unknown-linux-musl.tar.gz" \
 && echo "${cx_sha}  /tmp/codex.tar.gz" | sha256sum -c - \
 && mkdir /tmp/codex-out \
 && tar -xzf /tmp/codex.tar.gz -C /tmp/codex-out \
 && install -m 0755 "/tmp/codex-out/codex-${cx_arch}-unknown-linux-musl" /usr/local/bin/codex \
 && rm -rf /tmp/codex.tar.gz /tmp/codex-out \
 && codex --version | grep -q "${CODEX_VERSION}"

# The runner is PID 1 (probes on :80, supervision, signal forwarding); the
# bridge sets the agent server as the task's command.
COPY --from=go-build --chmod=0755 /ax-task-runner /usr/local/bin/ax-task-runner
COPY --from=go-build --chmod=0755 /multica-agent-server /usr/local/bin/multica-agent-server-bin
COPY --chmod=0755 images/codex/multica-agent-server /usr/local/bin/multica-agent-server

USER agent

# The egress gateway replaces the auth header in flight; never bake a real key.
# `codex exec` authenticates with CODEX_API_KEY; OPENAI_API_KEY covers other
# tools (the harness also copies it to CODEX_API_KEY when that is unset).
ENV OPENAI_API_KEY=placeholder-injected-at-egress \
    CODEX_API_KEY=placeholder-injected-at-egress

# No CMD: the runner would parse it as flags. Binding :80 as UID 1000 relies on
# the runtime allowing unprivileged low ports (ip_unprivileged_port_start=0).
ENTRYPOINT ["/usr/local/bin/ax-task-runner"]
