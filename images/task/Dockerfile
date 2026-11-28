# The task image: every harness CLI in one image, so a node caches one image.
# The bridge picks the harness per task with MULTICA_AGENT_HARNESS.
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
    go build -trimpath -ldflags "-s -w" -o /ax-runner ./cmd/ax-runner
RUN CGO_ENABLED=0 GOOS=linux GOARCH="${TARGETARCH}" \
    go build -trimpath -ldflags "-s -w" -o /multica-agent-server ./cmd/multica-agent-server

FROM ${ACTOR_BASE_IMAGE}

ARG TARGETARCH
USER root

# Layers run from least to most often bumped: OpenCode, Codex, Claude Code,
# then this repo's binaries.

# OpenCode: the npm platform tarball, verified against the registry's
# dist.integrity sha512.
ARG OPENCODE_VERSION=2.3.0
ARG OPENCODE_SHA512_AMD64=f13dcaf0be8d7787d21b90528287ea86620343566fcc3659d89edb15507d44ad5de478ea876e0873181b730a6018a91dbc8b6b6b28b8465fb0ad29a1975ec516
ARG OPENCODE_SHA512_ARM64=d48175350143e66759ecd714f355227dd60054a10300ffc9d3bca56e01386404e68a74bba4e9f948e5d5cf23a4b8dd562dc0f35ee9e48eed21c3c86e838f304e
RUN case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
      amd64) oc_arch=x64; oc_sha512="${OPENCODE_SHA512_AMD64}" ;; \
      arm64) oc_arch=arm64; oc_sha512="${OPENCODE_SHA512_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH:-$(dpkg --print-architecture)}" >&2; exit 1 ;; \
    esac \
 && curl -fsSL -o /tmp/opencode.tgz \
      "https://registry.npmjs.org/@opencode/cli-linux-${oc_arch}/-/cli-linux-${oc_arch}-${OPENCODE_VERSION}.tgz" \
 && echo "${oc_sha512}  /tmp/opencode.tgz" | sha512sum -c - \
 && tar -xzf /tmp/opencode.tgz -C /tmp package/bin/opencode \
 && install -m 0755 /tmp/package/bin/opencode /usr/local/bin/opencode \
 && rm -rf /tmp/opencode.tgz /tmp/package \
 && opencode --version | grep -q "${OPENCODE_VERSION}"

# Codex: the static musl release binary, verified against the GitHub release
# asset sha256 digest. internal/agentserver/codex is written against this release.
ARG CODEX_VERSION=0.171.0
ARG CODEX_SHA256_AMD64=01baa2e47809f8597be5b2f8abd4e4dfe3fb5bcb6e504c2fbaaad97056c15e8d
ARG CODEX_SHA256_ARM64=bcf50b836385e51bd2976ab2bbe92b1b08a1cbe37712eb8dbe378aa78d24871c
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

# Claude Code: the native release binary, verified against the sha256 in that
# release's manifest.json.
ARG CLAUDE_CODE_VERSION=2.1.323
ARG CLAUDE_CODE_SHA256_AMD64=604d29a6869409106b6a1110bdadcc8b72e8654a5a865d23258f938a696e348e
ARG CLAUDE_CODE_SHA256_ARM64=452dddff140b5caf00a5410333a3d6db82c73ea2dec74b1541fae18e97d47dca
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
COPY --chmod=0755 images/task/multica-agent-server /usr/local/bin/multica-agent-server

USER agent

# Placeholders that mark each provider as configured. The egress gateway
# replaces the auth header in flight; never bake a real key.
ENV ANTHROPIC_API_KEY=placeholder-injected-at-egress \
    OPENAI_API_KEY=placeholder-injected-at-egress \
    GEMINI_API_KEY=placeholder-injected-at-egress \
    GOOGLE_GENERATIVE_AI_API_KEY=placeholder-injected-at-egress \
    OPENROUTER_API_KEY=placeholder-injected-at-egress \
    MISTRAL_API_KEY=placeholder-injected-at-egress

# No update checks or nonessential traffic (OpenCode keeps its bundled
# models catalog snapshot); a turn needs only the model host.
ENV DISABLE_AUTOUPDATER=1 \
    CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 \
    CLAUDE_CODE_DISABLE_OFFICIAL_MARKETPLACE_AUTOINSTALL=1 \
    OPENCODE_DISABLE_MODELS_FETCH=1 \
    OPENCODE_DISABLE_AUTOUPDATE=1

# No CMD: the runner would parse it as flags. Binding :80 as UID 1000 relies on
# the runtime allowing unprivileged low ports (ip_unprivileged_port_start=0).
ENTRYPOINT ["/usr/local/bin/ax-runner"]
