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

# The npm platform tarball, verified against the registry's dist.integrity sha512.
ARG OPENCODE_VERSION=2.3.0
ARG OPENCODE_SHA512_AMD64=f13dcaf0be8d7787d21b90528287ea86620343566fcc3659d89edb15507d44ad5de478ea876e0873181b730a6018a91dbc8b6b6b28b8465fb0ad29a1975ec516
ARG OPENCODE_SHA512_ARM64=d48175350143e66759ecd714f355227dd60054a10300ffc9d3bca56e01386404e68a74bba4e9f948e5d5cf23a4b8dd562dc0f35ee9e48eed21c3c86e838f304e
ARG TARGETARCH
USER root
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

# The runner is PID 1 (probes on :80, supervision, signal forwarding); the
# bridge sets the agent server as the task's command.
COPY --from=go-build --chmod=0755 /ax-runner /usr/local/bin/ax-runner
COPY --from=go-build --chmod=0755 /multica-agent-server /usr/local/bin/multica-agent-server-bin
COPY --chmod=0755 images/opencode/multica-agent-server /usr/local/bin/multica-agent-server

USER agent

# Placeholders that mark each provider as configured. The egress gateway
# replaces the auth header in flight; never bake a real key.
ENV ANTHROPIC_API_KEY=placeholder-injected-at-egress \
    OPENAI_API_KEY=placeholder-injected-at-egress \
    GEMINI_API_KEY=placeholder-injected-at-egress \
    GOOGLE_GENERATIVE_AI_API_KEY=placeholder-injected-at-egress \
    OPENROUTER_API_KEY=placeholder-injected-at-egress \
    MISTRAL_API_KEY=placeholder-injected-at-egress

# No models.opencode.ai catalog polling (the bundled snapshot stays) and no
# update checks; a turn needs only the model host.
ENV OPENCODE_DISABLE_MODELS_FETCH=1 \
    OPENCODE_DISABLE_AUTOUPDATE=1

# No CMD: the runner would parse it as flags. Binding :80 as UID 1000 relies on
# the runtime allowing unprivileged low ports (ip_unprivileged_port_start=0).
ENTRYPOINT ["/usr/local/bin/ax-runner"]
