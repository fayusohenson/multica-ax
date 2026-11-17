# The actor base MUST be digest-pinned for release builds: the operator's
# runtime digest pinning cannot detect a trojaned build input — only a pinned
# base can. `:dev` is for local iteration; record the base digest you build
# from (docker buildx imagetools inspect) and pass it here.
# ARG ACTOR_BASE_IMAGE=ghcr.io/fayusohenson/multica-substrate-actor-base@sha256:<64 hex>
ARG ACTOR_BASE_IMAGE=ghcr.io/fayusohenson/multica-substrate-actor-base:dev
FROM ${ACTOR_BASE_IMAGE}

# OpenCode V2 is pinned exactly. The npm platform tarball is the deterministic
# install: the install script is never fetched, and the tarball is verified
# against the sha512 from the npm registry metadata (dist.integrity), recorded
# below and re-verified against a downloaded copy at update time.
ARG OPENCODE_VERSION=2.3.0
ARG OPENCODE_SHA512_AMD64=f13dcaf0be8d7787d21b90528287ea86620343566fcc3659d89edb15507d44ad5de478ea876e0873181b730a6018a91dbc8b6b6b28b8465fb0ad29a1975ec516
ARG OPENCODE_SHA512_ARM64=d48175350143e66759ecd714f355227dd60054a10300ffc9d3bca56e01386404e68a74bba4e9f948e5d5cf23a4b8dd562dc0f35ee9e48eed21c3c86e838f304e
ARG TARGETARCH
# The base image ends in USER opencode; the install below writes
# /usr/local/bin, so it runs as root explicitly and the file ends back in
# USER opencode. Everything the runtime writes (/workspace, /home/opencode)
# stays owned by opencode.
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
 && opencode --version \
 && opencode --version | grep -q "${OPENCODE_VERSION}"

USER opencode

# Placeholder provider credentials, one per provider the config supports. They
# only make the provider "configured"; the egress rule replaces the header in
# flight at the gateway. A real key must never be baked into an image.
ENV ANTHROPIC_API_KEY=placeholder-injected-at-egress \
    OPENAI_API_KEY=placeholder-injected-at-egress \
    GEMINI_API_KEY=placeholder-injected-at-egress \
    GOOGLE_GENERATIVE_AI_API_KEY=placeholder-injected-at-egress \
    OPENROUTER_API_KEY=placeholder-injected-at-egress \
    MISTRAL_API_KEY=placeholder-injected-at-egress

# The listen address is CLI-only in V2. Auth (Basic, user "opencode") is enabled
# by the template-level OPENCODE_SERVER_PASSWORD; the bridge sets it per profile.
# The bridge's router ingress delivers to actor port 80 (arbitrary-port
# CONNECT is deliberately not part of the design), so the server binds 80 —
# the design doc's "OpenCode on 4096" was superseded by this contract; the
# fixture agent dual-listens on 80 and 4096 for the same reason.
# The base image runs as UID 1000, so binding 80 relies on unprivileged low
# ports being allowed in the sandbox (Docker >=20.10 sets
# net.ipv4.ip_unprivileged_port_start=0); verify on a real cluster after
# changing the base.
CMD ["opencode", "serve", "--hostname", "0.0.0.0", "--port", "80"]
