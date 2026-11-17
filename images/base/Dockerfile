# The actor base MUST be digest-pinned for release builds: the operator's
# runtime digest pinning cannot detect a trojaned build input — only a pinned
# base can. `:dev` is for local iteration; record the base digest you build
# from (docker buildx imagetools inspect) and pass it here.
# ARG ACTOR_BASE_IMAGE=ghcr.io/fayusohenson/multica-substrate-actor-base@sha256:<64 hex>
ARG ACTOR_BASE_IMAGE=ghcr.io/fayusohenson/multica-substrate-actor-base:dev
FROM ${ACTOR_BASE_IMAGE}

ARG TARGETARCH

# Tooling every actor needs. git/curl/ca-certificates for checkouts and
# downloads; jq/ripgrep/unzip/zip/less/procps/tmux for the everyday CLI
# surface agents expect; make/gcc/g++/pkg-config so native module builds
# (node-gyp, C extensions) work out of the box. shellcheck for shell
# verification. No SSH client: the design is HTTPS-only. No editors: agents
# use their own edit tools. Everything else is mise-installed on demand
# through the egress gateway.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      git ca-certificates curl jq unzip zip less procps \
      make gcc g++ pkg-config ripgrep shellcheck tmux \
 && rm -rf /var/lib/apt/lists/*

# mise: the runtime self-serve escape hatch and the build-time installer for
# the core toolchains. Version- and checksum-pinned like every binary in this
# image (release asset digests from the GitHub release API).
ARG MISE_VERSION=2026.11.9
ARG MISE_SHA256_AMD64=23ba592fcbc61f057e2b82c1eafd085832712ba0c759b714ca16cd06babca378
ARG MISE_SHA256_ARM64=cf2900bfb4279f8d8f8a19d5c27bf1bde826b3e742182f3f67511c588498c786
RUN case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
      amd64) mise_arch=x64; mise_sha="${MISE_SHA256_AMD64}" ;; \
      arm64) mise_arch=arm64; mise_sha="${MISE_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH:-$(dpkg --print-architecture)}" >&2; exit 1 ;; \
    esac \
 && curl -fsSL -o /tmp/mise.tar.gz \
      "https://github.com/jdx/mise/releases/download/v${MISE_VERSION}/mise-v${MISE_VERSION}-linux-${mise_arch}.tar.gz" \
 && echo "${mise_sha}  /tmp/mise.tar.gz" | sha256sum -c - \
 && mkdir /tmp/mise-out \
 && tar -xzf /tmp/mise.tar.gz -C /tmp/mise-out \
 && install -m 0755 /tmp/mise-out/mise/bin/mise /usr/local/bin/mise \
 && rm -rf /tmp/mise-out /tmp/mise.tar.gz

# The core toolchains are baked at build time from exact pins — the actor
# never needs the network to build or test, and the versions are part of the
# image contract. mise verifies each artifact against its upstream checksums
# (node SHASUMS256 + GPG, python-build-standalone SHA256SUMS + attestations,
# Go .sha256). Runtime installs (a repo's mise.toml, `mise use`) still work:
# they land in the user data dir, not here. Install tracking is off: the
# sandbox phones no one.
ARG NODE_VERSION=22.23.5
ARG PYTHON_VERSION=3.12.16
ARG GO_VERSION=1.27.4
RUN mkdir -p /etc/mise \
 && printf '[settings]\nuse_versions_host_track = false\n\n[tools]\nnode = "%s"\npython = "%s"\ngo = "%s"\n' \
      "${NODE_VERSION}" "${PYTHON_VERSION}" "${GO_VERSION}" > /etc/mise/config.toml

# Shims come first on PATH: a tool the agent installs with mise wins; the
# baked version is the fallback. Works in non-interactive shells (no
# activation needed).
ENV MISE_DATA_DIR=/home/opencode/.local/share/mise \
    MISE_USE_VERSIONS_HOST_TRACK=0 \
    PATH="/home/opencode/.local/share/mise/shims:${PATH}"

# The actor server runs as a non-root user. The sandbox is the enforcement
# boundary; this is defense-in-depth inside it (the entrypoint's
# `git config --global` then lands in /home/opencode/.gitconfig, because Docker
# derives HOME from the USER's passwd entry).
RUN useradd --uid 1000 --user-group --create-home --home-dir /home/opencode --shell /usr/sbin/nologin opencode

# The orchestrator's workspaceDir is /workspace; the image owns creating it.
RUN mkdir -p /workspace /etc/gitconfig.d /opt/multica/skills \
 && chown opencode:opencode /workspace
WORKDIR /workspace

# The multica CLI: the actor's way back to the Multica API (comments, issue
# updates, attachment downloads). The server URL and a placeholder token are
# injected as template env; the egress gateway replaces the CLI's
# Authorization header in flight with the run's task-scoped credential, so no
# real token ever enters the sandbox. Checksums are the per-asset values in
# the release's checksums.txt.
ARG MULTICA_CLI_VERSION=0.10.0
ARG MULTICA_CLI_SHA256_AMD64=bbb3b89ddc44dcbfbef11a0f6ce17bcf4b8ca951d21bb14e77a907b68f4cc1a7
ARG MULTICA_CLI_SHA256_ARM64=7ea1e7862e3cdeb02c7ed6eb2518a0aa4caafe5a47c60e3857cc07b7d19d4a72
RUN case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
      amd64) mc_sha="${MULTICA_CLI_SHA256_AMD64}" ;; \
      arm64) mc_sha="${MULTICA_CLI_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH:-$(dpkg --print-architecture)}" >&2; exit 1 ;; \
    esac \
 && curl -fsSL -o /tmp/multica.tar.gz \
      "https://github.com/multica-ai/multica/releases/download/v${MULTICA_CLI_VERSION}/multica-cli-${MULTICA_CLI_VERSION}-linux-${TARGETARCH:-$(dpkg --print-architecture)}.tar.gz" \
 && echo "${mc_sha}  /tmp/multica.tar.gz" | sha256sum -c - \
 && mkdir /tmp/multica-out \
 && tar -xzf /tmp/multica.tar.gz -C /tmp/multica-out \
 && install -m 0755 /tmp/multica-out/multica /usr/local/bin/multica \
 && rm -rf /tmp/multica.tar.gz /tmp/multica-out \
 && command -v multica

# gh: the GitHub CLI for the PR workflow the issues ask for. Checksums are
# the per-asset values in the release's checksums.txt.
ARG GH_VERSION=2.104.0
ARG GH_SHA256_AMD64=98cb101ad87dbbd3f6b2f2bfcbd43197ccd07643140121d8a9cfaa91eadbc24e
ARG GH_SHA256_ARM64=cb34cefc6f4e77b90731374a2b737516bb8f3033c6ca46aa949e5344f68069e3
RUN case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
      amd64) gh_arch=amd64; gh_sha="${GH_SHA256_AMD64}" ;; \
      arm64) gh_arch=arm64; gh_sha="${GH_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH:-$(dpkg --print-architecture)}" >&2; exit 1 ;; \
    esac \
 && curl -fsSL -o /tmp/gh.tar.gz \
      "https://github.com/cli/cli/releases/download/v${GH_VERSION}/gh_${GH_VERSION}_linux_${gh_arch}.tar.gz" \
 && echo "${gh_sha}  /tmp/gh.tar.gz" | sha256sum -c - \
 && mkdir /tmp/gh-out \
 && tar -xzf /tmp/gh.tar.gz -C /tmp/gh-out \
 && install -m 0755 "/tmp/gh-out/gh_${GH_VERSION}_linux_${gh_arch}/bin/gh" /usr/local/bin/gh \
 && rm -rf /tmp/gh.tar.gz /tmp/gh-out \
 && gh --version

# Install the pinned toolchains as the actor user (shims + installs land in
# the data dir the actor's own installs will extend), then prune the build's
# download/cache dirs and the Go tree's docs/test corpus. ~70 MB of files no
# agent ever reads.
USER opencode
RUN mise install \
 && rm -rf "${MISE_DATA_DIR}/downloads" "${HOME}/.cache/mise" \
 && go_root="$(mise where go)" \
 && rm -rf "${go_root}/test" "${go_root}/doc" "${go_root}/api" \
 && mise --version \
 && node --version && python3 --version && go version

# Image-baked skills: how to use the multica CLI against the task credential
# and what the sandbox contains. The bridge appends this directory to the
# workspace opencode.json "skills" list every run (after the per-run agent
# skills, which win name collisions).
COPY skills/ /opt/multica/skills/

COPY --chmod=0755 entrypoint.sh /entrypoint.sh
COPY --chmod=0644 00-multica-git.ini /etc/gitconfig.d/00-multica-git.ini

# No OPENCODE_HOSTNAME / OPENCODE_PORT: OpenCode V2 reads neither. The listen
# address is carried by the opencode image's CMD (`opencode serve --hostname ...
# --port ...`).
ENTRYPOINT ["/entrypoint.sh"]
