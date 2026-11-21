FROM debian:trixie-slim@sha256:a72b4433de1cf7d6bae0c4cee74d0547f58601a643b3375f070c51600d63b6b2

ARG TARGETARCH

# No SSH client: git is HTTPS-only. Everything else is installed on demand with
# mise through the egress gateway.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      git ca-certificates curl jq unzip zip less procps \
      make gcc g++ pkg-config ripgrep shellcheck tmux \
 && rm -rf /var/lib/apt/lists/*

# Checksums are the release asset digests.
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

# Baked toolchains, so a run never needs the network to build or test. mise
# verifies each artifact against its upstream checksums.
ARG NODE_VERSION=22.23.5
ARG PYTHON_VERSION=3.12.16
ARG GO_VERSION=1.27.4
RUN mkdir -p /etc/mise \
 && printf '[settings]\nuse_versions_host_track = false\n\n[tools]\nnode = "%s"\npython = "%s"\ngo = "%s"\n' \
      "${NODE_VERSION}" "${PYTHON_VERSION}" "${GO_VERSION}" > /etc/mise/config.toml

# Shims first: a tool the agent installs with mise wins over the baked one.
ENV MISE_DATA_DIR=/home/agent/.local/share/mise \
    MISE_USE_VERSIONS_HOST_TRACK=0 \
    PATH="/home/agent/.local/share/mise/shims:${PATH}"

RUN useradd --uid 1000 --user-group --create-home --home-dir /home/agent --shell /usr/sbin/nologin agent \
 && mkdir -p /workspace /var/lib/ax /etc/gitconfig.d /opt/multica/skills \
 && chown agent:agent /workspace /var/lib/ax \
 && chmod 0700 /var/lib/ax
WORKDIR /workspace

# The multica CLI reaches the Multica API with a placeholder token; the egress
# gateway injects the run's task-scoped credential.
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

# Installed as the actor user so later `mise use` installs land in the same
# data dir. The Go docs and test corpus are ~70 MB no agent reads.
USER agent
RUN mise install \
 && rm -rf "${MISE_DATA_DIR}/downloads" "${HOME}/.cache/mise" \
 && go_root="$(mise where go)" \
 && rm -rf "${go_root}/test" "${go_root}/doc" "${go_root}/api" \
 && mise --version \
 && node --version && python3 --version && go version

# The bridge lists this directory after the run's own skills on every run;
# the harness writes both into its native config.
COPY skills/ /opt/multica/skills/
COPY --chmod=0755 entrypoint.sh /entrypoint.sh
COPY --chmod=0644 00-multica-git.ini /etc/gitconfig.d/00-multica-git.ini

ENTRYPOINT ["/entrypoint.sh"]
