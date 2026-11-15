# Digest-pinned (bookworm-slim manifest list; verify with
# `docker buildx imagetools inspect debian:bookworm-slim` when updating).
FROM debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc

# Tooling every actor needs: git for checkouts, curl for downloads, and the CA
# bundle the trust-bundle volume does not replace. No SSH client: the design is
# HTTPS-only.
RUN apt-get update \
 && apt-get install -y --no-install-recommends git ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*

# The orchestrator's workspaceDir is /workspace; the image owns creating it.
RUN mkdir -p /workspace /etc/gitconfig.d
WORKDIR /workspace

COPY --chmod=0755 entrypoint.sh /entrypoint.sh
COPY --chmod=0644 00-multica-git.ini /etc/gitconfig.d/00-multica-git.ini

# No OPENCODE_HOSTNAME / OPENCODE_PORT: OpenCode V2 reads neither. The listen
# address is carried by the opencode image's CMD (`opencode serve --hostname ...
# --port ...`).
ENTRYPOINT ["/entrypoint.sh"]
