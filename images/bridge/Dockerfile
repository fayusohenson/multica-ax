# The binary is prebuilt (goreleaser in release.yml, or .mise/tasks/image-bridge)
# and staged into the build context as multica-ax-linux-<arch>.
# The digest is the :nonroot variant (UID/GID 65532); keep it that way.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931

ARG TARGETARCH
# Explicit mode: artifact upload/download does not preserve it.
COPY --chmod=0755 multica-ax-linux-${TARGETARCH} /multica-ax
COPY LICENSE /licenses/multica-ax/LICENSE

EXPOSE 8085
ENTRYPOINT ["/multica-ax"]
