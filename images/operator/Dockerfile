# The binary is prebuilt by goreleaser in release.yml and staged into the build
# context as multica-ax-operator-linux-<arch>.
# The digest is the :nonroot variant (UID/GID 65532); keep it that way.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931

ARG TARGETARCH
# Explicit mode: artifact upload/download does not preserve it.
COPY --chmod=0755 multica-ax-operator-linux-${TARGETARCH} /multica-ax-operator
COPY LICENSE /licenses/multica-ax/LICENSE

EXPOSE 8080 8081
ENTRYPOINT ["/multica-ax-operator"]
