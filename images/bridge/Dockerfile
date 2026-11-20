# The bridge binary is built once per arch by goreleaser (the release
# workflow's binaries job) and staged into the build context as
# multica-substrate-linux-<arch>. The image never compiles: one toolchain and
# one set of ldflags produce both the tarball binaries and the image binary,
# and the arm64 build is a native cross-compile instead of a whole toolchain
# emulated under QEMU. Staging happens in .github/workflows/release.yml
# (release tags) or .mise/tasks/image-bridge (local dev, host arch only).
#
# nonroot: the bridge runs as UID/GID 65532 by default (the chart and raw
# manifests set matching podSecurityContext values and an initContainer chowns
# the SQLite journal volume — see deploy/README.md, "Runtime user"). The
# digest IS the :nonroot variant (Config.User=65532); the tag is documentation,
# the digest governs. Never swap it for the root variant.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931

# BuildKit populates TARGETARCH from --platform (the host arch for a plain
# local docker build). The chmod is explicit because the staged file's mode
# is not guaranteed to survive an artifact upload/download.
ARG TARGETARCH
COPY --chmod=0755 multica-substrate-linux-${TARGETARCH} /multica-substrate
COPY LICENSE /licenses/multica-substrate/LICENSE

EXPOSE 8085
ENTRYPOINT ["/multica-substrate"]
