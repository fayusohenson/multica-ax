# Test-only: the opencode actor image plus a localhost mock model, for the
# OpenCode integration tests against a mock model. Build context: repo root.

# Global ARG: FROM lines only see args declared before the first FROM.
ARG ACTOR_IMAGE=ghcr.io/fayusohenson/multica-ax-actor-opencode:dev

FROM --platform=$BUILDPLATFORM golang:1.27@sha256:205c7636d74e0ffbe3d007162df7d74f859f5a8c8322dfb9f907977686c126cf AS build
ARG TARGETARCH
WORKDIR /src
COPY images/opencode-mock-model/mock-model/go.mod images/opencode-mock-model/mock-model/main.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH="${TARGETARCH}" go build -trimpath -ldflags "-s -w" -o /mock-model .

FROM ${ACTOR_IMAGE}

COPY --from=build --chown=1000:1000 /mock-model /mock-model
COPY --chown=1000:1000 images/opencode-mock-model/mock-opencode.json /mock-opencode.json
COPY --chmod=0755 --chown=1000:1000 images/opencode-mock-model/multica-agent-server /usr/local/bin/multica-agent-server

ENV OPENCODE_CONFIG=/mock-opencode.json
