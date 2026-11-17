# Test-only image for the real-OpenCode integration suite (images/.../opencode-real
# is not a release image): the production actor image plus a localhost mock
# model and an entrypoint that starts both. OpenCode itself is the real v2.3.0
# binary baked into the production image; only the model is mocked, because a
# model is not what the suite exercises.
FROM golang:1.27@sha256:ec47ea3725fea0cc88f6de94919aef19f40f12fc1ec0e2d1b3426dbf15ecca04 AS build

WORKDIR /src
COPY mock-model/main.go mock-model/go.mod ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-s -w" -o /mock-model .

# Requires images/opencode:dev (mise run image-actor builds it).
FROM ghcr.io/fayusohenson/multica-substrate-actor-opencode:dev

# The base ends in USER opencode; everything these copies place is owned by
# opencode (execute/read bits are what matter, ownership keeps it unambiguous).
COPY --from=build --chown=1000:1000 /mock-model /mock-model
COPY --chown=1000:1000 mock-opencode.json /mock-opencode.json
COPY --chown=1000:1000 dead-opencode.json /dead-opencode.json
COPY --chmod=0755 --chown=1000:1000 entrypoint.sh /entrypoint.sh

# The template's model config selects /mock-opencode.json (live mock) or
# /dead-opencode.json (connection-refused provider error) via OPENCODE_CONFIG.
ENV OPENCODE_CONFIG=/mock-opencode.json
ENTRYPOINT ["/entrypoint.sh"]
CMD []
