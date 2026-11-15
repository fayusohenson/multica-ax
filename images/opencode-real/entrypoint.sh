#!/bin/sh
# Start the localhost mock model, wait for its health probe, then serve OpenCode.
# Fail fast here: a dead mock model makes every turn fail with an opaque error.
set -eu

/mock-model -addr 127.0.0.1:8080 &

# curl ships in the actor base image; 15 one-second probes bound the wait.
tries=0
until curl -fsS http://127.0.0.1:8080/healthz >/dev/null 2>&1; do
  tries=$((tries + 1))
  if [ "$tries" -ge 15 ]; then
    echo "mock-model failed to start" >&2
    exit 1
  fi
  sleep 1
done

exec /usr/local/bin/opencode serve --hostname 0.0.0.0 --port 80
