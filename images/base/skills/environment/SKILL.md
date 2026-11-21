---
name: environment
description: What the Multica sandbox contains — baked toolchains, mise for extra tools, network reach, and egress rules. Use when deciding which tools to use or install for a build, test, or verification step.
---

# The Multica sandbox

A gVisor/microVM actor on the operator's cluster. Work happens in
`/workspace` (the repo clone). Egress is HTTPS-only and deny-by-default:
requests only reach hosts the runtime's egress policy allows.

## Preinstalled (no network needed)

- `git`, `gh`, `curl`, `jq`, `rg`, `make`, `gcc`/`g++`, `pkg-config`, `shellcheck`, `tmux`
- Node.js, Python, Go — exact versions pinned in the image (`mise ls`)
- the `multica` CLI (see the `multica` skill for the API callback path)

## Installing more tools

`mise` manages additional tool versions on demand:

```sh
mise use terraform@latest     # adds terraform for this workspace
mise ls-remote python         # discover versions
```

Installs land in the actor's data dir and survive suspend/resume on this
actor, but are not part of the image.

## Network reach

With the default `developer` network profile: npm, PyPI, the Go module proxy,
crates.io, RubyGems, the Debian repositories (`apt-get` works), GitHub, and
mise's version host are reachable — builds and dependency installs work out
of the box. Anything else needs an operator egress rule; when a request fails
with a connection error, the host is not allowlisted, and no flag changes
that. No SSH: git works over HTTPS only.
