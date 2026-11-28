# Security policy

## Supported versions

Only the latest release and `main` receive fixes.

## How to report a vulnerability

Do not open a public issue for a security problem.

Use GitHub private vulnerability reporting: open
https://github.com/fayusohenson/multica-ax/security/advisories/new

Include the bridge version (`multica-ax version`) or image digest, your
Kubernetes, Multica, Agent Substrate and AX versions, reproduction steps and
impact. Redact secrets from logs and config.

## What happens next

- We confirm your report within three business days.
- We prepare a fix on a private branch.
- We publish the fix in a patch release and a security advisory.
- We credit you in the advisory by default. Tell us if you want to stay
  anonymous.

## Scope

In scope:

- The bridge and operator binaries and their images.
- The actor images in `images/`.
- The Helm charts and examples in `deploy/`.
- The CI workflows in `.github/workflows/`.

Out of scope:

- Multica, Agent Substrate, and AX (google/ax) upstream. Report those
  problems to them.
- The agent CLIs inside the actor images (OpenCode, Claude Code, Codex).
  Report those problems to their vendors. `multica-agent-server`, which
  drives them, is in scope.
- Social engineering and attacks that need physical access.
- Reports from automated scanners without a working exploit or a clear
  impact.

## Hardening rules

These rules are security controls, not style rules. A change that weakens
one needs a security review in the pull request.

- No credentials in the repo, logs, or journal. Never commit a real token,
  key, or password. The journal stores no task content; keep it that way.
- Never weaken TLS. No `InsecureSkipVerify`, no silent downgrade, and no
  plaintext transport except to ax-server, which serves only plaintext gRPC
  (`internal/ax/dial.go`), and an `http://` Multica server URL on loopback for
  local development.
  Missing or unparseable certificate files are hard errors. The `tls-guard`
  task blocks `InsecureSkipVerify` and plaintext gRPC credentials in CI.
- Pure Go, no cgo. The bridge builds with `CGO_ENABLED=0` and the runtime
  images are static.
- Digest-pin base images. Verify the digest by hand when you update one.
- Digest-pin every binary and checksum-verify every artifact the actor image
  downloads (the harness CLIs, mise, the multica CLI, the runtimes mise
  installs).
- The `developer` network preset is a convenience, not an exfiltration
  boundary: a task can send data to any allowed registry. Never add a
  credential-injecting rule for a preset host. `locked` keeps credentialed
  rules only.
