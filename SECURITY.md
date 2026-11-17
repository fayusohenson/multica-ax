# Security policy

This project handles credentials and workload traffic. Security reports get
priority.

## Supported versions

We support the latest release and the current state of the `main` branch.
Older releases do not get fixes. Upgrade before you report a problem with an
old release.

## How to report a vulnerability

Do not open a public issue for a security problem.

Use GitHub private vulnerability reporting: open
https://github.com/fayusohenson/multica-substrate/security/advisories/new

Give us this information:

- The bridge version (`multica-substrate version`) or the image digest.
- Your environment: Kubernetes version, Multica version, Substrate version.
- Steps that reproduce the problem.
- The impact you see.

Send logs and config with all secrets redacted.

## What happens next

- We confirm your report within three business days.
- We prepare a fix on a private branch.
- We publish the fix in a patch release and a security advisory.
- We credit you in the advisory by default. Tell us if you want to stay
  anonymous.

## Scope

In scope:

- The bridge binary and its Docker images.
- The actor images in `images/`.
- The Helm chart and the raw manifests in `deploy/`.
- The CI workflows in `.github/workflows/`.

Out of scope:

- Multica and Agent Substrate upstream. Report those problems to them.
- The OpenCode binary inside the actor images. Report those problems to
  OpenCode.
- Social engineering and attacks that need physical access.
- Reports from automated scanners without a working exploit or a clear
  impact.

## Hardening rules

These rules are security controls, not style rules. A change that weakens
one needs a security review in the pull request.

- No credentials in the repo, logs, or journal. Never commit a real token,
  key, or password. The journal sanitizes payloads; do not bypass it.
- Never weaken TLS. No `InsecureSkipVerify`, no plaintext credential
  transport outside the loopback path in the adapter, no silent downgrade.
  Missing or unparseable certificate files are hard errors. The `tls-guard`
  task enforces this in CI.
- Pure Go, no cgo. The bridge builds with `CGO_ENABLED=0` and the runtime
  images are static.
- Digest-pin base images. Verify the digest by hand when you update one.
- Digest-pin every binary and checksum-verify every artifact the actor image
  downloads (the OpenCode tarball, mise, the multica CLI, the runtimes mise
  installs).
- The egress preset (`developer` network profile) adds hostname-wide
  pass-through rules: an actor can send arbitrary data to an allowed
  registry. That is the documented trade-off for out-of-the-box usefulness —
  never claim the preset is an exfiltration boundary, and never add a
  credential-injecting rule for a preset host. `locked` is the
  credential-rules-only profile.
