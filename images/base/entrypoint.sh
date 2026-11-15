#!/bin/bash
set -euo pipefail
# Trust-bundle volume is declared by the ActorTemplate (mountPath /run/ate/egress-trust-bundle);
# the entrypoint only points the toolchains at the projected bundle file.
git config --global include.path /etc/gitconfig.d/00-multica-git.ini
TRUST_BUNDLE=/run/ate/egress-trust-bundle/trust-bundle.pem
if [ -f "$TRUST_BUNDLE" ]; then
  export GIT_SSL_CAINFO="$TRUST_BUNDLE"        # git HTTPS remotes
  export SSL_CERT_FILE="$TRUST_BUNDLE"         # curl/Go/OpenSSL paths
  export NODE_EXTRA_CA_CERTS="$TRUST_BUNDLE"   # Node / OpenCode
fi
exec "$@"
