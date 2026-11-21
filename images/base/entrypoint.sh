#!/bin/bash
set -euo pipefail
git config --global include.path /etc/gitconfig.d/00-multica-git.ini
# The egress gateway's CA, projected by Substrate.
TRUST_BUNDLE=/run/ate/egress-trust-bundle/trust-bundle.pem
if [ -f "$TRUST_BUNDLE" ]; then
  export GIT_SSL_CAINFO="$TRUST_BUNDLE"
  export SSL_CERT_FILE="$TRUST_BUNDLE"
  export NODE_EXTRA_CA_CERTS="$TRUST_BUNDLE"
fi
exec "$@"
