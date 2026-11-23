#!/bin/bash
set -euo pipefail
# The egress gateway only replaces a header the request already carries, so
# git sends a placeholder for each credentialed host ("host<TAB>header" lines).
while IFS=$'\t' read -r host header; do
  [ -n "$host" ] || continue
  if [[ "$host" =~ ^[A-Za-z0-9.-]+$ && "$header" =~ ^[A-Za-z0-9_-]+$ ]]; then
    git config --global --replace-all "http.https://${host}/.extraHeader" "${header}: placeholder"
  else
    echo "entrypoint: ignoring malformed MULTICA_GIT_AUTH entry" >&2
  fi
done <<< "${MULTICA_GIT_AUTH:-}"
# The egress gateway's CA, projected by Substrate.
TRUST_BUNDLE=/run/ate/egress-trust-bundle/trust-bundle.pem
if [ -f "$TRUST_BUNDLE" ]; then
  export GIT_SSL_CAINFO="$TRUST_BUNDLE"
  export SSL_CERT_FILE="$TRUST_BUNDLE"
  export NODE_EXTRA_CA_CERTS="$TRUST_BUNDLE"
fi
exec "$@"
