#!/usr/bin/env bash
# Regenerates /home/onyxia/.polaris-credentials.env when it is lost (the home folder outside ~/work is not persistent:
# the file disappears when the VS Code pod is recreated, and the bootstrap Job logs may no longer be available).
# Uses the "Reset credentials for principal" endpoint of the lab (section Advanced). Credentials are never printed.
set -euo pipefail
POLARIS_URI="${POLARIS_URI:-http://polaris:8181}"
API="$POLARIS_URI/api/management/v1"
TOKEN=$(curl -s "$POLARIS_URI/api/catalog/v1/oauth/tokens" -d grant_type=client_credentials -d client_id=root \
  -d client_secret=s3cr3t -d scope=PRINCIPAL_ROLE:ALL | jq -r .access_token)
: > /home/onyxia/.polaris-credentials.env
for p in dev analyst; do
  curl -s -X POST "$API/principals/$p/reset" -H "Authorization: Bearer $TOKEN" \
    | jq -r --arg P "${p^^}" '"POLARIS_\($P)_CREDENTIAL=\"\(.credentials.clientId):\(.credentials.clientSecret)\""' \
    >> /home/onyxia/.polaris-credentials.env
done
chmod 600 /home/onyxia/.polaris-credentials.env
cut -d= -f1 /home/onyxia/.polaris-credentials.env
