#!/usr/bin/env bash
set -euo pipefail
KIBANA="${KIBANA_URL:-http://localhost:5601}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
echo "waiting for kibana at ${KIBANA}..."
for i in $(seq 1 60); do
  if curl -fsS "${KIBANA}/api/status" 2>/dev/null | grep -q '"level":"available"'; then break; fi
  sleep 3
done
echo "importing saved objects..."
curl -fsS -X POST "${KIBANA}/api/saved_objects/_import?overwrite=true" \
  -H 'kbn-xsrf: true' \
  --form file=@"${SCRIPT_DIR}/kibana_saved_objects.ndjson"
echo
echo "done"
