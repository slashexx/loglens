#!/usr/bin/env bash
set -euo pipefail
ES="${ES_HOSTS:-http://localhost:9200}"
TEMPLATE_NAME="web-logs"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
echo "waiting for elasticsearch at ${ES}..."
until curl -fsS "${ES}/_cluster/health?wait_for_status=yellow&timeout=5s" >/dev/null 2>&1; do
  sleep 2
done
echo "applying index template ${TEMPLATE_NAME}..."
curl -fsS -X PUT "${ES}/_index_template/${TEMPLATE_NAME}" \
  -H 'Content-Type: application/json' \
  --data-binary "@${SCRIPT_DIR}/es_index_template.json"
echo
echo "template verified:"
curl -fsS "${ES}/_index_template/${TEMPLATE_NAME}" | head -c 400
echo
