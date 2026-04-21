#!/usr/bin/env bash
# End-to-end smoke test for loglens. Assumes `make demo` has been running
# long enough for events to reach Elasticsearch and MongoDB (~60s after
# producer start).
#
# Exits 0 on success, non-zero with a clear message on failure.
set -euo pipefail

ES="${ES_HOSTS:-http://localhost:9200}"
KIBANA="${KIBANA_URL:-http://localhost:5601}"
MIN_EVENTS="${MIN_EVENTS:-10000}"
MIN_ANOMALIES="${MIN_ANOMALIES:-1}"

red()   { printf "\033[31m%s\033[0m\n" "$*"; }
green() { printf "\033[32m%s\033[0m\n" "$*"; }
info()  { printf "\033[36m%s\033[0m\n" "$*"; }

fail() { red "FAIL: $*"; exit 1; }

info "1. elasticsearch is reachable and cluster status is yellow+"
curl -fsS "$ES/_cluster/health?wait_for_status=yellow&timeout=10s" >/dev/null \
    || fail "elasticsearch not healthy at $ES"
green "ok"

info "2. index template 'web-logs' is installed"
curl -fsS "$ES/_index_template/web-logs" | grep -q '"index_patterns"' \
    || fail "web-logs index template not found; run 'make dashboard'"
green "ok"

info "3. at least one web-logs-* index exists with >= $MIN_EVENTS docs"
total=$(curl -fsS "$ES/web-logs-*/_count" | python3 -c 'import sys,json; print(json.load(sys.stdin).get("count",0))')
[ "${total:-0}" -ge "$MIN_EVENTS" ] || fail "only $total events indexed (need >= $MIN_EVENTS). Is the producer running?"
green "ok ($total events)"

info "4. at least $MIN_ANOMALIES events flagged as anomalies"
anomalies=$(curl -fsS -H 'content-type: application/json' \
    "$ES/web-logs-*/_count" \
    -d '{"query":{"term":{"is_anomaly":true}}}' \
    | python3 -c 'import sys,json; print(json.load(sys.stdin).get("count",0))')
[ "${anomalies:-0}" -ge "$MIN_ANOMALIES" ] || fail "only $anomalies anomalies detected (need >= $MIN_ANOMALIES)"
green "ok ($anomalies anomalies)"

info "5. kibana saved objects present"
curl -fsS -H 'kbn-xsrf: true' "$KIBANA/api/saved_objects/_find?type=dashboard&search_fields=title&search=Web+traffic" \
    | grep -q '"total":[1-9]' \
    || fail "Web traffic dashboard missing; run 'make dashboard'"
green "ok"

info "6. MongoDB collections populated"
docs_ip=$(docker compose exec -T mongodb mongosh --quiet --eval \
    'db.getSiblingDB("logs_analytics").ip_sessions.countDocuments({})' | tr -d '[:space:]')
docs_ep=$(docker compose exec -T mongodb mongosh --quiet --eval \
    'db.getSiblingDB("logs_analytics").endpoint_patterns.countDocuments({})' | tr -d '[:space:]')
[ "${docs_ip:-0}" -ge 1 ] || fail "logs_analytics.ip_sessions is empty"
[ "${docs_ep:-0}" -ge 1 ] || fail "logs_analytics.endpoint_patterns is empty"
green "ok (ip_sessions=$docs_ip, endpoint_patterns=$docs_ep)"

info "7. HDFS has the raw dataset"
curl -fsS "http://localhost:9870/webhdfs/v1/logs/raw?op=LISTSTATUS" \
    | grep -q '"type":"FILE"' \
    || fail "no files under /logs/raw in HDFS; run 'make ingest'"
green "ok"

echo
green "smoke test passed"
