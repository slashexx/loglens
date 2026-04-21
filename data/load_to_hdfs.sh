#!/usr/bin/env bash
# load_to_hdfs.sh — copies ./data/raw/*.log into HDFS at /logs/raw via the
# namenode container. Idempotent (`hdfs dfs -put -f`).
set -euo pipefail

HDFS_RAW_PATH="${HDFS_RAW_PATH:-/logs/raw}"
COMPOSE_SVC="${COMPOSE_NAMENODE_SERVICE:-namenode}"

# Ensure the target HDFS directory exists.
docker compose exec -T "${COMPOSE_SVC}" hdfs dfs -mkdir -p "${HDFS_RAW_PATH}"

# List log files visible inside the namenode container (bind mount of ./data/raw).
# We iterate in shell because busybox-ish images may lack xargs -r.
files=$(
    docker compose exec -T "${COMPOSE_SVC}" sh -c \
        'for f in /data-in/*.log; do [ -e "$f" ] && echo "$f"; done'
)

if [ -z "${files}" ]; then
    echo "no .log files found under /data-in in ${COMPOSE_SVC} container" >&2
    echo "did you run data/download_dataset.sh first?" >&2
    exit 1
fi

while IFS= read -r src; do
    [ -n "${src}" ] || continue
    echo "put: ${src} -> hdfs://${HDFS_RAW_PATH}/"
    docker compose exec -T "${COMPOSE_SVC}" hdfs dfs -put -f "${src}" "${HDFS_RAW_PATH}/"
done <<<"${files}"

echo
echo "hdfs ls ${HDFS_RAW_PATH}:"
docker compose exec -T "${COMPOSE_SVC}" hdfs dfs -ls -h "${HDFS_RAW_PATH}/"
