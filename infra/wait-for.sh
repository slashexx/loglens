#!/bin/sh
# wait-for.sh — portable POSIX wait-for-TCP-port using bash /dev/tcp.
# Usage: wait-for.sh host port [timeout_seconds]
# Exit 0 on success, 1 on timeout or bad args.
#
# Note: /dev/tcp is a bash feature, not POSIX — we re-exec under bash if needed.
set -eu

if [ -z "${BASH_VERSION:-}" ]; then
    # Re-exec under bash so /dev/tcp works.
    exec bash "$0" "$@"
fi

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "usage: $0 host port [timeout_seconds]" >&2
    exit 1
fi

host="$1"
port="$2"
timeout="${3:-60}"

start=$(date +%s)
while :; do
    if (exec 3<>"/dev/tcp/${host}/${port}") 2>/dev/null; then
        exec 3<&- 3>&-
        echo "wait-for: ${host}:${port} is open"
        exit 0
    fi
    now=$(date +%s)
    elapsed=$((now - start))
    if [ "${elapsed}" -ge "${timeout}" ]; then
        echo "wait-for: timed out after ${timeout}s waiting for ${host}:${port}" >&2
        exit 1
    fi
    sleep 1
done
