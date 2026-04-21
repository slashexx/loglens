#!/usr/bin/env bash
# download_dataset.sh — fetch NASA HTTP logs (Jul + Aug 1995) into data/raw/.
# Falls back to Loghub Apache_2k on failure. Idempotent: skips existing non-empty
# files and gunzips NASA archives in place to `.log`.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAW_DIR="${SCRIPT_DIR}/raw"
mkdir -p "${RAW_DIR}"

NASA_JUL_URL="https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz"
NASA_AUG_URL="https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz"
LOGHUB_FALLBACK_URL="https://raw.githubusercontent.com/logpai/loghub/master/Apache/Apache_2k.log"

# nonempty <path> — true iff file exists and has size > 0.
nonempty() {
    [ -s "$1" ]
}

# fetch_and_gunzip <url> <out_log_path>
#   Downloads <url> (a .gz) into <out_log_path>.gz (skipped if out_log_path is
#   already non-empty), then gunzips in place to <out_log_path>.
fetch_and_gunzip() {
    local url="$1"
    local out_log="$2"
    local out_gz="${out_log}.gz"

    if nonempty "${out_log}"; then
        echo "skip: ${out_log} already present ($(wc -c <"${out_log}") bytes)"
        return 0
    fi

    echo "fetch: ${url} -> ${out_gz}"
    if ! curl -fL --max-time 120 -o "${out_gz}" "${url}"; then
        echo "fetch failed for ${url}" >&2
        rm -f "${out_gz}"
        return 1
    fi

    echo "gunzip: ${out_gz}"
    gunzip -f "${out_gz}"  # produces <out_log>
    return 0
}

primary_ok=1
if ! fetch_and_gunzip "${NASA_JUL_URL}" "${RAW_DIR}/NASA_access_log_Jul95.log"; then
    primary_ok=0
fi
if ! fetch_and_gunzip "${NASA_AUG_URL}" "${RAW_DIR}/NASA_access_log_Aug95.log"; then
    primary_ok=0
fi

if [ "${primary_ok}" -eq 0 ]; then
    echo "primary NASA dataset unreachable; falling back to Loghub Apache_2k" >&2
    fallback="${RAW_DIR}/apache_2k.log"
    if nonempty "${fallback}"; then
        echo "skip: ${fallback} already present"
    else
        echo "fetch: ${LOGHUB_FALLBACK_URL} -> ${fallback}"
        curl -fL --max-time 120 -o "${fallback}" "${LOGHUB_FALLBACK_URL}"
    fi
fi

echo
echo "row counts:"
for f in "${RAW_DIR}"/*.log; do
    [ -e "${f}" ] || continue
    printf '  %s\t%d lines\n' "${f}" "$(wc -l <"${f}")"
done
