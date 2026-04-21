#!/usr/bin/env bash
# Launch the loglens Structured Streaming job.
#
# Integration note: streaming_job.py uses package-style imports
# (`from spark.parsers import ...`, `from ml.score_utils import ...`).
# For that to work on both driver and executors we:
#   1. Mount ./spark and ./ml under /opt/loglens/ and put it on PYTHONPATH
#      (done in docker-compose.yml for spark-master/spark-worker).
#   2. Zip those package dirs here and ship them via --py-files so the
#      executors can import them too. (--py-files accepts .zip; each zip
#      must contain a single package directory with __init__.py.)
# Never use `latest` — CLAUDE.md forbids it.
set -euo pipefail

PKG_ROOT="/opt/loglens"
ZIP_DIR="/tmp/loglens_pyfiles"
mkdir -p "${ZIP_DIR}"

python3 -c "
import os, zipfile
pkg_root = '${PKG_ROOT}'
out_dir = '${ZIP_DIR}'
for pkg in ('spark', 'ml'):
    src = os.path.join(pkg_root, pkg)
    zpath = os.path.join(out_dir, f'{pkg}_pkg.zip')
    with zipfile.ZipFile(zpath, 'w', zipfile.ZIP_DEFLATED) as zf:
        for root, _, files in os.walk(src):
            for f in files:
                if f.endswith('.py'):
                    abs_p = os.path.join(root, f)
                    rel = os.path.relpath(abs_p, pkg_root)
                    zf.write(abs_p, arcname=rel)
    print(f'packed {zpath}')
"

exec spark-submit \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.13.4,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
  --py-files "${ZIP_DIR}/spark_pkg.zip,${ZIP_DIR}/ml_pkg.zip" \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.es.nodes.wan.only=false \
  --conf spark.driver.extraJavaOptions=-Dlog4j.configurationFile=/opt/loglens/spark/conf/log4j2.properties \
  /opt/loglens/spark/streaming_job.py
