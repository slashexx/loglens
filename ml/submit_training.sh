#!/usr/bin/env bash
set -euo pipefail

# Kick off both batch trainers against the Spark cluster. The --py-files
# shipment mirrors what streaming uses at runtime, so the ML workers see
# the same parsers/features module tree. Adjust paths if the container
# layout changes.
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SPARK_MASTER="${SPARK_MASTER_URL:-spark://spark-master:7077}"

echo "=== Training K-Means (Spark) ==="
spark-submit --master "${SPARK_MASTER}" \
  --py-files /opt/spark/app/schemas.py,/opt/spark/app/parsers.py,/opt/spark/app/features.py \
  "${SCRIPT_DIR}/train_kmeans.py"

echo "=== Training Isolation Forest (pandas/sklearn) ==="
spark-submit --master "${SPARK_MASTER}" \
  --py-files /opt/spark/app/schemas.py,/opt/spark/app/parsers.py,/opt/spark/app/features.py \
  "${SCRIPT_DIR}/train_isolation_forest.py"
