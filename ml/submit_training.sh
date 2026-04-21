#!/usr/bin/env bash
set -euo pipefail

# Kick off both batch trainers against the Spark cluster. The `spark` package
# is zipped and shipped via --py-files so workers can import parsers/features.
# The PipelineModel save runs on the driver, but feature-building runs on
# executors, so both sides need the code.
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SPARK_MASTER="${SPARK_MASTER_URL:-spark://spark-master:7077}"
ZIP_DIR="/tmp/loglens_pyfiles"
mkdir -p "${ZIP_DIR}"

python3 -c "
import os, zipfile
pkg_root = '/opt/loglens'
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

echo "=== Training K-Means (Spark) ==="
spark-submit --master "${SPARK_MASTER}" \
  --py-files "${ZIP_DIR}/spark_pkg.zip,${ZIP_DIR}/ml_pkg.zip" \
  /opt/loglens/ml/train_kmeans.py

echo "=== Training Isolation Forest (pandas/sklearn) ==="
spark-submit --master "${SPARK_MASTER}" \
  --py-files "${ZIP_DIR}/spark_pkg.zip,${ZIP_DIR}/ml_pkg.zip" \
  /opt/loglens/ml/train_isolation_forest.py
