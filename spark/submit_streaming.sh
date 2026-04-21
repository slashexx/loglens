#!/usr/bin/env bash
# Launch the loglens Structured Streaming job.
#
# Connector versions are pinned to match the Spark 3.5.1 / Scala 2.12 runtime
# used in the project (see docs/CONTRACTS.md and spark/streaming_job.py).
# Never use `latest` — CLAUDE.md forbids it.
set -euo pipefail

exec spark-submit \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.13.4,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
  --py-files /opt/spark/app/schemas.py,/opt/spark/app/parsers.py,/opt/spark/app/features.py,/opt/spark/ml/score_utils.py \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.es.nodes.wan.only=false \
  --conf spark.driver.extraJavaOptions=-Dlog4j.configurationFile=/opt/spark/app/conf/log4j2.properties \
  /opt/spark/app/streaming_job.py
