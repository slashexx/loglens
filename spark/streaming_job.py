"""Loglens Spark Structured Streaming entrypoint.

Pipeline:
    Kafka raw-logs  →  parse  →  (1-min per-IP features)  →  score (K-Means + IForest)
                                      │
                                      ├──► Elasticsearch  (enriched per-event)
                                      ├──► MongoDB.ip_sessions      (5-min per-IP)
                                      └──► MongoDB.endpoint_patterns (1-hr per-endpoint)

Environment variables (see `docs/CONTRACTS.md` §10): KAFKA_BOOTSTRAP, KAFKA_TOPIC,
ES_HOSTS, ES_INDEX_PATTERN, MONGO_URI, MONGO_DB, MODELS_DIR, CHECKPOINT_DIR.

The anomaly-labeling logic itself lives in `ml.score_utils.score_batch`
(contract §7). This job applies it to the per-IP/1-min feature frame, then
stream-stream joins those labels back onto the raw events so every
Elasticsearch document carries `kmeans_distance`, `iforest_score`, and
`is_anomaly`.
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.features import build_endpoint_hour_aggregates, build_features
from spark.parsers import make_parser_udf

_LOGGER_NAME = "loglens.streaming"
logger = logging.getLogger(_LOGGER_NAME)


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------


class StreamingConfig:
    """Immutable-ish holder for env-driven configuration."""

    __slots__ = (
        "kafka_bootstrap",
        "kafka_topic",
        "es_hosts",
        "es_index_pattern",
        "mongo_uri",
        "mongo_db",
        "models_dir",
        "checkpoint_dir",
    )

    def __init__(self) -> None:
        self.kafka_bootstrap: str = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
        self.kafka_topic: str = os.environ.get("KAFKA_TOPIC", "raw-logs")
        self.es_hosts: str = os.environ.get("ES_HOSTS", "http://elasticsearch:9200")
        self.es_index_pattern: str = os.environ.get("ES_INDEX_PATTERN", "web-logs")
        self.mongo_uri: str = os.environ.get("MONGO_URI", "mongodb://mongodb:27017")
        self.mongo_db: str = os.environ.get("MONGO_DB", "logs_analytics")
        self.models_dir: str = os.environ.get("MODELS_DIR", "/models")
        self.checkpoint_dir: str = os.environ.get(
            "CHECKPOINT_DIR", "/tmp/checkpoints/streaming"
        )

    def as_dict(self) -> dict[str, str]:
        return {k: getattr(self, k) for k in self.__slots__}

    def es_host_port(self) -> tuple[str, str]:
        """Split `ES_HOSTS` into (host, port) for the ES-Hadoop connector."""
        parsed = urlparse(self.es_hosts)
        host = parsed.hostname or "elasticsearch"
        port = str(parsed.port or 9200)
        return host, port


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _assert_models_exist(models_dir: str) -> None:
    """Fail fast if model artifacts are missing. See contract §6."""
    root = Path(models_dir)
    kmeans = root / "kmeans"
    iforest = root / "iforest.joblib"
    metadata = root / "metadata.json"
    missing = [str(p) for p in (kmeans, iforest, metadata) if not p.exists()]
    if missing:
        raise FileNotFoundError(
            f"Model artifacts missing under {models_dir}: {missing}. "
            "Run ml/train_kmeans.py and ml/train_isolation_forest.py first."
        )


def _startup_banner(cfg: StreamingConfig) -> None:
    """The only permitted `print()` in this module."""
    banner = "\n".join(
        [
            "========================================",
            "  loglens-streaming starting",
            "----------------------------------------",
            *(f"  {k:<18}= {v}" for k, v in cfg.as_dict().items()),
            "========================================",
        ]
    )
    print(banner, file=sys.stdout, flush=True)  # noqa: T201 — intentional banner


def _build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("loglens-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Sinks
# ---------------------------------------------------------------------------


def _start_elasticsearch_sink(
    enriched: DataFrame, cfg: StreamingConfig
) -> Any:
    host, port = cfg.es_host_port()
    resource = f"{cfg.es_index_pattern}-{{timestamp|yyyy.MM.dd}}"
    return (
        enriched.writeStream.format("org.elasticsearch.spark.sql")
        .option("es.nodes", host)
        .option("es.port", port)
        .option("es.nodes.wan.only", "false")
        .option("es.resource", resource)
        .option("checkpointLocation", f"{cfg.checkpoint_dir}/es")
        .outputMode("append")
        .start()
    )


def _mongo_foreach_batch(uri: str, database: str, collection: str):
    """Return a foreachBatch lambda that appends a micro-batch to Mongo."""

    def _write(batch_df: DataFrame, _batch_id: int) -> None:
        (
            batch_df.write.format("mongodb")
            .mode("append")
            .option("connection.uri", uri)
            .option("database", database)
            .option("collection", collection)
            .save()
        )

    return _write


def _start_ip_sessions_sink(
    scored_features: DataFrame, cfg: StreamingConfig
) -> Any:
    ip_sessions = (
        scored_features.withWatermark("window_start", "5 minutes")
        .groupBy(F.window(F.col("window_start"), "5 minutes"), F.col("ip"))
        .agg(
            F.sum("req_count").alias("req_count"),
            F.sum("error_4xx_count").alias("error_4xx_count"),
            F.sum("error_5xx_count").alias("error_5xx_count"),
            F.sum("bytes_total").alias("bytes_total"),
            F.max(F.col("is_anomaly").cast("int")).cast("boolean").alias("any_anomaly"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("ip"),
            F.col("req_count"),
            F.col("error_4xx_count"),
            F.col("error_5xx_count"),
            F.col("bytes_total"),
            F.col("any_anomaly"),
        )
    )
    return (
        ip_sessions.writeStream.foreachBatch(
            _mongo_foreach_batch(cfg.mongo_uri, cfg.mongo_db, "ip_sessions")
        )
        .option("checkpointLocation", f"{cfg.checkpoint_dir}/ipsess")
        .outputMode("update")
        .start()
    )


def _start_endpoint_patterns_sink(
    parsed: DataFrame, cfg: StreamingConfig
) -> Any:
    endpoint_agg = build_endpoint_hour_aggregates(parsed)
    return (
        endpoint_agg.writeStream.foreachBatch(
            _mongo_foreach_batch(cfg.mongo_uri, cfg.mongo_db, "endpoint_patterns")
        )
        .option("checkpointLocation", f"{cfg.checkpoint_dir}/endpat")
        .outputMode("update")
        .start()
    )


# ---------------------------------------------------------------------------
# Core pipeline
# ---------------------------------------------------------------------------


def _read_kafka(spark: SparkSession, cfg: StreamingConfig) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", cfg.kafka_topic)
        .option("startingOffsets", "latest")
        .load()
        .selectExpr(
            "CAST(value AS STRING) AS line",
            "CAST(key AS STRING) AS key",
            "timestamp AS kafka_ts",
        )
    )


def _parse(lines_df: DataFrame) -> DataFrame:
    parser_udf = make_parser_udf()
    return (
        lines_df.withColumn("p", parser_udf(F.col("line")))
        .filter(F.col("p").isNotNull())
        .select("p.*")
    )


def _enrich_events_with_scores(
    parsed: DataFrame, scored_features: DataFrame
) -> DataFrame:
    """Join per-event rows to the 1-min scored feature frame on (ip, window_start)."""
    events = (
        parsed.withColumn(
            "window_start", F.date_trunc("minute", F.col("timestamp"))
        ).withWatermark("timestamp", "2 minutes")
    )
    scored = scored_features.withWatermark("window_start", "2 minutes").select(
        F.col("ip").alias("_score_ip"),
        F.col("window_start").alias("_score_window_start"),
        F.col("kmeans_distance"),
        F.col("iforest_score"),
        F.col("is_anomaly"),
    )
    joined = events.join(
        scored,
        (events["ip"] == scored["_score_ip"])
        & (events["window_start"] == scored["_score_window_start"]),
        "leftOuter",
    )
    return joined.select(
        events["ip"],
        events["timestamp"],
        events["method"],
        events["endpoint"],
        events["protocol"],
        events["status"],
        events["bytes"],
        events["user_agent"],
        events["referer"],
        events["raw"],
        F.col("kmeans_distance"),
        F.col("iforest_score"),
        F.col("is_anomaly"),
    )


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


def main() -> None:
    _configure_logging()
    cfg = StreamingConfig()
    _startup_banner(cfg)

    _assert_models_exist(cfg.models_dir)

    # Imported here so unit tests can import this module without pulling the
    # ML package (which has scikit-learn deps).
    from ml.score_utils import load_models, score_batch  # noqa: WPS433

    spark = _build_spark()
    logger.info("SparkSession ready: %s", spark.sparkContext.applicationId)

    models = load_models(cfg.models_dir)
    logger.info(
        "Loaded models: kmeans_k=%s, iforest_contamination=%s, threshold=%s",
        models.get("metadata", {}).get("kmeans_k"),
        models.get("metadata", {}).get("iforest_contamination"),
        models.get("kmeans_threshold"),
    )

    raw_lines = _read_kafka(spark, cfg)
    parsed = _parse(raw_lines)

    features = build_features(parsed)
    # Anomaly labels are produced here — score_batch adds:
    #   kmeans_distance, iforest_score, is_anomaly.
    scored_features = score_batch(features, models)

    enriched_events = _enrich_events_with_scores(parsed, scored_features)

    q_es = _start_elasticsearch_sink(enriched_events, cfg)
    q_ip = _start_ip_sessions_sink(scored_features, cfg)
    q_ep = _start_endpoint_patterns_sink(parsed, cfg)

    logger.info(
        "Started streams: es=%s ip_sessions=%s endpoint_patterns=%s",
        q_es.id,
        q_ip.id,
        q_ep.id,
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
