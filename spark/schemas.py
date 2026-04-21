"""Shared schemas and feature column order for the loglens streaming pipeline.

This module is the single shared contract between STREAMING (writer) and ML
(reader). Its `PARSED_EVENT_SCHEMA`, `FEATURE_SCHEMA`, and `FEATURE_COLS` are
BINDING per `docs/CONTRACTS.md` §2, §3, and §7. Do not reorder or rename
columns here without lead approval.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# §2 — Parsed event schema
# ---------------------------------------------------------------------------
# Produced by `spark/parsers.py::parse_log_line` / `make_parser_udf`.
# Column order here is also the order used by the parser UDF return struct.
PARSED_EVENT_SCHEMA: StructType = StructType(
    [
        StructField("ip", StringType(), nullable=False),
        StructField("timestamp", TimestampType(), nullable=False),
        StructField("method", StringType(), nullable=False),
        StructField("endpoint", StringType(), nullable=False),
        StructField("protocol", StringType(), nullable=True),
        StructField("status", LongType(), nullable=False),
        StructField("bytes", LongType(), nullable=False),
        StructField("user_agent", StringType(), nullable=True),
        StructField("referer", StringType(), nullable=True),
        StructField("raw", StringType(), nullable=False),
    ]
)

# ---------------------------------------------------------------------------
# §3 — Feature vector schema
# ---------------------------------------------------------------------------
# Produced by `spark/features.py::build_features` in 1-minute tumbling windows
# keyed by IP.
FEATURE_SCHEMA: StructType = StructType(
    [
        StructField("window_start", TimestampType(), nullable=False),
        StructField("ip", StringType(), nullable=False),
        StructField("req_count", LongType(), nullable=False),
        StructField("error_4xx_count", LongType(), nullable=False),
        StructField("error_5xx_count", LongType(), nullable=False),
        StructField("unique_endpoints", LongType(), nullable=False),
        StructField("bytes_total", LongType(), nullable=False),
        StructField("bytes_mean", DoubleType(), nullable=False),
        StructField("bytes_stddev", DoubleType(), nullable=False),
        StructField("get_ratio", DoubleType(), nullable=False),
        StructField("post_ratio", DoubleType(), nullable=False),
    ]
)

# ---------------------------------------------------------------------------
# §7 — Feature column order (fixed)
# ---------------------------------------------------------------------------
# Both VectorAssembler (training) and `score_batch` (inference) rely on this
# exact order. Any change here is a contract change — coordinate with ML.
FEATURE_COLS: list[str] = [
    "req_count",
    "error_4xx_count",
    "error_5xx_count",
    "unique_endpoints",
    "bytes_total",
    "bytes_mean",
    "bytes_stddev",
    "get_ratio",
    "post_ratio",
]

# ---------------------------------------------------------------------------
# §4 — Enriched (ES-bound) event schema
# ---------------------------------------------------------------------------
# Not strictly required by the contract but useful for documentation and tests.
ENRICHED_EVENT_SCHEMA: StructType = StructType(
    PARSED_EVENT_SCHEMA.fields
    + [
        StructField("kmeans_distance", DoubleType(), nullable=True),
        StructField("iforest_score", DoubleType(), nullable=True),
        StructField("is_anomaly", BooleanType(), nullable=True),
    ]
)
