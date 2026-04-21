"""Shared HDFS → parse → features pipeline used by both trainers.

DRY helper so `train_kmeans.py` and `train_isolation_forest.py` do not
duplicate I/O + parsing logic. Prefers the real `spark.parsers` /
`spark.features` modules owned by STREAMING, and falls back to a local
shadow implementation if the worktree has not been integrated yet.

TODO(integration): remove the shadow fallbacks once `spark/parsers.py`
and `spark/features.py` are importable in every worktree.
"""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover — type hints only
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# FEATURE_COLS — import with fallback per cross-cutting section of the spec.
# ---------------------------------------------------------------------------
try:
    from spark.schemas import FEATURE_COLS  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover — shadow for un-integrated worktrees
    FEATURE_COLS = [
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

# Env defaults match `docs/CONTRACTS.md` §10.
_DEFAULT_NAMENODE = "hdfs://namenode:9000"
_DEFAULT_RAW_PATH = "/logs/raw/"


def hdfs_input_path() -> str:
    """Compose the HDFS input path from env, joining namenode + raw path."""
    namenode = os.environ.get("HDFS_NAMENODE", _DEFAULT_NAMENODE).rstrip("/")
    raw_path = os.environ.get("HDFS_RAW_PATH", _DEFAULT_RAW_PATH)
    if not raw_path.startswith("/"):
        raw_path = "/" + raw_path
    # If HDFS_RAW_PATH already carries a scheme, don't double-prefix.
    if "://" in raw_path:
        return raw_path
    return f"{namenode}{raw_path}"


def models_dir() -> str:
    """Output directory for fitted artifacts."""
    return os.environ.get("MODELS_DIR", "./models")


def _load_parser_and_features():
    """Return `(make_parser_udf, build_features)` from the real modules or
    shadow local implementations. Kept in one place so both trainers share
    the exact same fallback story.
    """
    try:
        from spark.parsers import make_parser_udf  # type: ignore[import-not-found]
        from spark.features import build_features  # type: ignore[import-not-found]

        logger.info("Using real spark.parsers / spark.features modules")
        return make_parser_udf, build_features
    except ImportError:
        logger.warning(
            "spark.parsers / spark.features not importable — using SHADOW "
            "implementation (delete after integration)"
        )
        return _shadow_make_parser_udf, _shadow_build_features


def load_feature_rows(
    spark: SparkSession,
    *,
    sample_n: int | None = None,
) -> DataFrame:
    """Read raw lines from HDFS, parse, and build feature vectors.

    Returns a Spark DataFrame whose columns are `window_start, ip` plus
    every entry in `FEATURE_COLS` (in that exact order, per contract §3).

    `sample_n` optionally limits the parsed-event count before feature
    aggregation — useful for fast dev iterations.
    """
    make_parser_udf, build_features = _load_parser_and_features()

    input_path = hdfs_input_path()
    logger.info("Reading raw log lines from %s", input_path)
    raw_df = spark.read.text(input_path).withColumnRenamed("value", "line")

    parser_udf = make_parser_udf()
    parsed = (
        raw_df.select(parser_udf("line").alias("p"))
        .where("p IS NOT NULL")
        .select("p.*")
    )

    if sample_n is not None:
        logger.info("Subsampling parsed events to %d rows", sample_n)
        parsed = parsed.limit(int(sample_n))

    features_df = build_features(parsed)
    return features_df


# ---------------------------------------------------------------------------
# Shadow implementation — lifted from the STREAMING contract, delete at
# integration time. Keep the imports lazy so this module stays importable
# without pyspark for the test suite.
# ---------------------------------------------------------------------------
def _shadow_make_parser_udf():  # pragma: no cover — shadow path
    import re
    from datetime import datetime

    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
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

    log_line_re = re.compile(
        r'^(?P<ip>\S+)\s+\S+\s+\S+\s+\[(?P<ts>[^\]]+)\]\s+'
        r'"(?P<method>[A-Z]+)\s+(?P<endpoint>[^"\s]+)(?:\s+(?P<protocol>[^"]+))?"\s+'
        r'(?P<status>\d{3})\s+(?P<bytes>-|\d+)'
        r'(?:\s+"(?P<referer>[^"]*)"\s+"(?P<user_agent>[^"]*)")?\s*$'
    )
    ts_fmt = "%d/%b/%Y:%H:%M:%S %z"

    def _impl(line: str | None) -> dict | None:
        if not line:
            return None
        m = log_line_re.match(line.rstrip("\n\r"))
        if m is None:
            return None
        try:
            nbytes = 0 if m.group("bytes") == "-" else int(m.group("bytes"))
            ts = datetime.strptime(m.group("ts"), ts_fmt)
            status = int(m.group("status"))
        except ValueError:
            return None
        return {
            "ip": m.group("ip"),
            "timestamp": ts,
            "method": m.group("method"),
            "endpoint": m.group("endpoint"),
            "protocol": m.group("protocol"),
            "status": status,
            "bytes": nbytes,
            "user_agent": m.group("user_agent"),
            "referer": m.group("referer"),
            "raw": line,
        }

    return F.udf(_impl, returnType=schema)


def _shadow_build_features(events_df):  # pragma: no cover — shadow path
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, LongType

    watermarked = events_df.withWatermark("timestamp", "2 minutes")
    is_4xx = F.when(F.col("status").between(400, 499), F.lit(1)).otherwise(F.lit(0))
    is_5xx = F.when(F.col("status").between(500, 599), F.lit(1)).otherwise(F.lit(0))
    is_get = F.when(F.col("method") == F.lit("GET"), F.lit(1)).otherwise(F.lit(0))
    is_post = F.when(F.col("method") == F.lit("POST"), F.lit(1)).otherwise(F.lit(0))

    grouped = watermarked.groupBy(
        F.window(F.col("timestamp"), "1 minute"), F.col("ip")
    ).agg(
        F.count(F.lit(1)).cast(LongType()).alias("req_count"),
        F.sum(is_4xx).cast(LongType()).alias("error_4xx_count"),
        F.sum(is_5xx).cast(LongType()).alias("error_5xx_count"),
        F.countDistinct(F.col("endpoint")).cast(LongType()).alias("unique_endpoints"),
        F.sum(F.col("bytes")).cast(LongType()).alias("bytes_total"),
        F.avg(F.col("bytes")).cast(DoubleType()).alias("bytes_mean"),
        F.coalesce(F.stddev_pop(F.col("bytes")), F.lit(0.0))
        .cast(DoubleType())
        .alias("bytes_stddev"),
        F.sum(is_get).cast(LongType()).alias("_get_count"),
        F.sum(is_post).cast(LongType()).alias("_post_count"),
    )

    with_ratios = grouped.withColumn(
        "get_ratio",
        F.when(
            F.col("req_count") > 0,
            F.col("_get_count").cast(DoubleType()) / F.col("req_count").cast(DoubleType()),
        ).otherwise(F.lit(0.0)),
    ).withColumn(
        "post_ratio",
        F.when(
            F.col("req_count") > 0,
            F.col("_post_count").cast(DoubleType()) / F.col("req_count").cast(DoubleType()),
        ).otherwise(F.lit(0.0)),
    )

    return with_ratios.select(
        F.col("window.start").alias("window_start"),
        F.col("ip"),
        *[F.col(c) for c in FEATURE_COLS],
    )


__all__ = [
    "FEATURE_COLS",
    "hdfs_input_path",
    "models_dir",
    "load_feature_rows",
]
