"""Feature builders for the streaming + training pipelines.

Both functions are side-effect free, watermark-aware, and safe to call in
either batch or streaming contexts — the same code path is used for training
feature generation and runtime inference so the distributions match exactly.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType

from spark.schemas import FEATURE_COLS

_WINDOW_DURATION_IP = "1 minute"
_WATERMARK_IP = "2 minutes"

_WINDOW_DURATION_ENDPOINT = "1 hour"
_WATERMARK_ENDPOINT = "5 minutes"


def build_features(events_df: DataFrame) -> DataFrame:
    """Build per-IP, 1-minute tumbling-window feature vectors.

    Input must conform to `PARSED_EVENT_SCHEMA`. Output columns are exactly
    `window_start, ip` plus the nine numeric columns in `FEATURE_COLS` order,
    matching `FEATURE_SCHEMA` / contract §3.

    Division guards: `get_ratio` and `post_ratio` fall back to 0.0 when
    `req_count` is zero (which should be impossible post-group, but kept for
    safety). `bytes_stddev` uses population stddev and coalesces a
    single-event window's NULL to 0.0 per the contract.
    """
    watermarked = events_df.withWatermark("timestamp", _WATERMARK_IP)

    # CASE expressions — explicit per contract, no short-circuit tricks.
    is_4xx = F.when(F.col("status").between(400, 499), F.lit(1)).otherwise(F.lit(0))
    is_5xx = F.when(F.col("status").between(500, 599), F.lit(1)).otherwise(F.lit(0))
    is_get = F.when(F.col("method") == F.lit("GET"), F.lit(1)).otherwise(F.lit(0))
    is_post = F.when(F.col("method") == F.lit("POST"), F.lit(1)).otherwise(F.lit(0))

    grouped = (
        watermarked.groupBy(
            F.window(F.col("timestamp"), _WINDOW_DURATION_IP),
            F.col("ip"),
        )
        .agg(
            F.count(F.lit(1)).cast(LongType()).alias("req_count"),
            F.sum(is_4xx).cast(LongType()).alias("error_4xx_count"),
            F.sum(is_5xx).cast(LongType()).alias("error_5xx_count"),
            # countDistinct for deterministic behavior under tests — see §3.
            F.countDistinct(F.col("endpoint")).cast(LongType()).alias("unique_endpoints"),
            F.sum(F.col("bytes")).cast(LongType()).alias("bytes_total"),
            F.avg(F.col("bytes")).cast(DoubleType()).alias("bytes_mean"),
            F.coalesce(F.stddev_pop(F.col("bytes")), F.lit(0.0))
            .cast(DoubleType())
            .alias("bytes_stddev"),
            F.sum(is_get).cast(LongType()).alias("_get_count"),
            F.sum(is_post).cast(LongType()).alias("_post_count"),
        )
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

    # Drop the window struct in favor of a flat window_start column, then
    # project columns in the exact contract order so downstream assemblers
    # can trust positional semantics.
    projected = with_ratios.select(
        F.col("window.start").alias("window_start"),
        F.col("ip"),
        *[F.col(c) for c in FEATURE_COLS],
    )

    return projected


def build_endpoint_hour_aggregates(events_df: DataFrame) -> DataFrame:
    """Hourly per-endpoint aggregates used by MongoDB `endpoint_patterns`.

    Columns: `endpoint, hour, req_count, error_count, avg_bytes`.
    `error_count` counts any `status >= 400`.
    """
    watermarked = events_df.withWatermark("timestamp", _WATERMARK_ENDPOINT)
    is_error = F.when(F.col("status") >= 400, F.lit(1)).otherwise(F.lit(0))

    grouped = (
        watermarked.groupBy(
            F.window(F.col("timestamp"), _WINDOW_DURATION_ENDPOINT),
            F.col("endpoint"),
        )
        .agg(
            F.count(F.lit(1)).cast(LongType()).alias("req_count"),
            F.sum(is_error).cast(LongType()).alias("error_count"),
            F.avg(F.col("bytes")).cast(DoubleType()).alias("avg_bytes"),
        )
    )

    return grouped.select(
        F.col("endpoint"),
        F.col("window.start").alias("hour"),
        F.col("req_count"),
        F.col("error_count"),
        F.col("avg_bytes"),
    )


__all__ = ["build_features", "build_endpoint_hour_aggregates"]
