"""Batch trainer — K-Means on per-IP 1-minute feature vectors.

Pipeline (contract §6 + §7):
    VectorAssembler(FEATURE_COLS → raw_features)
        → StandardScaler(raw_features → scaled_features, withMean=True, withStd=True)
        → KMeans(k=8, seed=42, maxIter=30, featuresCol=scaled_features)

Outputs:
    ${MODELS_DIR}/kmeans/                       — fitted PipelineModel
    ${MODELS_DIR}/metadata.json                 — merged metadata

`kmeans_threshold` is the 99th percentile of the distance from each training
row to its assigned centroid, measured in the scaled feature space. The
streaming-side `score_batch` flags anomalies when `kmeans_distance` exceeds
this threshold (or the Isolation Forest fires).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ml._feature_pipeline import (
    FEATURE_COLS,
    load_feature_rows,
    models_dir,
)

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)

_KMEANS_K = 8
_KMEANS_SEED = 42
_KMEANS_MAX_ITER = 30
_KMEANS_THRESHOLD_QUANTILE = 0.99
_IFOREST_CONTAMINATION_DEFAULT = 0.02


def _build_pipeline() -> Pipeline:
    """Assemble the three-stage Spark ML pipeline."""
    assembler = VectorAssembler(
        inputCols=list(FEATURE_COLS),
        outputCol="raw_features",
        handleInvalid="skip",
    )
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="scaled_features",
        withMean=True,
        withStd=True,
    )
    kmeans = KMeans(
        k=_KMEANS_K,
        seed=_KMEANS_SEED,
        maxIter=_KMEANS_MAX_ITER,
        featuresCol="scaled_features",
        predictionCol="prediction",
    )
    return Pipeline(stages=[assembler, scaler, kmeans])


def _compute_threshold(model: PipelineModel, features_df: DataFrame) -> float:
    """Score the training set and compute the 99th-percentile distance-to-centroid.

    Uses a broadcast of `clusterCenters()` and a UDF because PySpark's MLlib
    does not expose per-row distance out of the box.
    """
    from pyspark.ml.linalg import Vectors
    from pyspark.sql.types import DoubleType

    transformed = model.transform(features_df)
    centers = model.stages[-1].clusterCenters()
    spark = features_df.sparkSession
    centers_bc = spark.sparkContext.broadcast([c.toArray() for c in centers])

    def _distance(scaled, cluster_id):
        if scaled is None or cluster_id is None:
            return None
        center = centers_bc.value[int(cluster_id)]
        return float(Vectors.squared_distance(scaled, center) ** 0.5)

    distance_udf = F.udf(_distance, DoubleType())
    scored = transformed.select(
        distance_udf(F.col("scaled_features"), F.col("prediction")).alias("dist")
    ).where(F.col("dist").isNotNull())

    # approxQuantile tolerance is coarse but deterministic and cheap.
    quantiles = scored.approxQuantile("dist", [_KMEANS_THRESHOLD_QUANTILE], 0.001)
    if not quantiles:
        raise RuntimeError("No distances computed — training dataset appears empty")
    threshold = float(quantiles[0])
    logger.info("K-Means threshold (p99) = %.6f", threshold)
    return threshold


def _write_metadata(path: str, *, threshold: float) -> None:
    """Merge-update metadata.json, preserving keys owned by other trainers.

    Initializes `iforest_contamination` to the default so downstream loaders
    never see a missing key — `train_isolation_forest.py` overwrites it.
    """
    existing: dict = {}
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as fh:
                existing = json.load(fh)
        except (OSError, json.JSONDecodeError):
            logger.warning("Existing metadata at %s unreadable — rewriting", path)
            existing = {}

    merged = {
        **existing,
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "feature_cols": list(FEATURE_COLS),
        "kmeans_k": _KMEANS_K,
        "kmeans_threshold": threshold,
    }
    merged.setdefault("iforest_contamination", _IFOREST_CONTAMINATION_DEFAULT)

    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(merged, fh, indent=2, sort_keys=True)
    logger.info("Wrote metadata → %s", path)


def train(sample_n: int | None) -> None:
    """End-to-end: load features, fit pipeline, save model + metadata."""
    spark = (
        SparkSession.builder.appName("loglens-train-kmeans")
        .getOrCreate()
    )
    # Quiet down the noisy INFO logs from the Spark driver itself.
    spark.sparkContext.setLogLevel("WARN")

    try:
        features_df = load_feature_rows(spark, sample_n=sample_n)
        # Cache — used twice (fit + threshold computation).
        features_df = features_df.select("window_start", "ip", *FEATURE_COLS).cache()
        n_rows = features_df.count()
        logger.info("Training K-Means on %d feature rows", n_rows)
        if n_rows == 0:
            raise RuntimeError("No feature rows produced — check HDFS input path")

        pipeline = _build_pipeline()
        model = pipeline.fit(features_df)
        threshold = _compute_threshold(model, features_df)

        out_dir = models_dir()
        kmeans_dir = os.path.join(out_dir, "kmeans")
        # PipelineModel.save requires the path not to exist — overwrite safely.
        model.write().overwrite().save(kmeans_dir)
        logger.info("Saved K-Means PipelineModel → %s", kmeans_dir)

        _write_metadata(os.path.join(out_dir, "metadata.json"), threshold=threshold)
    finally:
        spark.stop()


def _cli() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train K-Means on HDFS features.")
    parser.add_argument(
        "--sample",
        type=int,
        default=None,
        help="Subsample N parsed events before feature-building (default: full).",
    )
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s — %(message)s",
    )
    args = _cli()
    train(sample_n=args.sample)


# `spark-submit` executes modules as `__main__`.
# Keeping a dedicated `main()` for importability / testability.
if __name__ == "__main__":
    main()

# Suppress unused-import warnings when the CI linter runs without pyspark.
_ = vector_to_array
