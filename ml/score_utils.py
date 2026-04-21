"""Streaming-side scoring utilities — contract §7.

`load_models(models_dir)` and `score_batch(features_df, models)` form the
whole surface area that STREAMING depends on. Both models are broadcast
under the hood so the Spark executors never reload them per-microbatch.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

import joblib
import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, FloatType

try:
    from spark.schemas import FEATURE_COLS  # type: ignore[import-not-found]
except Exception:  # pragma: no cover — shadow for un-integrated worktrees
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

logger = logging.getLogger(__name__)

_KMEANS_DIR_NAME = "kmeans"
_IFOREST_FILE_NAME = "iforest.joblib"
_METADATA_FILE_NAME = "metadata.json"


def load_models(models_dir: str) -> dict[str, Any]:
    """Load the three model artifacts and return them in a single dict.

    Fails fast with a clear message if any artifact is missing — the
    streaming job uses this to refuse to start with partial models.

    Returns:
        {
            "kmeans": PipelineModel,         # Spark ML (VectorAssembler → Scaler → KMeans)
            "iforest_bundle": dict,          # {scaler, model, feature_cols, contamination}
            "metadata": dict,                # parsed metadata.json
            "kmeans_threshold": float,       # p99 distance threshold from training
        }
    """
    if not os.path.isdir(models_dir):
        raise FileNotFoundError(f"models_dir does not exist: {models_dir}")

    kmeans_path = os.path.join(models_dir, _KMEANS_DIR_NAME)
    iforest_path = os.path.join(models_dir, _IFOREST_FILE_NAME)
    metadata_path = os.path.join(models_dir, _METADATA_FILE_NAME)

    for required in (kmeans_path, iforest_path, metadata_path):
        if not os.path.exists(required):
            raise FileNotFoundError(f"Missing model artifact: {required}")

    logger.info("Loading K-Means PipelineModel from %s", kmeans_path)
    kmeans_model = PipelineModel.load(kmeans_path)

    logger.info("Loading Isolation Forest bundle from %s", iforest_path)
    iforest_bundle = joblib.load(iforest_path)
    _validate_iforest_bundle(iforest_bundle)

    logger.info("Loading metadata from %s", metadata_path)
    with open(metadata_path, encoding="utf-8") as fh:
        metadata = json.load(fh)

    kmeans_threshold = float(metadata.get("kmeans_threshold", 0.0))
    logger.info(
        "Models loaded — kmeans_threshold=%.6f contamination=%.4f",
        kmeans_threshold,
        iforest_bundle.get("contamination", float("nan")),
    )

    return {
        "kmeans": kmeans_model,
        "iforest_bundle": iforest_bundle,
        "metadata": metadata,
        "kmeans_threshold": kmeans_threshold,
    }


def _validate_iforest_bundle(bundle: dict[str, Any]) -> None:
    """Confirm the joblib bundle has the shape score_batch expects."""
    for key in ("scaler", "model", "feature_cols"):
        if key not in bundle:
            raise ValueError(f"iforest bundle missing required key: {key}")
    bundle_cols = list(bundle["feature_cols"])
    if bundle_cols != list(FEATURE_COLS):
        raise ValueError(
            "iforest bundle feature_cols mismatch: "
            f"bundle={bundle_cols!r} expected={list(FEATURE_COLS)!r}"
        )


def score_batch(features_df: DataFrame, models: dict[str, Any]) -> DataFrame:
    """Append `kmeans_distance`, `iforest_score`, `is_anomaly` to `features_df`.

    - `kmeans_distance` is the L2 distance from the scaled feature vector to
      its nearest cluster centroid (picked by the PipelineModel's prediction).
    - `iforest_score` is `1.0` when sklearn's IsolationForest predicts `-1`
      (anomaly) and `0.0` otherwise.
    - `is_anomaly` unions the two decisions:
      `kmeans_distance > threshold` OR `iforest_score == 1.0`.

    Both model artifacts are broadcast so executors share a single copy.
    """
    kmeans_model: PipelineModel = models["kmeans"]
    iforest_bundle = models["iforest_bundle"]
    threshold = float(models["kmeans_threshold"])

    # --- K-Means side ---------------------------------------------------
    transformed = kmeans_model.transform(features_df)
    centers = kmeans_model.stages[-1].clusterCenters()
    spark = features_df.sparkSession
    centers_bc = spark.sparkContext.broadcast([np.asarray(c) for c in centers])

    def _distance_to_center(scaled, cluster_id):  # noqa: ANN001 — UDF body
        if scaled is None or cluster_id is None:
            return None
        vec = np.asarray(scaled.toArray() if hasattr(scaled, "toArray") else scaled)
        center = centers_bc.value[int(cluster_id)]
        return float(np.linalg.norm(vec - center))

    distance_udf = F.udf(_distance_to_center, FloatType())
    with_distance = transformed.withColumn(
        "kmeans_distance",
        distance_udf(F.col("scaled_features"), F.col("prediction")),
    )

    # --- Isolation Forest side -----------------------------------------
    bundle_bc = spark.sparkContext.broadcast(iforest_bundle)
    feature_cols_literal = list(FEATURE_COLS)

    @F.pandas_udf(FloatType())
    def _iforest_udf(features_struct: pd.DataFrame) -> pd.Series:
        """Vectorized IsolationForest predict over a batch of feature rows.

        `features_struct` is a pandas DataFrame whose columns come from the
        `struct(*FEATURE_COLS)` we pass in — ordering is preserved.
        """
        bundle = bundle_bc.value
        # Reindex to tolerate any column-order surprises from Spark's struct.
        values = features_struct.reindex(columns=feature_cols_literal).to_numpy(
            dtype=float
        )
        scaled = bundle["scaler"].transform(values)
        preds = bundle["model"].predict(scaled)
        # sklearn returns -1 for anomaly, +1 for inlier — contract wants 1/0.
        return pd.Series(np.where(preds == -1, 1.0, 0.0).astype(np.float32))

    with_iforest = with_distance.withColumn(
        "iforest_score",
        _iforest_udf(F.struct(*[F.col(c) for c in FEATURE_COLS])),
    )

    # --- Anomaly union --------------------------------------------------
    is_anomaly = (
        (F.col("kmeans_distance") > F.lit(threshold))
        | (F.col("iforest_score") >= F.lit(1.0))
    ).cast(BooleanType())

    scored = with_iforest.withColumn("is_anomaly", is_anomaly)

    # Drop intermediate Spark-ML columns so the output schema is tight —
    # callers only want the three new columns appended to their input.
    return scored.drop("raw_features", "scaled_features", "prediction")


__all__ = ["FEATURE_COLS", "load_models", "score_batch"]
