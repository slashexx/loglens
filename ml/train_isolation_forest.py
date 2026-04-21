"""Batch trainer — Isolation Forest on up to 500k feature rows.

Pulls features via the shared HDFS → parse → features helper, subsamples
into pandas (sklearn is single-node), then fits
`StandardScaler → IsolationForest(n_estimators=200, contamination=0.02)`.
The resulting bundle is joblib-dumped for the streaming-side scorer.

Keeping the scaler + model co-located in the bundle makes the inference
path a single broadcast — no parameter drift between training and scoring.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import joblib
import pandas as pd
from pyspark.sql import SparkSession
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

from ml._feature_pipeline import (
    FEATURE_COLS,
    load_feature_rows,
    models_dir,
)

logger = logging.getLogger(__name__)

_IFOREST_N_ESTIMATORS = 200
_IFOREST_CONTAMINATION = 0.02
_IFOREST_RANDOM_STATE = 42
_MAX_TRAIN_ROWS = 500_000
_DEFAULT_KMEANS_K = 8


def _features_to_pandas(spark: SparkSession, sample_n: int | None) -> pd.DataFrame:
    """Load the feature DataFrame and randomized-sample up to `_MAX_TRAIN_ROWS`.

    `sample()` is used rather than `limit()` so the training set is not
    biased toward early HDFS blocks / early log timestamps.
    """
    features_df = load_feature_rows(spark, sample_n=sample_n)
    features_df = features_df.select(*FEATURE_COLS)

    total = features_df.count()
    logger.info("Feature rows available: %d", total)
    if total == 0:
        raise RuntimeError("No feature rows produced — check HDFS input path")

    if total > _MAX_TRAIN_ROWS:
        fraction = _MAX_TRAIN_ROWS / total
        sampled = features_df.sample(
            withReplacement=False, fraction=fraction, seed=_IFOREST_RANDOM_STATE
        )
        logger.info("Randomized-sampling fraction=%.4f to cap at 500k rows", fraction)
    else:
        sampled = features_df

    pdf = sampled.toPandas()
    # Keep column order exactly — sklearn does not care but our contract does.
    pdf = pdf[list(FEATURE_COLS)]
    logger.info("Collected %d rows into pandas for sklearn fit", len(pdf))
    return pdf


def _fit_bundle(pdf: pd.DataFrame) -> dict[str, Any]:
    """Fit scaler → IsolationForest and return the serializable bundle."""
    scaler = StandardScaler()
    X = scaler.fit_transform(pdf.values)

    iforest = IsolationForest(
        n_estimators=_IFOREST_N_ESTIMATORS,
        contamination=_IFOREST_CONTAMINATION,
        random_state=_IFOREST_RANDOM_STATE,
        n_jobs=-1,
    )
    iforest.fit(X)
    logger.info(
        "Fitted IsolationForest (n_estimators=%d, contamination=%.4f)",
        _IFOREST_N_ESTIMATORS,
        _IFOREST_CONTAMINATION,
    )

    return {
        "scaler": scaler,
        "model": iforest,
        "feature_cols": list(FEATURE_COLS),
        "contamination": _IFOREST_CONTAMINATION,
    }


def _write_metadata(path: str) -> None:
    """Merge-update metadata.json with iforest fields (preserve other keys)."""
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
        "iforest_contamination": _IFOREST_CONTAMINATION,
        # Only bump trained_at if we're the first to write.
        "trained_at": existing.get(
            "trained_at", datetime.now(timezone.utc).isoformat()
        ),
        "feature_cols": list(FEATURE_COLS),
    }
    # If K-Means hasn't written yet, seed defaults so streaming can load.
    merged.setdefault("kmeans_k", _DEFAULT_KMEANS_K)
    merged.setdefault("kmeans_threshold", 0.0)

    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(merged, fh, indent=2, sort_keys=True)
    logger.info("Updated metadata → %s", path)


def train(sample_n: int | None) -> None:
    """End-to-end: load features, fit sklearn bundle, dump + update metadata."""
    spark = (
        SparkSession.builder.appName("loglens-train-iforest")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        pdf = _features_to_pandas(spark, sample_n=sample_n)
    finally:
        spark.stop()

    bundle = _fit_bundle(pdf)

    out_dir = models_dir()
    os.makedirs(out_dir, exist_ok=True)
    bundle_path = os.path.join(out_dir, "iforest.joblib")
    joblib.dump(bundle, bundle_path)
    logger.info("Saved Isolation Forest bundle → %s", bundle_path)

    _write_metadata(os.path.join(out_dir, "metadata.json"))


def _cli() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train Isolation Forest on HDFS features.")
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


if __name__ == "__main__":
    main()
