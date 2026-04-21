"""Exploratory evaluator — load models, score a holdout, print summary stats.

Intentionally standalone: no assertions, no side effects beyond logging.
Use it to sanity-check that a trained bundle gives sensible anomaly rates
before pointing the streaming job at it.
"""

from __future__ import annotations

import argparse
import logging

from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ml._feature_pipeline import FEATURE_COLS, load_feature_rows, models_dir
from ml.score_utils import load_models, score_batch

logger = logging.getLogger(__name__)

_PERCENTILES = [0.5, 0.9, 0.99]


def _summarize_distance(scored_df) -> None:
    """Log the 50/90/99 percentiles of `kmeans_distance`."""
    qs = scored_df.approxQuantile("kmeans_distance", _PERCENTILES, 0.001)
    logger.info(
        "kmeans_distance percentiles — p50=%.4f p90=%.4f p99=%.4f",
        *qs,
    )


def _summarize_iforest(scored_df) -> None:
    """Log the fraction of iforest hits and the anomaly rate."""
    totals = scored_df.select(
        F.count(F.lit(1)).alias("n"),
        F.sum(F.col("iforest_score")).alias("iforest_hits"),
        F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_hits"),
    ).collect()[0]
    n = int(totals["n"]) or 1
    logger.info(
        "rows=%d  iforest_rate=%.4f  anomaly_rate=%.4f",
        totals["n"],
        (totals["iforest_hits"] or 0) / n,
        (totals["anomaly_hits"] or 0) / n,
    )


def _silhouette(spark: SparkSession, kmeans_model, features_df) -> float:
    """K-Means silhouette score on the holdout.

    We run the pipeline's transform to get `scaled_features` + `prediction`,
    then feed them to Spark's `ClusteringEvaluator`.
    """
    transformed = kmeans_model.transform(features_df)
    evaluator = ClusteringEvaluator(
        featuresCol="scaled_features",
        predictionCol="prediction",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )
    score = float(evaluator.evaluate(transformed))
    logger.info("K-Means silhouette = %.4f", score)
    return score


def evaluate(sample_n: int | None) -> None:
    """Load models, score a holdout, and log a summary."""
    spark = (
        SparkSession.builder.appName("loglens-evaluate")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        features_df = load_feature_rows(spark, sample_n=sample_n)
        features_df = features_df.select("window_start", "ip", *FEATURE_COLS).cache()

        models = load_models(models_dir())
        _silhouette(spark, models["kmeans"], features_df)

        scored = score_batch(features_df, models).cache()
        _summarize_distance(scored)
        _summarize_iforest(scored)
    finally:
        spark.stop()


def _cli() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Evaluate loglens models on a holdout.")
    parser.add_argument(
        "--sample",
        type=int,
        default=100_000,
        help="Subsample N parsed events before feature-building (default: 100k).",
    )
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s — %(message)s",
    )
    args = _cli()
    evaluate(sample_n=args.sample)


if __name__ == "__main__":
    main()
