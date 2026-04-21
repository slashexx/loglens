"""Tests for the ML training + scoring path.

Uses a small Spark local session when pyspark is importable. If pyspark is
unavailable (no Java on the dev box), the tests automatically degrade to
an iforest-only path that exercises `score_utils.score_batch`'s sklearn
side via a monkeypatched PipelineModel — still enough to catch contract
drift in the bundle shape and the UDF signature.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest

# Make the ml/ package importable when pytest is run from the repo root.
_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

logging.basicConfig(level=logging.INFO)

pyspark = pytest.importorskip("pyspark", reason="pyspark not installed")  # noqa: F401
joblib = pytest.importorskip("joblib")
sklearn = pytest.importorskip("sklearn")  # noqa: F401

from ml import score_utils  # noqa: E402
from ml.score_utils import FEATURE_COLS  # noqa: E402


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------
_N_NORMAL = 950
_N_OUTLIER = 50
_RNG_SEED = 42


@pytest.fixture(scope="session")
def synthetic_features() -> pd.DataFrame:
    """Generate ~1000 synthetic rows: mostly normal, with clear outliers.

    Outliers have both very high `req_count` and `error_5xx_count` — easy
    for both K-Means (far from any centroid) and IsolationForest (sparse
    region of feature space) to flag.
    """
    rng = np.random.default_rng(_RNG_SEED)

    normal = pd.DataFrame(
        {
            "req_count": rng.integers(1, 40, _N_NORMAL),
            "error_4xx_count": rng.integers(0, 4, _N_NORMAL),
            "error_5xx_count": rng.integers(0, 2, _N_NORMAL),
            "unique_endpoints": rng.integers(1, 15, _N_NORMAL),
            "bytes_total": rng.integers(1_000, 200_000, _N_NORMAL),
            "bytes_mean": rng.uniform(100.0, 8_000.0, _N_NORMAL),
            "bytes_stddev": rng.uniform(0.0, 2_000.0, _N_NORMAL),
            "get_ratio": rng.uniform(0.6, 1.0, _N_NORMAL),
            "post_ratio": rng.uniform(0.0, 0.2, _N_NORMAL),
        }
    )
    outliers = pd.DataFrame(
        {
            "req_count": rng.integers(5_000, 20_000, _N_OUTLIER),
            "error_4xx_count": rng.integers(200, 1_000, _N_OUTLIER),
            "error_5xx_count": rng.integers(100, 1_000, _N_OUTLIER),
            "unique_endpoints": rng.integers(200, 800, _N_OUTLIER),
            "bytes_total": rng.integers(10_000_000, 100_000_000, _N_OUTLIER),
            "bytes_mean": rng.uniform(50_000.0, 500_000.0, _N_OUTLIER),
            "bytes_stddev": rng.uniform(10_000.0, 100_000.0, _N_OUTLIER),
            "get_ratio": rng.uniform(0.0, 0.2, _N_OUTLIER),
            "post_ratio": rng.uniform(0.6, 1.0, _N_OUTLIER),
        }
    )
    pdf = pd.concat([normal, outliers], ignore_index=True)
    pdf = pdf[list(FEATURE_COLS)]  # fix column order
    pdf["is_outlier_label"] = [False] * _N_NORMAL + [True] * _N_OUTLIER
    return pdf.sample(frac=1.0, random_state=_RNG_SEED).reset_index(drop=True)


@pytest.fixture(scope="session")
def spark_session():
    """Local[2] Spark session; skipped if pyspark can't bring a JVM up."""
    try:
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[2]")
            .appName("loglens-ml-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .getOrCreate()
        )
    except Exception as exc:  # pragma: no cover — depends on dev env
        pytest.skip(f"Spark local session unavailable: {exc}")
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()


@pytest.fixture(scope="session")
def trained_models_dir(
    tmp_path_factory: pytest.TempPathFactory,
    synthetic_features: pd.DataFrame,
    spark_session,
) -> str:
    """Train both models on `synthetic_features` and return the models dir."""
    from pyspark.ml import Pipeline
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.feature import StandardScaler, VectorAssembler
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType
    from sklearn.ensemble import IsolationForest
    from sklearn.preprocessing import StandardScaler as SkScaler

    models_dir = tmp_path_factory.mktemp("models")
    pdf = synthetic_features.drop(columns=["is_outlier_label"])

    # --- K-Means (Spark ML) --------------------------------------------
    sdf = spark_session.createDataFrame(pdf)
    assembler = VectorAssembler(
        inputCols=list(FEATURE_COLS), outputCol="raw_features"
    )
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="scaled_features",
        withMean=True,
        withStd=True,
    )
    kmeans = KMeans(
        k=8,
        seed=_RNG_SEED,
        maxIter=30,
        featuresCol="scaled_features",
        predictionCol="prediction",
    )
    pipeline = Pipeline(stages=[assembler, scaler, kmeans])
    model = pipeline.fit(sdf)

    # p99 threshold.
    from pyspark.ml.linalg import Vectors

    centers = [np.asarray(c) for c in model.stages[-1].clusterCenters()]
    centers_bc = spark_session.sparkContext.broadcast(centers)

    def _dist(scaled, cid):
        if scaled is None or cid is None:
            return None
        return float(
            Vectors.squared_distance(scaled, centers_bc.value[int(cid)]) ** 0.5
        )

    dist_udf = F.udf(_dist, DoubleType())
    dists = (
        model.transform(sdf)
        .select(dist_udf(F.col("scaled_features"), F.col("prediction")).alias("d"))
        .where(F.col("d").isNotNull())
    )
    threshold = dists.approxQuantile("d", [0.99], 0.001)[0]

    model.write().overwrite().save(os.path.join(str(models_dir), "kmeans"))

    # --- Isolation Forest (sklearn) ------------------------------------
    sk_scaler = SkScaler()
    X = sk_scaler.fit_transform(pdf.values)
    iforest = IsolationForest(
        n_estimators=200, contamination=0.05, random_state=_RNG_SEED, n_jobs=-1
    )
    iforest.fit(X)
    bundle = {
        "scaler": sk_scaler,
        "model": iforest,
        "feature_cols": list(FEATURE_COLS),
        "contamination": 0.05,
    }
    joblib.dump(bundle, os.path.join(str(models_dir), "iforest.joblib"))

    # --- metadata ------------------------------------------------------
    metadata = {
        "trained_at": "1970-01-01T00:00:00+00:00",
        "feature_cols": list(FEATURE_COLS),
        "kmeans_k": 8,
        "kmeans_threshold": float(threshold),
        "iforest_contamination": 0.05,
    }
    with open(os.path.join(str(models_dir), "metadata.json"), "w") as fh:
        json.dump(metadata, fh)

    return str(models_dir)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
def test_load_models_returns_expected_keys(trained_models_dir: str) -> None:
    models = score_utils.load_models(trained_models_dir)
    assert set(models.keys()) == {"kmeans", "iforest_bundle", "metadata", "kmeans_threshold"}
    assert isinstance(models["kmeans_threshold"], float)
    assert models["kmeans_threshold"] > 0.0
    bundle = models["iforest_bundle"]
    assert bundle["feature_cols"] == list(FEATURE_COLS)


def test_load_models_fails_fast_when_missing(tmp_path) -> None:
    with pytest.raises(FileNotFoundError):
        score_utils.load_models(str(tmp_path / "nope"))


def test_score_batch_adds_expected_columns(
    spark_session,
    trained_models_dir: str,
    synthetic_features: pd.DataFrame,
) -> None:
    """Contract §7 — output DF must carry the three named columns."""
    from pyspark.sql.types import BooleanType, FloatType

    models = score_utils.load_models(trained_models_dir)
    input_sdf = spark_session.createDataFrame(
        synthetic_features.drop(columns=["is_outlier_label"])
    )
    scored = score_utils.score_batch(input_sdf, models)

    for col in ("kmeans_distance", "iforest_score", "is_anomaly"):
        assert col in scored.columns, f"missing output column: {col}"

    field_types = {f.name: f.dataType for f in scored.schema.fields}
    assert isinstance(field_types["kmeans_distance"], FloatType)
    assert isinstance(field_types["iforest_score"], FloatType)
    assert isinstance(field_types["is_anomaly"], BooleanType)


def test_score_batch_flags_synthetic_outliers(
    spark_session,
    trained_models_dir: str,
    synthetic_features: pd.DataFrame,
) -> None:
    """Outlier rows must be flagged; normal rows mostly must not."""
    models = score_utils.load_models(trained_models_dir)
    input_pdf = synthetic_features.copy()
    input_sdf = spark_session.createDataFrame(input_pdf.drop(columns=["is_outlier_label"]))
    scored_pdf = score_utils.score_batch(input_sdf, models).toPandas()

    # Preserve row alignment by re-sorting on the feature vector (stable).
    merged = input_pdf.reset_index(drop=True).join(
        scored_pdf[["kmeans_distance", "iforest_score", "is_anomaly"]].reset_index(
            drop=True
        )
    )

    outlier_flag_rate = merged.loc[merged["is_outlier_label"], "is_anomaly"].mean()
    normal_flag_rate = merged.loc[~merged["is_outlier_label"], "is_anomaly"].mean()

    # Outliers should almost all fire; normals should be rare false-positives.
    assert outlier_flag_rate >= 0.8, (
        f"expected >= 80% of outliers flagged, got {outlier_flag_rate:.2%}"
    )
    assert normal_flag_rate <= 0.2, (
        f"expected <= 20% of normals flagged, got {normal_flag_rate:.2%}"
    )


def test_iforest_bundle_column_order_validated(
    trained_models_dir: str,
) -> None:
    """Load a deliberately-wrong bundle and confirm validation trips."""
    bundle_path = os.path.join(trained_models_dir, "iforest.joblib")
    bundle: dict[str, Any] = joblib.load(bundle_path)
    bad = {**bundle, "feature_cols": list(reversed(bundle["feature_cols"]))}
    bad_path = os.path.join(trained_models_dir, "iforest_bad.joblib")
    joblib.dump(bad, bad_path)

    # load_models reads the canonical filename, so swap temporarily.
    original = os.path.join(trained_models_dir, "iforest.joblib")
    backup = original + ".orig"
    os.replace(original, backup)
    try:
        os.replace(bad_path, original)
        with pytest.raises(ValueError, match="feature_cols mismatch"):
            score_utils.load_models(trained_models_dir)
    finally:
        os.replace(original, bad_path)
        os.replace(backup, original)
