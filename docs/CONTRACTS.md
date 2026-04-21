# Shared contracts

Binding interface spec between teammates. Do not change any section here without lead
approval — teammates' code depends on these being stable.

## 1. Kafka

- **Topic name:** `raw-logs`
- **Partitions:** 3, **replication:** 1
- **Message value:** single raw log line (UTF-8 string), one event per message
- **Message key:** source IP address (string) — used for partitioning
- **No headers required**

## 2. Parsed event schema (Spark DataFrame)

Produced by `spark/parsers.py::parse_log_line`:

| Column | Type | Notes |
|---|---|---|
| `ip` | string | source IP |
| `timestamp` | timestamp | parsed from log |
| `method` | string | GET/POST/... |
| `endpoint` | string | path |
| `protocol` | string | HTTP/1.0 etc. |
| `status` | int | 200, 404, 500... |
| `bytes` | long | response size; 0 if `-` |
| `user_agent` | string | nullable |
| `referer` | string | nullable |
| `raw` | string | original line |

## 3. Feature vector (for ML)

Produced by `spark/features.py::build_features` in 1-minute tumbling windows keyed by `ip`:

| Column | Type | Notes |
|---|---|---|
| `window_start` | timestamp | |
| `ip` | string | |
| `req_count` | long | requests in window |
| `error_4xx_count` | long | |
| `error_5xx_count` | long | |
| `unique_endpoints` | long | distinct paths |
| `bytes_total` | long | sum |
| `bytes_mean` | double | |
| `bytes_stddev` | double | 0.0 if single event |
| `get_ratio` | double | GET / total |
| `post_ratio` | double | POST / total |

`score_utils.FEATURE_COLS` (owned by ML) must list these 9 numeric columns in this exact
order: `req_count`, `error_4xx_count`, `error_5xx_count`, `unique_endpoints`, `bytes_total`,
`bytes_mean`, `bytes_stddev`, `get_ratio`, `post_ratio`.

## 4. Elasticsearch

- **Index pattern:** `web-logs-%{+yyyy.MM.dd}` (daily rollover)
- **Template:** applied by `storage/es_init.sh` before streaming starts
- **Required fields:** all of section 2 plus `kmeans_distance` (float), `iforest_score`
  (float), `is_anomaly` (boolean)

## 5. MongoDB

- **Database:** `logs_analytics`
- **Collections:**
  - `ip_sessions` — one document per `(ip, 5-min window)` with aggregates from section 3
  - `endpoint_patterns` — one document per `(endpoint, hour)` with counts + avg latency proxy
- **Indexes:**
  - `ip_sessions.{ip: 1, window_start: -1}`
  - `endpoint_patterns.{endpoint: 1, hour: -1}`

## 6. Model artifacts

- `./models/kmeans/` — Spark ML PipelineModel
- `./models/iforest.joblib` — scikit-learn IsolationForest + StandardScaler bundle
- `./models/metadata.json` — `{"trained_at": iso8601, "feature_cols": [...], "kmeans_k": int,
  "iforest_contamination": float}`
- Streaming job loads both at startup and fails fast if either is missing.

## 7. Scoring function signature

`ml/score_utils.py` exports:

```python
FEATURE_COLS: list[str]            # order fixed, see section 3

def load_models(models_dir: str) -> dict:
    """Returns {'kmeans': PipelineModel, 'iforest': {'scaler': ..., 'model': ...},
               'metadata': {...}, 'kmeans_threshold': float}."""

def score_batch(features_df: DataFrame, models: dict) -> DataFrame:
    """Returns features_df with three new columns:
       - kmeans_distance: float (distance to nearest centroid)
       - iforest_score: float (1 if anomaly, 0 otherwise)
       - is_anomaly: boolean (kmeans_distance > threshold OR iforest_score == 1)."""
```

Both models are broadcast so they serialize to Spark executors.

## 8. Host ports

| Service | Host port |
|---|---|
| HDFS namenode UI | 9870 |
| HDFS namenode RPC | 9000 |
| Kafka (host listener) | 9092 |
| Spark master UI | 8080 |
| Elasticsearch | 9200 |
| Kibana | 5601 |
| MongoDB | 27017 |

## 9. Docker Compose network

Single user-defined bridge network named `logs-net`. All services attach to it. Service
hostnames inside the network: `namenode`, `datanode`, `kafka`, `zookeeper`, `spark-master`,
`spark-worker`, `elasticsearch`, `kibana`, `mongodb`.

## 10. Environment variables (defaults in `.env.example`)

| Variable | Default | Consumer |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `kafka:9092` (in-net) / `localhost:9092` (host) | producer, spark |
| `KAFKA_TOPIC` | `raw-logs` | producer, spark |
| `RATE_EVENTS_PER_SEC` | `200` | producer |
| `HDFS_NAMENODE` | `hdfs://namenode:9000` | producer, spark, ml |
| `HDFS_WEBHDFS` | `http://namenode:9870` | producer |
| `HDFS_RAW_PATH` | `/logs/raw` | producer, ml |
| `ES_HOSTS` | `http://elasticsearch:9200` | spark, storage |
| `ES_INDEX_PATTERN` | `web-logs` | spark, storage |
| `MONGO_URI` | `mongodb://mongodb:27017` | spark, storage |
| `MONGO_DB` | `logs_analytics` | spark, storage |
| `MODELS_DIR` | `/models` (in spark container) / `./models` (on host) | spark, ml |
| `CHECKPOINT_DIR` | `/tmp/checkpoints/streaming` | spark |
