# Architecture

```
                ┌─────────────────────────┐
                │  Web server log dataset │   NASA HTTP logs (primary)
                │  (NASA / Loghub)        │   Loghub Apache (fallback)
                └───────────┬─────────────┘
                            ▼
                ┌─────────────────────────┐
                │          HDFS           │   hdfs://namenode:9000/logs/raw/
                │    Raw log storage      │
                └───────────┬─────────────┘
                            │
              ┌─────────────┴──────────────┐
              ▼                            ▼
  ┌─────────────────────┐       ┌────────────────────┐
  │  Kafka producer     │       │ Spark MLlib batch  │   scheduled / one-shot
  │  (tails HDFS file)  │       │ trainer            │   reads HDFS, writes
  └─────────┬───────────┘       │ (K-Means + IForest)│   ./models/*
            ▼                   └─────────┬──────────┘
  ┌─────────────────────┐                 │
  │  Kafka topic        │                 │ (loaded at startup)
  │  raw-logs           │                 ▼
  └─────────┬───────────┘       ┌────────────────────┐
            └──────────────────▶│ Spark Structured   │
                                │ Streaming          │
                                │  parse →           │
                                │  featurize →       │
                                │  score →           │
                                │  fan-out sinks     │
                                └────┬──────────┬────┘
                                     │          │
                          ┌──────────▼──┐   ┌───▼─────────┐
                          │Elasticsearch│   │  MongoDB    │
                          │enriched     │   │ session +   │
                          │events +     │   │ pattern     │
                          │scores       │   │ aggregates  │
                          └──────┬──────┘   └─────────────┘
                                 ▼
                          ┌─────────────┐
                          │   Kibana    │
                          │  dashboard  │
                          └─────────────┘
```

## Data flow

1. **Batch ingest.** `data/download_dataset.sh` fetches the NASA HTTP logs (Jul + Aug 1995)
   from the original Lawrence Berkeley Lab mirror. If unreachable, it falls back to the
   Loghub Apache dataset. `data/load_to_hdfs.sh` copies the raw files into
   `hdfs://namenode:9000/logs/raw/`.

2. **Batch training.** `ml/train_kmeans.py` reads raw logs from HDFS, parses them using
   `spark/parsers.py`, builds features via `spark/features.py`, and fits a Spark ML
   pipeline (`VectorAssembler → StandardScaler → KMeans(k=8)`). The fitted PipelineModel
   is saved to `./models/kmeans/`. `ml/train_isolation_forest.py` loads up to 500k feature
   rows into pandas, fits `IsolationForest(contamination=0.02, n_estimators=200)`, and
   dumps a `{scaler, model}` bundle to `./models/iforest.joblib`. Both emit
   `models/metadata.json`.

3. **Stream produce.** `producer/producer.py` streams lines from the HDFS raw file via
   WebHDFS (or a local fallback) to the Kafka topic `raw-logs`, at a configurable rate
   (`RATE_EVENTS_PER_SEC`, default 200). Message key is the source IP.

4. **Stream process.** `spark/streaming_job.py` reads Kafka, parses each line, builds
   1-minute tumbling-window features per IP with a 2-minute watermark, and scores each
   feature row using both models (via `ml/score_utils.score_batch`). It then fans out:
   - enriched per-event stream → Elasticsearch index `web-logs-%{+yyyy.MM.dd}`
   - 5-minute IP windows → MongoDB `logs_analytics.ip_sessions`
   - hourly endpoint aggregates → MongoDB `logs_analytics.endpoint_patterns`

5. **Visualize.** Kibana loads a pre-built dashboard ("Web traffic and anomalies")
   imported via `storage/kibana_import.sh`. Four panels: events per minute, top 20 IPs,
   status distribution, anomaly timeline.

## Why this split

- **HDFS as batch layer.** The training set is bounded (NASA logs ≈ 3.4M events). HDFS
  gives us a realistic distributed-storage substrate without pretending the stream is the
  source of truth.
- **Kafka as buffer.** Decouples producer rate from Spark consumption. Partitioning by IP
  gives us deterministic per-IP ordering for windowed aggregates.
- **Spark Structured Streaming.** Single engine for both batch training and streaming
  inference. The feature-building code in `spark/features.py` is reused by both paths.
- **Two ML models.** K-Means gives us a distance-to-centroid score (cheap, good for
  behavioral drift). Isolation Forest is density-based and better at catching sparse
  outliers. `is_anomaly = distance_above_p99 OR iforest==1` — union of recalls.
- **Elasticsearch + MongoDB.** ES for full-text + Kibana dashboards. Mongo for document
  aggregates that don't need inverted indexes (session rollups, endpoint patterns).
