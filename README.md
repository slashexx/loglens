# loglens

Real-time web log analytics and anomaly detection, end-to-end, in one command.
NASA HTTP logs → HDFS → Kafka → Spark Structured Streaming (parse + featurize +
K-Means + Isolation Forest) → Elasticsearch + MongoDB → Kibana dashboard.

---

## Architecture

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
  │  Kafka producer     │       │ Spark MLlib batch  │
  │  (WebHDFS tail)     │       │ trainer            │
  └─────────┬───────────┘       │ (K-Means + IForest)│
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
                          │enriched     │   │ ip_sessions │
                          │events +     │   │ endpoint_   │
                          │scores       │   │ patterns    │
                          └──────┬──────┘   └─────────────┘
                                 ▼
                          ┌─────────────┐
                          │   Kibana    │
                          │  dashboard  │
                          └─────────────┘
```

Full details: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md). The cross-component
interface spec is in [`docs/CONTRACTS.md`](docs/CONTRACTS.md).

---

## What's inside

| Path | Role |
|---|---|
| `docker-compose.yml` | Whole stack: Zookeeper, Kafka, HDFS namenode + datanode, Spark master + worker, Elasticsearch, Kibana, MongoDB, producer |
| `infra/` | Hadoop env file, portable `wait-for.sh` |
| `data/` | Dataset download script + HDFS loader |
| `producer/` | Python Kafka producer (confluent-kafka), reads WebHDFS or local file, rate-limited, supports `--burst-ip` |
| `spark/` | `schemas.py`, `parsers.py` (CLF/Combined), `features.py` (1-min per-IP windows), `streaming_job.py`, `submit_streaming.sh` |
| `ml/` | `train_kmeans.py`, `train_isolation_forest.py`, `score_utils.py` (streaming interface), `evaluate.py`, `submit_training.sh` |
| `storage/` | ES index template, Mongo init JS, Kibana dashboard NDJSON, importer scripts |
| `tests/` | Unit tests per component + `smoke_e2e.sh` |
| `docs/` | `ARCHITECTURE.md`, `CONTRACTS.md`, `RUNBOOK.md`, `DEMO.md` |
| `Makefile` | One-command targets (`demo`, `up`, `ingest`, `train`, `stream`, `produce`, `dashboard`, `test`, `down`, `clean`) |

---

## Quickstart

```bash
git clone git@github.com:slashexx/loglens.git
cd loglens
make setup        # copies .env
make demo         # full pipeline; Ctrl+C stops the producer
```

Expected runtime on a 16 GB / 8-core machine:

| Step | ~time |
|---|---|
| `make up` (pull images first time, then health checks) | 3–5 min cold, 30 s warm |
| `make ingest` (download NASA + load HDFS) | 60 s |
| `make train` (K-Means + Isolation Forest) | 60–90 s |
| `make stream-bg` + `make produce` | starts immediately; events flow at 200 ev/s |

Services you can open once `make up` is done:

- HDFS namenode UI — http://localhost:9870
- Spark master UI — http://localhost:8080
- Elasticsearch — http://localhost:9200
- Kibana — http://localhost:5601 (dashboard *Web traffic and anomalies*)
- MongoDB — `mongodb://localhost:27017`

---

## Manual, step by step

Each target is idempotent; you can run them independently.

```bash
make setup         # copy .env.example -> .env
make up            # docker compose up -d + wait for healthchecks
make ingest        # data/download_dataset.sh + data/load_to_hdfs.sh
make dashboard     # POST ES index template + import Kibana dashboard
make mongo-init    # mongosh < storage/mongo_init.js
make train         # spark-submit train_kmeans.py + train_isolation_forest.py
make stream-bg     # background the streaming job
make produce       # start the Kafka producer (foreground; Ctrl+C to stop)
make smoke         # assert end-to-end flow via ES + Mongo
make down          # stop services (volumes preserved)
make clean         # down -v + rm data/raw, models, checkpoints
```

A demo anomaly burst:

```bash
make produce-burst    # overlays 2000 ev/s from IP 10.0.0.99 on top of normal replay
```

---

## Dashboard

Four panels, 2×2 grid, last 15 minutes time window, auto-refresh every 10 seconds:

- **Events per minute** — line chart, `count` bucketed by `timestamp` (1-min interval)
- **Top 20 source IPs** — horizontal bar, `terms` aggregation on `ip.keyword`
- **Status code distribution** — donut, `terms` on `status`
- **Anomaly timeline** — area chart filtered to `is_anomaly: true`, `count` per minute

Imported by `storage/kibana_import.sh` (called by `make dashboard`). The
NDJSON is committed at `storage/kibana_saved_objects.ndjson`.

---

## ML notes

Two complementary detectors score each 1-minute per-IP feature window:

**K-Means (Spark ML, k=8, seed=42)** — `VectorAssembler → StandardScaler → KMeans`.
At training time we compute distance to the nearest centroid for every
training row and take the 99th percentile as `kmeans_threshold`. At inference
time, a feature window with distance > threshold is flagged.

**Isolation Forest (scikit-learn, n_estimators=200, contamination=0.02)** —
density-based; cheap to apply via a vectorized `pandas_udf`. Flags an event
whenever the trained model predicts `-1`.

```
is_anomaly = (kmeans_distance > kmeans_threshold) OR (iforest_score == 1)
```

Union-of-recalls, so we catch both "volumetric drift" (K-Means) and "sparse
outliers" (IForest). `ml/evaluate.py` prints silhouette, anomaly rate, and
distance percentiles on a holdout sample.

The 9 feature columns (fixed order per `docs/CONTRACTS.md` §7):
`req_count, error_4xx_count, error_5xx_count, unique_endpoints, bytes_total,
bytes_mean, bytes_stddev, get_ratio, post_ratio`.

---

## Datasets

- **Primary:** NASA HTTP logs, July + August 1995 — Lawrence Berkeley Lab
  trace archive. ~3.4M events, ~205 MB gzipped. License: public domain.
  Source: `https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html`.
- **Fallback:** Loghub Apache 2k (`Apache_2k.log`, ~2k events) — used only
  when the NASA FTP mirror is unreachable. Source:
  `https://github.com/logpai/loghub` (MIT license).

`data/download_dataset.sh` fetches primary first, falls back automatically.

---

## Tech stack

| Layer | Tool | Pinned image / package |
|---|---|---|
| Storage | HDFS 3.2 | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8`, `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` |
| Messaging | Kafka 3.7 + Zookeeper | `confluentinc/cp-kafka:7.6.0`, `confluentinc/cp-zookeeper:7.6.0` |
| Compute | Spark 3.5 (PySpark) | `bitnami/spark:3.5.1` |
| Search | Elasticsearch 8.13 | `docker.elastic.co/elasticsearch/elasticsearch:8.13.4` |
| Dashboard | Kibana 8.13 | `docker.elastic.co/kibana/kibana:8.13.4` |
| Document store | MongoDB 7 | `mongo:7.0` |
| Language | Python 3.11 | |
| ML | `scikit-learn==1.4.2`, `pyspark[sql,ml]==3.5.1`, `joblib==1.3.2` | |
| Connectors | `spark-sql-kafka-0-10_2.12:3.5.1`, `elasticsearch-spark-30_2.12:8.13.4`, `mongo-spark-connector_2.12:10.3.0` | |

No `latest` tags anywhere.

---

## Troubleshooting

**Port conflict** — something already on 9092/9200/5601/27017/8080/9870.
Identify with `lsof -i :9200` etc, stop the conflicting service, or override
in `.env`.

**Elasticsearch won't start** — usually `vm.max_map_count` too low on Linux.
`sudo sysctl -w vm.max_map_count=262144` (persist in `/etc/sysctl.conf`).

**OOM on Spark worker** — default worker memory is 2 GB. Cut it to 1 GB in
`docker-compose.yml` (`SPARK_WORKER_MEMORY`) or raise Docker Desktop's
memory limit to 8+ GB.

**NASA FTP mirror unreachable** — `data/download_dataset.sh` falls back to
Loghub automatically. If both fail, check outbound HTTPS; point
`DATASET_URL` at any CLF/Combined log you have and re-run.

**Streaming job fails: `No module named 'spark'`** — you're running
`streaming_job.py` outside the compose cluster. The packaging is set up for
execution inside `spark-master`; run via `make stream` / `make stream-bg`.

**Producer shows `Broker: Unknown topic`** — Kafka started, topic not
created yet. `make kafka-topic` creates it idempotently; `make stream` and
`make produce` already depend on it.

**Kibana dashboard panels empty** — Either the index template wasn't
applied (`make dashboard` again) or no events have been indexed yet (wait
15 s after starting the producer, or check `curl localhost:9200/_cat/indices`).

---

## Credits

- NASA HTTP log dataset courtesy of the **Internet Traffic Archive** (Lawrence Berkeley National Laboratory).
- Loghub Apache dataset courtesy of **LogPAI / Loghub** (MIT).
- Hadoop images from the **big-data-europe** project.

Built for a one-command demo — contributions and pull requests welcome.
