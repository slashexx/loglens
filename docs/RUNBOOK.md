# RUNBOOK

Day-to-day operations for loglens. Everything in this file assumes the repo
is cloned and you're in its root.

## 0. Prerequisites

- Docker Engine ≥ 24 and Docker Compose v2
- macOS / Linux host with ≥ 8 GB free RAM (12 GB recommended)
- Bash, curl, gunzip available on PATH
- Ports free: 9092, 9200, 5601, 27017, 8080, 9870, 9000, 2181

Run `make setup` once to copy `.env.example` → `.env`.

## 1. Cold start

```bash
make up          # brings up every service, waits for healthchecks
make ingest      # NASA logs (fallback: Loghub) → data/raw → HDFS
make train       # K-Means + Isolation Forest → ./models/
make dashboard   # ES template + Kibana dashboard
make mongo-init  # Mongo collections + indexes
make stream-bg   # Structured Streaming job in the background
make produce     # producer in the foreground (Ctrl+C to stop)
```

Or, in one shot: `make demo`.

Verify with `make smoke`.

## 2. Warm restart

After `make down`, volumes are preserved (HDFS namenode data, ES indices,
Mongo collections, Kafka topics, downloaded dataset, trained models).
`make up && make stream-bg && make produce` is enough to resume.

## 3. Tearing down

- `make down` — stops containers, keeps volumes and data
- `make clean` — `down -v` and removes `data/raw/`, `models/`, checkpoints

## 4. Common operations

### Change event rate

```bash
RATE_EVENTS_PER_SEC=500 make produce
```

Or edit `.env` persistently.

### Inject a burst-IP anomaly

```bash
make produce-burst
```

This runs the producer with `--burst-ip 10.0.0.99 --burst-rate 2000`. The
anomaly timeline panel should spike within ~60 seconds.

### Force retraining

```bash
rm -rf models/ && make train
```

### Check streaming progress

- Spark master UI → http://localhost:8080 — running jobs / stages
- `docker compose logs -f spark-master` — driver logs (streaming_job.py stdout)
- Kibana → Discover → `web-logs-*` — live event stream
- `curl -s http://localhost:9200/_cat/indices/web-logs-*?v` — index sizes

### Inspect Mongo aggregates

```bash
docker compose exec mongodb mongosh logs_analytics \
    --eval 'db.ip_sessions.find({}, {ip:1,window_start:1,req_count:1,any_anomaly:1}).sort({window_start:-1}).limit(5)'
```

### Re-import the Kibana dashboard after editing the NDJSON

```bash
make dashboard
```

The importer uses `?overwrite=true`, so it's safe to re-run.

## 5. Log locations

- Compose-level: `docker compose logs -f <service>`
- Spark driver checkpoints: `/tmp/checkpoints/streaming` (inside `spark-master`)
- Producer logs: `docker compose --profile producer logs -f producer`

## 6. Known rough edges

- First `make up` cold-pulls ~4 GB of images (Elasticsearch + Bitnami Spark
  + Kafka images are the largest). Subsequent runs are fast.
- On macOS, Docker Desktop's default memory (2 GB) is not enough; raise it
  to 8 GB in Docker Desktop → Resources.
- Isolation Forest training samples up to 500k rows into the driver's
  pandas memory. On the full NASA dataset this stays well under 500 MB,
  but if you swap in a larger corpus, tune `n_estimators` and subsample
  size.
- The streaming job uses `--packages` to pull three Spark connectors on
  first start. This needs outbound internet from `spark-master`. In an
  air-gapped run, pre-download the jars into the bitnami/spark image and
  switch to `--jars`.

## 7. Observability quick-reference

- **Latency** — not directly exposed; approximate from Spark UI (input
  rate vs processing time in the Structured Streaming tab).
- **Traffic** — Kafka `raw-logs` lag: `docker compose exec kafka
  kafka-consumer-groups --bootstrap-server localhost:9092 --describe
  --group <group>` (streaming job uses auto-generated group IDs).
- **Errors** — `docker compose logs --tail=200 spark-master | grep ERROR`.
- **Saturation** — worker memory `docker stats`; Spark UI → Executors tab.

## 8. Reset in case of trouble

```bash
make clean
docker system prune -f   # reclaim dangling images/networks
make demo                # from scratch
```
