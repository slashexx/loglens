# Demo script

A 10-minute walk-through. Every step corresponds to a `make` target.

## Setup (once, ahead of time)

```bash
git clone git@github.com:slashexx/loglens.git
cd loglens
make setup
docker compose pull    # prefetch images so the live demo doesn't wait for downloads
```

## Stage 0 — pitch (30 s)

> "loglens replays NASA's 1995 web server logs through a realistic big-data
> pipeline — HDFS, Kafka, Spark Structured Streaming, Elasticsearch,
> MongoDB, Kibana — and flags anomalies with two complementary ML models.
> Everything boots with `make demo`."

## Stage 1 — boot the stack (2 min)

```bash
make up
```

While services come up, open three browser tabs:

1. http://localhost:9870 — **HDFS namenode UI**. Will be empty; we load data next.
2. http://localhost:8080 — **Spark master UI**. One worker, zero applications.
3. http://localhost:5601 — **Kibana**. Home page; no data yet.

## Stage 2 — ingest the dataset (60 s)

```bash
make ingest
```

Narrate: "NASA HTTP logs, July and August 1995, ~3.4 million requests. If
the FTP mirror is slow, we fall back to a smaller Loghub Apache dataset."

Refresh the HDFS UI → Browse `/logs/raw/` → the two `.log` files show up.

## Stage 3 — train both ML models (90 s)

```bash
make train
```

Narrate: "K-Means in Spark MLlib gives us distance-to-centroid as a
behavioral-drift score. Isolation Forest in scikit-learn catches sparse
outliers that cluster methods miss. The 99th percentile of training
distances becomes our K-Means threshold."

When the two `spark-submit`s finish:

```bash
ls -lah models/
cat models/metadata.json
```

Show `kmeans/`, `iforest.joblib`, and `metadata.json` with training
timestamp, feature list, `kmeans_k`, threshold, and contamination.

## Stage 4 — start the streaming job (30 s)

```bash
make dashboard   # apply ES index template and import the Kibana dashboard
make mongo-init  # create Mongo collections and indexes
make stream-bg   # streaming job in the background
```

Open the Spark master UI (refresh) → one running application named
`loglens-streaming`. Click it → four active streaming queries (ES, ip_sessions,
endpoint_patterns, and the stream-stream join).

## Stage 5 — start the producer, watch events flow (2 min)

In a new terminal:

```bash
make produce
```

Narrate what's happening: "Producer reads the HDFS file line by line via
WebHDFS, keys each message by source IP, and pushes to the Kafka topic
`raw-logs` at 200 events per second." You can also point to the producer
log output (progress every 10k events).

In Kibana:

- Discover → `web-logs-*` → events appear within 10–15 seconds.
- Dashboards → **Web traffic and anomalies** → the *Events per minute*
  panel ramps up; *Top 20 source IPs* fills; *Status code distribution*
  shows the mix; *Anomaly timeline* starts to register occasional spikes.

## Stage 6 — trigger a synthetic anomaly (60 s)

Stop the producer (Ctrl+C) and restart it with a burst:

```bash
make produce-burst
```

This overlays 2000 events/s from a single attacker IP (`10.0.0.99`)
hitting `/admin`. Within a minute:

- **Top 20 source IPs** in Kibana now has `10.0.0.99` dominating the top
  bar.
- **Anomaly timeline** spikes — both K-Means (far from any training
  centroid) and Isolation Forest (rare 1-minute feature vector with
  extreme `req_count`) fire.

Query the raw anomalies for credibility:

```bash
curl -s 'http://localhost:9200/web-logs-*/_search?size=3&pretty' \
  -H 'content-type: application/json' \
  -d '{"query":{"term":{"is_anomaly":true}},"sort":[{"timestamp":"desc"}]}'
```

## Stage 7 — NoSQL side (30 s)

```bash
docker compose exec mongodb mongosh logs_analytics --quiet --eval \
    'db.ip_sessions.find({any_anomaly:true}).sort({window_start:-1}).limit(3).pretty()'
```

Narrate: "5-minute rollups per IP. Useful for session-level alerting
downstream of Spark. `endpoint_patterns` is the same idea at the endpoint
level, hourly."

## Stage 8 — prove it end-to-end (30 s)

```bash
make smoke
```

Script asserts: ES is reachable, the template is installed, ≥ 10k events
are indexed, ≥ 1 anomaly flagged, Kibana has the dashboard, Mongo
collections are populated, HDFS holds the raw data. Green check-marks all
the way.

## Stage 9 — shutdown (30 s)

```bash
make down          # stops everything; volumes preserved
# or, for a true reset:
# make clean
```

Closing note:

> "Everything you saw is pinned to specific image versions and Python
> package versions. `make clean && make demo` on a fresh machine
> reproduces it end-to-end in about five minutes."
