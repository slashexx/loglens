# loglens — real-time web log analytics and anomaly detection

One-command big data demo: NASA HTTP logs → HDFS → Kafka → Spark Structured Streaming
(parse + featurize + K-Means + Isolation Forest) → Elasticsearch + MongoDB → Kibana
dashboard. Everything boots with `make demo`.

> **Status:** scaffolding + contracts in place. Components are being built in parallel by
> four teammates. README will be fleshed out as each component lands.

## Quickstart

```bash
git clone git@github.com:slashexx/loglens.git
cd loglens
make demo      # brings up the full stack + runs the pipeline end-to-end
```

## Layout

```
loglens/
├── docker-compose.yml        # full stack
├── infra/                    # hadoop env, wait-for helpers
├── data/                     # dataset download + HDFS loader
├── producer/                 # Kafka producer (Python)
├── spark/                    # Structured Streaming job + parsers + features
├── ml/                       # K-Means + Isolation Forest training + scoring
├── storage/                  # ES template, Mongo init, Kibana dashboard
├── tests/                    # unit tests + end-to-end smoke test
└── docs/                     # architecture, contracts, runbook, demo
```

See `docs/ARCHITECTURE.md` for the data-flow diagram and `docs/CONTRACTS.md` for the
cross-component interface spec.
