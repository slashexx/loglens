# Project: Real-time log analytics and anomaly detection

## Stack
Hadoop (HDFS) • Kafka • Spark Structured Streaming • Elasticsearch • MongoDB • Kibana • scikit-learn + Spark MLlib

## Coding conventions
- Python 3.11, type hints on all public functions, `ruff` clean
- Structured logging via `logging` module; no `print()` except in CLI entrypoints
- All services must be startable via `docker compose`
- Configuration via environment variables, defaults in `.env.example`
- Pin image tags and package versions (see section 4 of the mission brief); never use `latest`

## Do not
- Edit files owned by another teammate (ownership map below and in `docs/CONTRACTS.md`)
- Change contracts in `docs/CONTRACTS.md` without lead approval
- Commit the dataset, HDFS data, model artifacts, or checkpoints (all gitignored)
- Use `latest` image tags
- Run `git config --global` anything. This laptop's global git is set to the `dhruvpuri-aspora`
  work account; this repo is configured per-repo for `slashexx` and must stay that way. If
  `git log` ever shows an `@aspora` author, stop and tell the lead.
- Run `git push`. Only the lead pushes. Stage and commit your own files only and notify the
  lead when ready.
- Run any command that affects systems outside this repository. No `kubectl` against the
  active cluster, no changes to global configuration, no writes outside `/Users/apple/loglens`.
  If Kubernetes is required for any reason, spin up a fresh `kind` cluster and switch context
  to it — never touch the current cluster.

## Always
- Run your component in isolation before declaring done
- Write at least one test for code you own
- Update the top-level README section that covers your component

## File ownership (binding)
| Owner | Files |
|---|---|
| LEAD | `CLAUDE.md`, `README.md`, `Makefile`, `docs/**`, `tests/smoke_e2e.sh`, `.claude/**` |
| DATAENG | `docker-compose.yml`, `.env.example`, `infra/**`, `data/**`, `producer/**` |
| STREAMING | `spark/**`, `tests/test_parsers.py`, `tests/test_features.py` |
| STORAGE | `storage/**` |
| ML | `ml/**`, `tests/test_models.py` |

`spark/schemas.py` is the single shared read-only file: STREAMING writes it, ML imports it.
No one else writes it. If a teammate needs a change to a file they don't own, they post a
message to the owner — they never edit it.

## Shared contracts at a glance
- **Kafka topic** `raw-logs`, 3 partitions, value = raw log line (UTF-8), key = source IP
- **Elasticsearch index** `web-logs-%{+yyyy.MM.dd}` with enriched events (parsed fields +
  `kmeans_distance`, `iforest_score`, `is_anomaly`)
- **MongoDB** database `logs_analytics`, collections `ip_sessions` and `endpoint_patterns`
- **Model artifacts** under `./models/` — `kmeans/` (Spark PipelineModel),
  `iforest.joblib` (sklearn bundle), `metadata.json`

Full contract: `docs/CONTRACTS.md`.
