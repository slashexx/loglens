# loglens — real-time log analytics and anomaly detection
#
# Targets are idempotent; each can be run independently. `make demo` runs
# the whole pipeline end-to-end on a fresh clone.

SHELL       := /usr/bin/env bash
COMPOSE     := docker compose
SPARK_EXEC  := $(COMPOSE) exec -T spark-master
ES_URL      ?= http://localhost:9200
KIBANA_URL  ?= http://localhost:5601

.DEFAULT_GOAL := help

.PHONY: help
help:
	@echo "loglens targets:"
	@awk 'BEGIN{FS=":.*##"} /^[a-zA-Z_-]+:.*?##/{printf "  %-14s %s\n",$$1,$$2}' $(MAKEFILE_LIST)

.PHONY: setup
setup: ## Create local .env if missing; print prerequisites
	@[ -f .env ] || cp .env.example .env
	@echo "prereqs: docker (>=24), docker compose v2, bash, curl, gunzip, ~8GB free RAM"

.PHONY: up
up: ## Bring up all services (except producer profile) and wait for healthchecks
	$(COMPOSE) up -d --remove-orphans
	@echo "waiting for elasticsearch..."
	@for i in $$(seq 1 60); do curl -fsS "$(ES_URL)/_cluster/health?wait_for_status=yellow&timeout=5s" >/dev/null 2>&1 && break || sleep 3; done
	@echo "waiting for kibana..."
	@for i in $$(seq 1 60); do curl -fsS "$(KIBANA_URL)/api/status" 2>/dev/null | grep -q '"level":"available"' && break || sleep 3; done
	@echo "waiting for kafka..."
	@for i in $$(seq 1 30); do $(COMPOSE) exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break || sleep 2; done
	@echo "waiting for namenode..."
	@for i in $$(seq 1 30); do curl -fsS http://localhost:9870/ >/dev/null 2>&1 && break || sleep 2; done
	@echo "all services healthy"
	@$(MAKE) -s ports

.PHONY: ports
ports: ## Print service URLs
	@echo ""
	@echo "  HDFS namenode UI : http://localhost:9870"
	@echo "  Spark master UI  : http://localhost:8080"
	@echo "  Elasticsearch    : $(ES_URL)"
	@echo "  Kibana           : $(KIBANA_URL)"
	@echo "  MongoDB          : mongodb://localhost:27017"
	@echo ""

.PHONY: ingest
ingest: ## Download dataset + load into HDFS
	bash data/download_dataset.sh
	bash data/load_to_hdfs.sh

.PHONY: kafka-topic
kafka-topic: ## Ensure Kafka topic `raw-logs` exists (3 partitions)
	$(COMPOSE) exec -T kafka kafka-topics --bootstrap-server localhost:9092 \
		--create --if-not-exists --topic raw-logs --partitions 3 --replication-factor 1

.PHONY: train
train: ## Train K-Means + Isolation Forest; write to ./models/
	$(SPARK_EXEC) bash /opt/loglens/ml/submit_training.sh

.PHONY: stream
stream: kafka-topic ## Start Spark Structured Streaming job (foreground)
	$(SPARK_EXEC) bash /opt/loglens/spark/submit_streaming.sh

.PHONY: stream-bg
stream-bg: kafka-topic ## Start the streaming job in the background
	$(COMPOSE) exec -d spark-master bash /opt/loglens/spark/submit_streaming.sh
	@echo "streaming job launched in background; check http://localhost:8080"

.PHONY: produce
produce: kafka-topic ## Start the Kafka producer (uses `producer` compose profile)
	$(COMPOSE) --profile producer up --build producer

.PHONY: produce-burst
produce-burst: kafka-topic ## Producer with an anomaly burst from 10.0.0.99 at 2000 ev/s
	$(COMPOSE) --profile producer run --rm producer \
		python producer.py --burst-ip 10.0.0.99 --burst-rate 2000

.PHONY: dashboard
dashboard: ## Apply ES index template + import Kibana dashboard
	ES_HOSTS=$(ES_URL) bash storage/es_init.sh
	KIBANA_URL=$(KIBANA_URL) bash storage/kibana_import.sh

.PHONY: mongo-init
mongo-init: ## Create Mongo collections + indexes
	$(COMPOSE) exec -T mongodb mongosh --quiet < storage/mongo_init.js

.PHONY: demo
demo: up ingest train dashboard mongo-init stream-bg ## Full end-to-end demo (Ctrl+C to stop producer)
	@sleep 15
	$(MAKE) produce

.PHONY: test
test: ## Run unit tests + end-to-end smoke test
	@command -v pytest >/dev/null 2>&1 || { echo "pytest not installed; run 'pip install pytest pyspark==3.5.1 confluent-kafka==2.4.0 scikit-learn==1.4.2'"; exit 1; }
	pytest -q tests/
	bash tests/smoke_e2e.sh

.PHONY: smoke
smoke: ## Run the end-to-end smoke test only (requires `make demo` already running)
	bash tests/smoke_e2e.sh

.PHONY: logs
logs: ## Follow logs from all services
	$(COMPOSE) logs -f --tail=200

.PHONY: ps
ps: ## Show service status
	$(COMPOSE) ps

.PHONY: down
down: ## Stop all services (volumes preserved)
	$(COMPOSE) --profile producer down

.PHONY: clean
clean: ## Stop + remove containers, volumes, downloaded data, models, checkpoints
	-$(COMPOSE) --profile producer down -v
	rm -rf data/raw models checkpoints /tmp/checkpoints 2>/dev/null || true
	@echo "cleaned"
