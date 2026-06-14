# Traffic Monitoring IoT — task runner.
# Run `make help` to see everything.

SHELL := /bin/bash
VENV  := .venv
PY    := $(VENV)/bin/python
PIP   := $(VENV)/bin/pip

SPARK_PACKAGES := org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1
SPARK_SUBMIT   := /opt/spark/bin/spark-submit --master local[*] \
	--conf spark.jars.ivy=/opt/ivy \
	--packages $(SPARK_PACKAGES) \
	--conf spark.cassandra.connection.host=cassandra \
	--conf spark.sql.shuffle.partitions=4 \
	--conf spark.ui.showConsoleProgress=false

.DEFAULT_GOAL := help

.PHONY: help venv build up down init train simulate stream stream-bg stream-stop dashboard demo trigger benchmark consume cqlsh ps logs clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

venv: ## Create the Python venv and install host dependencies
	python3 -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -r simulator/requirements.txt -r dashboard/requirements.txt -r streaming/requirements.txt

build: ## Build the custom Spark image (pre-warms connector jars)
	docker compose build

up: ## Start Kafka, Cassandra and Spark
	docker compose up -d --build
	@echo ">> Waiting for services to become healthy..."
	@until [ "$$(docker inspect -f '{{.State.Health.Status}}' traffic-cassandra 2>/dev/null)" = "healthy" ]; do sleep 3; printf "."; done
	@echo " cassandra ready."

down: ## Stop all services
	docker compose down

init: ## Create the Cassandra keyspace, tables and seed sensor metadata
	docker compose exec -T cassandra cqlsh -f /init.cql
	@echo ">> Cassandra schema created."

train: ## Train the ML model (scikit-learn) -> ml/model.pkl
	$(PY) streaming/train_model.py

simulate: ## Run the traffic sensor simulator (Ctrl-C to stop)
	$(PY) simulator/traffic_simulator.py

# Refuse to start a second stream — two queries on one checkpoint crash both.
# The [t] bracket stops pgrep from matching its own wrapper shell.
define ensure_no_stream
	@if docker compose exec -T spark bash -lc 'pgrep -f "[t]raffic_stream.py" >/dev/null 2>&1'; then \
		echo "!! A Spark stream is already running. Stop it first:  make stream-stop"; \
		exit 1; \
	fi
endef

stream: ## Submit the Spark Structured Streaming job (foreground)
	$(call ensure_no_stream)
	docker compose exec spark $(SPARK_SUBMIT) /app/streaming/traffic_stream.py

stream-bg: ## Submit the Spark streaming job in the background
	$(call ensure_no_stream)
	docker compose exec -d spark $(SPARK_SUBMIT) /app/streaming/traffic_stream.py
	@echo ">> Spark streaming job started. UI: http://localhost:4040"

stream-stop: ## Stop the running Spark streaming job
	-docker compose exec -T spark bash -lc 'pkill -f "[t]raffic_stream.py"'
	@echo ">> stream stopped"

trigger: ## Trigger a live scenario, e.g. make trigger SENSOR=S03 SCENARIO=accident
	$(PY) simulator/control.py --sensor $(SENSOR) --scenario $(SCENARIO) --duration $(or $(DURATION),90)

benchmark: ## Run the performance benchmark (needs infra + stream running)
	$(PY) benchmark/load_test.py
	$(PY) benchmark/plot_results.py

dashboard: ## Run the FastAPI dashboard at http://localhost:8000
	@pkill -f "uvicorn [d]ashboard.app" 2>/dev/null; true   # free port 8000 from any stale instance
	$(PY) -m uvicorn dashboard.app:app --host 0.0.0.0 --port 8000 --app-dir .

demo: up init train ## One command for the defense: bring everything up, then stream + simulate + dashboard
	@echo ""
	@echo "============================================================"
	@echo " Infra is up, schema is ready, model is trained."
	@echo " Open three more terminals and run:"
	@echo "   make stream      # Spark processing"
	@echo "   make simulate    # sensor data -> Kafka"
	@echo "   make dashboard   # http://localhost:8000"
	@echo "============================================================"

consume: ## Debug: print raw messages from the readings topic
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server localhost:9092 --topic traffic-readings --from-beginning --max-messages 5

cqlsh: ## Open a cqlsh shell into Cassandra
	docker compose exec cassandra cqlsh

ps: ## Show service status
	docker compose ps

logs: ## Tail logs from all services
	docker compose logs -f --tail=100

clean: ## Stop services and delete all data + checkpoints
	docker compose down -v
	rm -rf checkpoints
