# de-incident-lab.  `make help` lists everything.  Pure-Python targets need no Docker.
SHELL := /bin/bash
PY ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
LAB := PYTHONPATH=src $(PY) -m incident_lab.cli
DC := docker compose
export AIRFLOW_UID ?= $(shell id -u)
export LAB_UID ?= $(shell id -u)
N ?= 500
AMPLIFY ?= 50

SPARK_PKGS := org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4
SPARK_SUBMIT := /opt/spark/bin/spark-submit --master local[2] --driver-memory 1g \
	--conf spark.jars.ivy=/tmp/.ivy2 --packages $(SPARK_PKGS)
KAFKA_BIN := $(DC) exec kafka /opt/kafka/bin
TOPIC := job-postings-raw

.PHONY: help dev test lint check prep gen list status reset \
	up-kafka up-airflow up-airflow-docker up-lake down nuke ps stats \
	topics produce consume consume-crash consume-bronze lag partitions dlq replay sink-count \
	airflow-pool airflow-dags glue-silver silver-count lake-init lake-files \
	spark-stream spark-gold query cost-report model-report \
	sf-report sf-cost sf-duckdb

help: ## show this help
	@grep -hE '^[a-zA-Z0-9_%-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ---------- no Docker needed ----------------------------------------------------------
dev: ## create .venv with pytest + ruff
	python3 -m venv .venv && .venv/bin/pip install -q -r requirements-dev.txt

test: ## run all guardrail tests (no Docker)
	$(PY) -m pytest

lint: ## ruff
	$(PY) -m ruff check .

check: lint test ## lint + tests + compose validation
	$(DC) config -q && echo "docker compose config OK"

prep: ## create writable bind-mount dirs
	@mkdir -p lake data lab_state/exports .cache/ivy2 && chmod -R a+rwX lake data lab_state .cache 2>/dev/null || true

gen: prep ## write data/jobs.jsonl (N postings, deterministic)
	$(LAB) gen --n $(N) --out data/jobs.jsonl

list: ## list incidents
	@$(LAB) list

status: ## which incidents are currently broken
	@$(LAB) status

break-%: prep ## turn incident NN on, e.g. make break-03
	@$(LAB) break $*

reset-%: ## apply the reference fix for incident NN (turn the flag off)
	@$(LAB) reset $*

reset: ## reset every incident
	@$(LAB) reset all

cost-report: ## incident 14: Glue vs EMR monthly cost
	PYTHONPATH=src $(PY) -m incident_lab.reports cost

model-report: ## incidents 15-19: the "dashboard numbers" of the jobs model
	PYTHONPATH=src $(PY) -m incident_lab.reports model

# ---------- Snowflake-style warehouse (20-24): no Docker, no account ------------------
sf-report: ## incidents 20-24: one line per incident, broken or fixed per flag
	PYTHONPATH=src $(PY) -m incident_lab.reports warehouse

sf-cost: ## incident 22: credits from a QUERY_HISTORY CSV (CSV=... for your own export)
	PYTHONPATH=src $(PY) -m incident_lab.snowflake.credits $(if $(CSV),--csv $(CSV))

sf-duckdb: ## incidents 20/21/23/24 on DuckDB, broken vs fixed (needs duckdb in .venv)
	PYTHONPATH=src $(PY) -m incident_lab.runtime.warehouse_duckdb

# ---------- stacks (pick ONE profile at a time on a 16 GB laptop) ----------------------
up-kafka: prep ## kafka + s3 lake (~1.2 GB)
	$(DC) --profile kafka up -d --wait
	$(MAKE) topics lake-init

up-airflow: prep ## postgres + airflow + s3 lake (~2.5 GB) -> http://localhost:8080 (airflow/airflow)
	$(DC) --profile airflow up -d

up-airflow-docker: prep ## airflow that can launch glue/spark containers (mounts docker.sock!)
	DOCKER_GID=$$(stat -c %g /var/run/docker.sock) $(DC) -f docker-compose.yml \
	  -f docker-compose.dockerop.yml --profile airflow up -d

up-lake: prep ## s3 lake only (glue/spark jobs then run on demand)
	$(DC) --profile lake up -d --wait
	$(MAKE) lake-init

down: ## stop everything (keeps volumes)
	$(DC) --profile full --profile tools down --remove-orphans

nuke: ## stop everything AND delete volumes + lake + state
	-$(DC) run --rm --no-deps --user 0 --entrypoint sh spark -c 'rm -rf /tmp/.ivy2/* /opt/lab/lake/*'  # files owned by the spark uid
	$(DC) --profile full --profile tools down -v --remove-orphans
	rm -rf lake/* lab_state/*.db lab_state/*.json lab_state/exports

ps: ## containers
	$(DC) --profile full ps

stats: ## live memory usage
	docker stats --no-stream

# ---------- Kafka ---------------------------------------------------------------------
topics: ## create job-postings-raw (6 partitions) + DLQ
	$(KAFKA_BIN)/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
	  --topic $(TOPIC) --partitions 6 --replication-factor 1
	$(KAFKA_BIN)/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
	  --topic $(TOPIC).dlq --partitions 1 --replication-factor 1

produce: ## produce N postings (2 events each) keyed by source
	$(DC) run --rm app python -m incident_lab.runtime.producer --n $(N)

consume: ## consume into the SQLite serving table (+DLQ)
	$(DC) run --rm app python -m incident_lab.runtime.consumer

consume-crash: ## consume, then hard-crash after 300 rows BEFORE committing offsets
	-$(DC) run --rm app python -m incident_lab.runtime.consumer --crash-after 300

consume-bronze: ## consume and also land raw JSONL to s3://lake/bronze (no-Spark path)
	$(DC) run --rm app python -m incident_lab.runtime.consumer --group bronze-lander --bronze

lag: ## consumer group lag per partition (the #1 Kafka diagnostic)
	$(KAFKA_BIN)/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups

partitions: ## messages per partition (log-end offsets)
	$(KAFKA_BIN)/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $(TOPIC)

dlq: ## peek the dead-letter queue with headers
	$(KAFKA_BIN)/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $(TOPIC).dlq \
	  --from-beginning --timeout-ms 5000 --property print.headers=true --property print.offset=true

replay: ## rewind a STOPPED consumer group to the earliest offset (GROUP=jobs-serving-sink)
	$(KAFKA_BIN)/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group $(or $(GROUP),jobs-serving-sink) \
	  --topic $(TOPIC) --reset-offsets --to-earliest --execute

sink-count: ## rows vs distinct job_id in the serving sinks
	$(DC) run --rm app python -c "import sqlite3,glob; [print(f, sqlite3.connect(f).execute('select count(*), count(distinct job_id) from job_postings').fetchone()) for f in glob.glob('/lab/lab_state/serving*.db')]"

# ---------- Airflow -------------------------------------------------------------------
airflow-pool: ## create the 3-slot lake_pool used by incident 08
	$(DC) exec airflow airflow pools set lake_pool 3 "shared lake writers/sensors"

airflow-dags: ## list DAGs + import errors
	$(DC) exec airflow airflow dags list-import-errors; $(DC) exec airflow airflow dags list

# ---------- Lake: Glue + EMR stand-ins ------------------------------------------------
lake-init: ## create the s3://lake bucket on the local MinIO
	$(DC) run --rm app python -m incident_lab.runtime.lake_s3 init

lake-files: ## list lake files + small-file report (PREFIX=silver/)
	$(DC) run --rm app python -m incident_lab.runtime.lake_s3 files $(or $(PREFIX),silver/)

spark-stream: ## EMR stand-in: Structured Streaming Kafka -> bronze (availableNow)
	$(DC) run --rm spark $(SPARK_SUBMIT) /opt/lab/spark_jobs/stream_to_bronze.py

glue-silver: ## Glue 4.0 job: bronze -> silver (bookmarks emulated)
	$(DC) run --rm glue spark-submit /home/glue_user/workspace/glue_jobs/bronze_to_silver.py \
	  --JOB_NAME bronze_to_silver

silver-count: ## rows vs distinct postings in silver (DuckDB)
	$(DC) run --rm app python -c "from incident_lab.runtime.query import connect; print(connect().sql(\"select count(*) rows, count(distinct source||job_id) postings from read_parquet('s3://lake/silver/job_postings/*/*.parquet')\"))"

spark-gold: ## EMR stand-in: silver -> gold (UI on http://localhost:4040)
	$(DC) run --rm --service-ports spark $(SPARK_SUBMIT) /opt/lab/spark_jobs/gold_skills.py --amplify $(AMPLIFY)

query: ## Athena stand-in: DuckDB over the lake
	$(DC) run --rm app python -m incident_lab.runtime.query /lab/queries/gold_examples.sql
