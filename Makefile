.DEFAULT_GOAL := help
SHELL := /bin/bash

VENV := .venv
PY   := $(VENV)/bin/python

.PHONY: help venv up down logs ps topics demo produce poll test lint format build clean

help:  ## Show this help
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}'

venv:  ## Create the local dev environment (for PyCharm and pytest)
	uv venv $(VENV) --python 3.10
	uv pip install --python $(PY) -e ".[dev,spark]"

deps:  ## Reinstall dependencies into the existing venv (no recreate)
	uv pip install --python $(PY) -e ".[dev,spark]"

# Named services, deliberately. A bare `docker compose up` starts all ten, and the
# Spark ones are the expensive ones to leave running: in INCIDENTS.md 1, spark-job and
# spark-serving crash-looping overnight put 159.7 GB of scratch into their container
# writable layers. Start those on purpose, not by default -- `make stream`,
# `make serving`, `make api`, `make cluster`.
up:  ## Start the core stack (kafka, kafka-ui, mongo, producer)
	docker compose up -d --build kafka kafka-init kafka-ui mongo producer
	@echo "kafka-ui: http://localhost:8080"

down:  ## Stop the stack, keeping Kafka's data volume
	docker compose down

logs:  ## Follow the producer's logs
	docker compose logs -f producer

ps:  ## Show container status
	docker compose ps

topics:  ## List topics and their configuration
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server kafka:9092 --describe

demo:  ## Produce 30s of chaotic traffic and tail the raw topic
	docker compose run --rm producer produce --rate 20 --duration 30 --chaos
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:9092 --topic weather.obs.raw \
		--from-beginning --max-messages 10 --property print.key=true

produce:  ## Produce clean traffic until you stop it
	docker compose run --rm producer produce --rate 20

poll:  ## Fetch one round of real observations from Open-Meteo
	docker compose run --rm producer poll --iterations 1

test:  ## Run the fast unit tests (no JVM, no Docker)
	$(PY) -m pytest tests/unit

test-spark:  ## Run the Spark tests (needs Java; ~20s to start a JVM)
	$(PY) -m pytest tests/spark -v

explore:  ## Interactive REPL with Spark and sample data pre-loaded (fast, no Kafka)
	$(PY) -i scripts/explore.py

peek:  ## Same REPL, but with the Kafka jars so topic() reads the real broker
	EXPLORE_KAFKA=1 $(PY) -i scripts/explore.py

test-e2e:  ## End-to-end against real Kafka + Mongo containers (~4 minutes)
	$(PY) -m pytest tests/e2e -v

test-all:  ## Everything, including the container suite
	$(PY) -m pytest tests

stream:  ## Run the bronze streaming job against the live topic
	docker compose up -d spark-job
	docker compose logs -f spark-job

bronze:  ## Show what has landed in the bronze table
	@docker compose build spark-job >/dev/null
	docker compose run --rm --entrypoint python spark-job -c "\
	from skylake.common.spark import build_session, bronze_path; \
	s = build_session('inspect-bronze'); \
	df = s.read.format('delta').load(bronze_path()); \
	print('rows:', df.count()); \
	df.orderBy('kafka_offset', ascending=False).show(10, truncate=60); \
	df.groupBy('parse_ok').count().show()"

verify-restart:  ## Kill the streaming job mid-batch, restart it, prove nothing was lost
	bash scripts/verify_restart.sh

invariant:  ## Clean run, then prove count(raw) == count(bronze) + count(dlq)
	bash scripts/verify_invariant.sh

serving:  ## Run the Kafka -> MongoDB serving job
	docker compose up -d spark-serving
	docker compose logs -f spark-serving

mongo:  ## Open a mongosh shell on the skylake database
	docker compose exec mongo mongosh skylake

latest:  ## Show the current reading for every station
	docker compose exec -T mongo mongosh skylake --quiet --eval \
		'db.obs_latest.find().sort({_id:1}).forEach(d => print(d._id, d.observed_at.toISOString(), d.temp_c + " C"))'

metrics:  ## Show the most recent 5-minute windows
	docker compose exec -T mongo mongosh skylake --quiet --eval \
		'db.metrics_5min.find().sort({window_start:-1}).limit(10).forEach(d => print(d.station_id, d.window_start.toISOString(), "avg", d.avg_temp_c.toFixed(1), "n=" + d.reading_count))'

# Rebuilds the image first, every time. `docker compose run` otherwise reuses whatever
# was last built, and the container silently executes old code -- which has now misled
# us twice: INCIDENTS 4 (a confident FAIL from the pre-DLQ build) and again when the
# quality gate printed nothing because the image predated the quality package. Thirty
# seconds of rebuild is the price of the output describing the code on disk.
cluster:  ## Start a real Spark cluster (master + worker)
	docker compose up -d --build spark-master spark-worker
	@echo "spark master ui: http://localhost:8090"
	@echo "spark worker ui: http://localhost:8091"

cluster-batch:  ## Run the batch job ON the cluster: make cluster-batch DATE=2026-12-19
	@test -n "$(DATE)" || (echo 'usage: make cluster-batch DATE=YYYY-MM-DD' && exit 1)
	docker compose build spark-job
	docker compose run --rm -e SPARK_MASTER=spark://spark-master:7077 \
		spark-job batch --date $(DATE)

batch:  ## Rebuild one day end to end: make batch DATE=2026-12-19
	@test -n "$(DATE)" || (echo 'usage: make batch DATE=YYYY-MM-DD' && exit 1)
	docker compose build spark-job
	docker compose run --rm spark-job batch --date $(DATE)

gold:  ## Show the gold daily metrics
	@docker compose build spark-job >/dev/null
	docker compose run --rm --entrypoint python spark-job -c "\
	from skylake.common.spark import build_session, gold_path; \
	s = build_session('inspect-gold'); \
	s.read.format('delta').load(gold_path()).orderBy('dt','station_id').show(20, truncate=False)"

query:  ## Ask the lakehouse a question with DuckDB: make query [SQL="select ..."]
	@SKYLAKE_SQL="$(SQL)" $(PY) -m skylake.query.duck

api:  ## Run the read API on http://localhost:8000 (docs at /docs)
	docker compose up -d --build api
	@echo "api:  http://localhost:8000/docs"
	docker compose logs -f api

# Streamlit and pandas live in their own extra rather than the default install: they
# pull a large dependency tree that only the dashboard needs. Installed with `uv pip`,
# not `python -m pip` -- a uv-created venv has no pip in it, by design.
dashboard:  ## Run the Streamlit dashboard on http://localhost:8501
	uv pip install --python $(PY) -q -e ".[dashboard]"
	$(PY) -m streamlit run src/skylake/serving/dashboard.py

benchmark:  ## The same question through DuckDB and Spark, timed
	@$(PY) scripts/benchmark.py

reconcile:  ## Speed vs batch layer. Defaults to the newest day: make reconcile [DATE=...]
	docker compose build spark-job
	docker compose run --rm spark-job reconcile $(if $(DATE),--date $(DATE))

# dbt lives in its own directory with its own profile, and reads the Delta tables Spark
# wrote through delta_scan. It writes only into dbt/target/skylake.duckdb -- the lake is
# never touched by the SQL side.
dbt-run:  ## Build the gold table a second time, in SQL
	cd dbt && ../$(PY) -m dbt.cli.main run --profiles-dir .

dbt-test:  ## Run dbt's tests, including "does this agree with Spark?"
	cd dbt && ../$(PY) -m dbt.cli.main test --profiles-dir .

dbt-docs:  ## Generate and serve the dbt lineage graph
	cd dbt && ../$(PY) -m dbt.cli.main docs generate --profiles-dir . \
		&& ../$(PY) -m dbt.cli.main docs serve --profiles-dir .

dimension:  ## Refresh the station dimension, opening new versions where it changed
	docker compose build spark-job
	docker compose run --rm spark-job dimension

maintain:  ## Compact the Delta tables, reporting files before and after
	docker compose build spark-job
	docker compose run --rm spark-job maintain

vacuum:  ## Compact AND delete superseded files past retention (irreversible)
	docker compose build spark-job
	docker compose run --rm spark-job maintain --vacuum

verify-backfill:  ## Corrupt a day, re-run the backfill, prove it heals
	bash scripts/verify_backfill.sh

dq:  ## Show the quality-gate history
	docker compose exec -T mongo mongosh skylake --quiet --eval \
		'db.dq_runs.find().sort({dt:-1}).limit(5).forEach(d => { print("=== " + d.dt + (d.published ? "  PUBLISHED" : "  BLOCKED")); d.checks.forEach(c => print("   " + (c.passed ? "pass " : c.severity.toUpperCase() + " ") + c.name + ": " + c.detail)) })'

dlq:  ## Show what is sitting in the dead-letter topic
	docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:9092 --topic weather.obs.dlq \
		--from-beginning --max-messages 5 --timeout-ms 10000 || true

lint:  ## Check formatting and lint rules
	$(VENV)/bin/ruff check src tests scripts
	$(VENV)/bin/ruff format --check src tests scripts

# Formatter first, linter second. `ruff check --fix` cannot fix line length -- only the
# formatter reflows lines -- but it exits non-zero when anything is left unfixed, which
# aborted the recipe before the formatter ever ran. Reversing the order means long lines
# get reflowed first, and whatever the linter then reports is genuinely manual.
format:  ## Apply formatting and auto-fixes
	$(VENV)/bin/ruff format src tests scripts
	$(VENV)/bin/ruff check --fix src tests scripts

build:  ## Build the application image
	docker compose build

disk:  ## What this project is costing you in disk
	@df -h / | tail -1
	@echo
	@docker ps -a --size --format 'table {{.Names}}\t{{.Size}}\t{{.Status}}'
	@echo
	@docker system df
	@echo
	@du -sh data 2>/dev/null || true

reclaim:  ## Safely reclaim disk: stopped containers + build cache
	@echo "removing stopped containers and build cache (images are kept)"
	docker container prune -f
	docker builder prune -f
	@echo
	@df -h / | tail -1

clean:  ## Stop the stack and delete Kafka's data
	docker compose down -v
	rm -rf .pytest_cache **/__pycache__
