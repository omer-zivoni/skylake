.DEFAULT_GOAL := help
SHELL := /bin/bash

VENV := .venv
PY   := $(VENV)/bin/python

.PHONY: help venv up down logs ps topics demo produce poll test lint format build clean

help:  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}'

venv:  ## Create the local dev environment (for PyCharm and pytest)
	uv venv $(VENV) --python 3.10
	uv pip install --python $(PY) -e ".[dev]"

up:  ## Start the stack (kafka, kafka-ui, producer)
	docker compose up -d --build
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

test:  ## Run the unit tests
	$(PY) -m pytest tests/unit

lint:  ## Check formatting and lint rules
	$(VENV)/bin/ruff check src tests
	$(VENV)/bin/ruff format --check src tests

format:  ## Apply formatting and auto-fixes
	$(VENV)/bin/ruff check --fix src tests
	$(VENV)/bin/ruff format src tests

build:  ## Build the application image
	docker compose build

clean:  ## Stop the stack and delete Kafka's data
	docker compose down -v
	rm -rf .pytest_cache **/__pycache__
