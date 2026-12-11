SHELL := /bin/sh
.ONESHELL:
.SHELLFLAGS := -eu -c
.DEFAULT_GOAL := help

override export TOPIC := $(value TOPIC)
override export CHECKPOINT := $(value CHECKPOINT)
override export SAVEPOINT := $(value SAVEPOINT)
override export JOB_ID := $(value JOB_ID)
override export REPLAY_DB := $(value REPLAY_DB)
override export KAFKA_OUTPUT := $(value KAFKA_OUTPUT)

ifneq ($(strip $(CLICKHOUSE_PASSWORD)),)
export CLICKHOUSE_PASSWORD
else
unexport CLICKHOUSE_PASSWORD
endif
ifneq ($(origin FLINK_UI_PORT),undefined)
export FLINK_UI_PORT
endif
ifneq ($(origin COMPOSE_PROJECT_NAME),undefined)
export COMPOSE_PROJECT_NAME
endif

PYFLINK_DIR := /opt/flink/local-job
PYFLINK_JOB := $(PYFLINK_DIR)/wiki_edits.py
PYFLINK_FILES := $(PYFLINK_DIR)/schema.py,$(PYFLINK_DIR)/operators.py,$(PYFLINK_DIR)/sink.py

override define CHECK_CLICKHOUSE_DOTENV
from pathlib import Path
import subprocess
import sys

prefix = "CLICKHOUSE_PASSWORD="
lines = Path(".env").read_text().splitlines()
password = next((line[len(prefix):].strip() for line in lines if line.startswith(prefix)), None)
if password is None:
    print("CLICKHOUSE_PASSWORD is missing from .env; set it in the environment or add it to .env", file=sys.stderr)
    sys.exit(2)
if len(password) >= 2 and password[0] == password[-1] and password[0] in ("'", '"'):
    password = password[1:-1]
if "\0" in password or subprocess.run(
    ["sh", "clickhouse/check-password.sh"], input=password + "\n", text=True
).returncode:
    print("CLICKHOUSE_PASSWORD in .env is invalid; expected 64 lowercase hex characters", file=sys.stderr)
    sys.exit(2)
endef
export CHECK_CLICKHOUSE_DOTENV

.PHONY: help up ps submit jobs grafana-up live-smoke savepoint-stop

help:
	@printf '%s\n' 'make up                 Start the local stack and wait for readiness' \
	  'make ps                 Show stack services' \
	  'make submit TOPIC=name [CHECKPOINT=0]  Submit PyFlink with checkpoints enabled by default' \
	  'make savepoint-stop JOB_ID=id  Stop the job without draining open windows' \
	  'make submit TOPIC=name SAVEPOINT=path  Restore with the original Kafka topic' \
	  'make submit TOPIC=name REPLAY_DB=replay_name  Read retained Kafka offsets into a fresh replay database' \
	  'make submit TOPIC=name KAFKA_OUTPUT=1  Use the isolated Kafka-output experiment' \
	  'python3 clickhouse/replay.py --help  Prepare, compare, and explicitly publish replayed KPIs' \
	  'make jobs               Show Flink jobs' \
	  'make grafana-up         Provision the reader and start Grafana after make up' \
	  'make live-smoke         Read Wikimedia for 120s and publish acknowledged viwiki edits'

up:
	if [ -n "$${CLICKHOUSE_PASSWORD:-}" ]; then
	  printf '%s\n' "$$CLICKHOUSE_PASSWORD" | sh clickhouse/check-password.sh || { echo 'CLICKHOUSE_PASSWORD must be 64 lowercase hex characters' >&2; exit 2; }
	elif [ ! -e .env ]; then
	  umask 077
	  password=$$(python3 -c 'import secrets; print(secrets.token_hex(32))')
	  (set -C; printf 'CLICKHOUSE_PASSWORD=%s\n' "$$password" > .env) 2>/dev/null || true
	fi
	if [ -z "$${CLICKHOUSE_PASSWORD:-}" ]; then
	  if [ ! -f .env ]; then
	    echo 'CLICKHOUSE_PASSWORD is missing: set it in the environment or provide a Compose .env file' >&2
	    exit 2
	  fi
	  python3 -c "$$CHECK_CLICKHOUSE_DOTENV"
	fi
	docker compose build jobmanager taskmanager
	docker compose up -d --wait

ps:
	docker compose ps

jobs:
	docker compose exec -T jobmanager flink list

savepoint-stop:
	case "$$JOB_ID" in
	  ''|*[!0-9a-f]*) echo 'JOB_ID must be a Flink job ID' >&2; exit 2 ;;
	esac
	[ "$${#JOB_ID}" -eq 32 ] || { echo 'JOB_ID must be a Flink job ID' >&2; exit 2; }
	docker compose exec -T jobmanager flink stop --savepointPath file:///opt/flink/checkpoints "$$JOB_ID"

grafana-up:
	@: "$${GRAFANA_CLICKHOUSE_PASSWORD:?Export GRAFANA_CLICKHOUSE_PASSWORD}"
	: "$${GRAFANA_ADMIN_PASSWORD:?Export GRAFANA_ADMIN_PASSWORD}"
	printf '%s\n' "$$GRAFANA_CLICKHOUSE_PASSWORD" | sh clickhouse/check-password.sh || { echo 'GRAFANA_CLICKHOUSE_PASSWORD must be 64 lowercase hex characters' >&2; exit 2; }
	docker compose exec -T -e GRAFANA_CLICKHOUSE_PASSWORD clickhouse sh /docker-entrypoint-initdb.d/004-grafana-reader.sh
	docker compose --profile grafana up -d --no-deps --build --wait grafana

live-smoke:
	@: "$${WIKIMEDIA_CONTACT:?Set WIKIMEDIA_CONTACT to an operator-configured contact}"
	docker compose --profile producer run --rm --build producer --duration 120 --require-ack

submit:
	case "$$TOPIC" in \
	  ''|.|..|*[!a-zA-Z0-9._-]*) echo 'TOPIC must be a valid non-empty Kafka topic ID' >&2; exit 2;; \
	esac
	[ "$${#TOPIC}" -le 249 ] || { echo 'TOPIC exceeds Kafka’s 249-character limit' >&2; exit 2; }
	case "$${CHECKPOINT:-}" in \
	  ''|1) checkpoint_arg=--checkpoint ;; \
	  0) checkpoint_arg=--no-checkpoint ;; \
	  *) echo 'CHECKPOINT must be empty, 0, or 1' >&2; exit 2 ;; \
	esac
	output_arg=
	case "$$KAFKA_OUTPUT" in \
	  '') ;; \
	  1) \
	    [ -z "$$REPLAY_DB" ] && [ "$$checkpoint_arg" = --checkpoint ] || { \
	      echo 'KAFKA_OUTPUT=1 requires a checkpointed streaming job' >&2; exit 2; }; \
	    case "$$TOPIC" in wiki-output-events|wiki-output-minutes) \
	      echo 'Use a separate input topic for KAFKA_OUTPUT=1' >&2; exit 2;; \
	    esac; \
	    output_arg=--kafka-output ;; \
	  *) echo 'KAFKA_OUTPUT must be empty or 1' >&2; exit 2 ;; \
	esac
	for service in kafka jobmanager taskmanager clickhouse; do \
	  container=$$(docker compose ps --status running -q "$$service"); \
	  [ -n "$$container" ] || { echo "Stack is not ready ($$service); run make up first" >&2; exit 2; }; \
	done
	if [ -n "$$REPLAY_DB" ]; then
	  [ -z "$$SAVEPOINT" ] || { echo 'A replay starts from Kafka offsets and cannot restore a savepoint' >&2; exit 2; }
	  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic "$$TOPIC"
	  python3 clickhouse/replay.py prepare "$$REPLAY_DB"
	  docker compose exec -T jobmanager flink run -d -py $(PYFLINK_JOB) -pyfs $(PYFLINK_FILES) --topic "$$TOPIC" --replay-database "$$REPLAY_DB"
	else
	  set --
	  if [ -n "$$SAVEPOINT" ]; then set -- -s "$$SAVEPOINT"; fi
	  if [ -n "$$output_arg" ]; then \
	    docker compose exec -T clickhouse sh -ec \
	      'test -r /opt/wiki/kafka-output.sql || { echo "Start the lab with compose.kafka-output.yaml" >&2; exit 2; }; \
	       clickhouse-client --multiquery < /opt/wiki/kafka-output.sql'; \
	    for target in wiki-output-events wiki-output-minutes; do \
	      docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic "$$target" --partitions 1 --replication-factor 1; \
	    done; \
	  fi
	  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic "$$TOPIC" --partitions 1 --replication-factor 1
	  docker compose exec -T jobmanager flink run -d "$$@" -py $(PYFLINK_JOB) -pyfs $(PYFLINK_FILES) --topic "$$TOPIC" $$checkpoint_arg $$output_arg
	fi
