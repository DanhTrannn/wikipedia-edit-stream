SHELL := /bin/sh
.ONESHELL:
.SHELLFLAGS := -eu -c
.DEFAULT_GOAL := help

ifneq ($(strip $(CLICKHOUSE_PASSWORD)),)
export CLICKHOUSE_PASSWORD
else
unexport CLICKHOUSE_PASSWORD
endif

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

.PHONY: help up grafana-up

help:
	@printf '%s\n' 'make up          Start the local stack and wait for readiness' \
	  'make grafana-up  Provision the reader and start Grafana after make up'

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
	docker compose build jobmanager
	docker compose up -d --wait

grafana-up:
	@: "$${GRAFANA_CLICKHOUSE_PASSWORD:?Export GRAFANA_CLICKHOUSE_PASSWORD}"
	: "$${GRAFANA_ADMIN_PASSWORD:?Export GRAFANA_ADMIN_PASSWORD}"
	printf '%s\n' "$$GRAFANA_CLICKHOUSE_PASSWORD" | sh clickhouse/check-password.sh || { echo 'GRAFANA_CLICKHOUSE_PASSWORD must be 64 lowercase hex characters' >&2; exit 2; }
	docker compose exec -T -e GRAFANA_CLICKHOUSE_PASSWORD clickhouse sh /docker-entrypoint-initdb.d/004-grafana-reader.sh
	docker compose --profile grafana up -d --no-deps --build --wait grafana
