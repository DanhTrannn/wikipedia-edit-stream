#!/bin/sh

# The ClickHouse entrypoint can source non-executable init scripts.
(
    set -eu
    password=${GRAFANA_CLICKHOUSE_PASSWORD:-}
    if [ -z "$password" ]; then
        exit 0
    fi

    case "$password" in
        *[!0-9a-f]*) echo 'GRAFANA_CLICKHOUSE_PASSWORD must be 64 lowercase hex characters' >&2; exit 2 ;;
    esac
    if [ "${#password}" -ne 64 ]; then
        echo 'GRAFANA_CLICKHOUSE_PASSWORD must be 64 lowercase hex characters' >&2
        exit 2
    fi

    if ! printf '%s\n' \
        "CREATE USER IF NOT EXISTS grafana_reader IDENTIFIED WITH sha256_password BY '$password' SETTINGS readonly = 1;" \
        'ALTER USER grafana_reader SETTINGS readonly = 1, max_execution_time CHANGEABLE_IN_READONLY;' \
        'GRANT SELECT ON smoke.wiki_metrics_1m TO grafana_reader;' |
        clickhouse-client --host 127.0.0.1 --user default --multiquery >/dev/null 2>&1; then
        echo 'Could not provision the Grafana reader through the ClickHouse localhost admin' >&2
        exit 1
    fi
    if ! CLICKHOUSE_PASSWORD="$password" clickhouse-client --host 127.0.0.1 --user grafana_reader \
        --query 'SELECT edit_count FROM smoke.wiki_metrics_1m FINAL LIMIT 0' >/dev/null 2>&1; then
        echo 'Grafana reader login failed. Reuse the saved password for this volume or rotate it explicitly in ClickHouse before retrying.' >&2
        exit 1
    fi
)
