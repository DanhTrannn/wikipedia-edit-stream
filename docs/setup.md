# Local setup

Run all commands from the repository root. See the architecture for each service's role and the operations guide for health checks. [Architecture](architecture.md) · [Operations](operations.md)

<a id="cau-hinh"></a>

## 1. Prerequisites

Install Docker Engine with Docker Compose, GNU Make, and Python 3. On the first run, Docker pulls the images and installs PyFlink and the Grafana ClickHouse plugin. The Flink image includes Java.

```sh
export COMPOSE_PROJECT_NAME=wiki-local
export KAFKA_TOPIC=wiki-live
```

| Variable | Default or required value | Purpose |
| --- | --- | --- |
| `COMPOSE_PROJECT_NAME` | Repository directory name if unset | Groups containers, networks, and volumes. Use separate projects for live ingestion and synthetic tests. |
| `CLICKHOUSE_PASSWORD` | 64 lowercase hexadecimal characters | Password for `flink_writer`. `make up` generates it in `.env` when both the variable and the file are absent. |
| `FLINK_UI_PORT` | `8081` | Loopback port for the Flink UI and REST API. |
| `GRAFANA_UI_PORT` | `3000` | Loopback port for Grafana. |
| `GRAFANA_CLICKHOUSE_PASSWORD` | 64 lowercase hexadecimal characters | Password for the `grafana_reader` data source account. |
| `GRAFANA_ADMIN_PASSWORD` | Set when initializing Grafana | Password for the Grafana `admin` account. |
| `KAFKA_TOPIC` | `wiki-events` in the producer | The producer's destination topic. Pass the same value to `make submit TOPIC=...`. |
| `FUTURE_EVENT_SKEW_SECONDS` | `15`, integer from `0` to `30` | How many seconds the event time can lead the Kafka record timestamp. Set it before `make up` and submit the job again to apply a change. |
| `WIKIMEDIA_CONTACT` | An email address or URL you manage | Contact information for the Wikimedia producer's User-Agent. |

When reusing volumes, keep the original Compose project name and passwords. Keep `.env` and secrets on the host.

If you change `FUTURE_EVENT_SKEW_SECONDS` while a job is running, create a savepoint before updating the JobManager environment. Use the same threshold for replay comparisons. [Stop and resume with a savepoint](recovery.md#3-stop-and-resume-with-a-savepoint)

## 2. Start Kafka, Flink, and ClickHouse

```sh
make up
make ps
```

`make up` builds the Flink image shared by the JobManager and TaskManager. ClickHouse becomes healthy after the readiness probe can read both destination tables and authenticate two empty inserts as the writer. Open <http://127.0.0.1:8081> or the configured `FLINK_UI_PORT` and check that a TaskManager is registered with a free slot.

New ClickHouse volumes initialize two tables in the `smoke` database, `wiki_events` and `wiki_metrics_1m`. Reusing a volume preserves any existing `smoke.events` and `smoke.flink_events` tables.

```sh
make submit TOPIC="$KAFKA_TOPIC"
make jobs
```

Wait for the `wikipedia-edit-stream-m1-<topic>` job to show `RUNNING`. For a test job with checkpointing disabled, pass `CHECKPOINT=0` at submission.

<a id="3-mo-grafana"></a>

## 3. Open Grafana

Generate these passwords once when setting up a new project. Save them for use with the same project later.

```sh
export GRAFANA_CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export GRAFANA_ADMIN_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
make grafana-up
```

Open <http://127.0.0.1:3000> or the configured `GRAFANA_UI_PORT`. Sign in as `admin` and open **Vietnamese Wikipedia article edits**. Select a UTC range with finalized KPI rows. The screenshot uses `2020-01-02 09:59–10:02 UTC`. [Dashboard](../README.md#dashboard)

With an existing ClickHouse volume, `make grafana-up` verifies the supplied password by running a read query as `grafana_reader`. To rotate it, update the ClickHouse account in a local administrator session, then run `make grafana-up` with the new password. Change the Grafana admin password through Grafana's administration interface.

## 4. Ingest Wikimedia events

Set a contact you manage after submitting a job for `KAFKA_TOPIC`.

```sh
export WIKIMEDIA_CONTACT='operations@example.org'
make live-smoke
```

The smoke run lasts up to 120 seconds, plus any socket read or acknowledgment wait already in progress. A `Kafka ACK` log entry confirms that Kafka received a record. If the run ends without an acknowledgment, check the connection logs and whether Wikimedia emitted any eligible edits during the run. [Verify results in ClickHouse](operations.md#3-verify-results-in-clickhouse)

For continuous ingestion, enable the producer service profile in the same project and use the same topic.

```sh
docker compose --profile producer-service up -d --build producer-service
```

The service saves its SSE cursor in the `producer-cursor` volume. Docker attempts up to five restarts if the producer exits with an error. If the error recurs, check the logs and container status. Reuse the volume with the topic and stream associated with the saved cursor. [Troubleshooting](operations.md#4-troubleshooting)
