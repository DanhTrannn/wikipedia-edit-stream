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
| `KAFKA_TOPIC` | `wiki-events` in the producer | The producer's destination topic. Pass the same value to `./scripts/submit.sh --topic`. |
| `FUTURE_EVENT_SKEW_SECONDS` | `15`, integer from `0` to `30` | How many seconds the event time can lead the Kafka record timestamp. Set it before `make up` and submit the job again to apply a change. |
| `WIKIMEDIA_CONTACT` | An email address or URL you manage | Contact information for the Wikimedia producer's User-Agent. |

When reusing volumes, keep the original Compose project name and passwords. Keep `.env` and secrets on the host. The ClickHouse writer and Grafana reader passwords use the same 64-character lowercase hexadecimal validator at startup. [Password validator](../clickhouse/check-password.sh)

If you change `FUTURE_EVENT_SKEW_SECONDS` while a job is running, create a savepoint before updating the JobManager environment. Use the same threshold for replay comparisons. [Stop and resume with a savepoint](recovery.md#3-stop-and-resume-with-a-savepoint)

### Upgrade an existing volume

The ClickHouse database is now `wiki`, and Flink displays the live job as `wikipedia-edit-stream-<topic>`. Keep the original Compose project, credentials, and Kafka topic. If the old job is running, stop it with a savepoint and keep the returned path. Use the same output mode when restoring. [Stop and resume with a savepoint](recovery.md#3-stop-and-resume-with-a-savepoint)

1. Stop the TaskManager and any external writers to the old database. Start ClickHouse on its existing volume, then verify that only `smoke` exists and its engine is `Atomic`.

   ```sh
   docker compose stop taskmanager
   docker compose up -d clickhouse
   docker compose exec -T clickhouse clickhouse-client --query \
     "SELECT name, engine FROM system.databases WHERE name IN ('smoke', 'wiki')"
   ```

   If both databases exist, reconcile their contents before continuing. A fresh volume or a volume already using `wiki` can skip the rename.

2. Prepare the new grants and rename the database in place. This keeps table UUIDs and includes any legacy tables and replay backups in that database.

   ```sh
   docker compose exec -T clickhouse clickhouse-client --multiquery <<'SQL'
   CREATE USER IF NOT EXISTS wiki_admin HOST LOCAL;
   GRANT ALL ON wiki.* TO wiki_admin;
   GRANT SYSTEM MERGES ON *.* TO wiki_admin;
   GRANT INSERT ON wiki.wiki_events TO flink_writer;
   GRANT INSERT ON wiki.wiki_metrics_1m TO flink_writer;
   RENAME DATABASE smoke TO wiki;
   SQL
   ```

3. Run `make up` and resume from the savepoint with the original topic. Run `make grafana-up` with the existing Grafana credentials to apply the new reader grant and dashboard configuration. The Flink operator UIDs and Kafka consumer group IDs are preserved.

To roll back, take a new savepoint, stop the TaskManager and other writers, and run `RENAME DATABASE wiki TO smoke` through the same ClickHouse client. Start the previous revision in the same Compose project and restore that savepoint. The previous database grants are retained. [ClickHouse RENAME DATABASE](https://github.com/ClickHouse/ClickHouse/blob/v24.8.14.39-lts/docs/en/sql-reference/statements/rename.md#rename-database)

## 2. Start Kafka, Flink, and ClickHouse

```sh
make up
docker compose ps
```

`make up` builds the Flink image shared by the JobManager and TaskManager and waits for Flink REST to respond. ClickHouse becomes healthy after the readiness probe can read both destination tables and authenticate two empty inserts as the writer. Open <http://127.0.0.1:8081> or the configured `FLINK_UI_PORT` and check that a TaskManager is registered with a free slot.

New ClickHouse volumes initialize two tables in the `wiki` database, `wiki_events` and `wiki_metrics_1m`.

```sh
./scripts/submit.sh --topic "$KAFKA_TOPIC"
docker compose exec -T jobmanager flink list
```

Wait for the `wikipedia-edit-stream-<topic>` job to show `RUNNING`. The submit script sends the schema, operators, and sink modules to Flink with `-pyfs` so the TaskManager can import them. For a test with checkpointing disabled, pass `--no-checkpoint` at submission. To try Kafka output with checkpointing enabled, start a dedicated Compose project and submit with `--kafka-output`. [Kafka output setup](kafka-output.md#run-in-a-separate-compose-project)

<a id="3-mo-grafana"></a>

## 3. Open Grafana

Generate these passwords once when setting up a new project. Save them for use with the same project later.

```sh
export GRAFANA_CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export GRAFANA_ADMIN_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
make grafana-up
```

Open <http://127.0.0.1:3000> or the configured `GRAFANA_UI_PORT`. Sign in as `admin` and open **Vietnamese Wikipedia article edits**. Select a UTC range with finalized KPI rows. The walkthrough uses `2020-01-02 09:59–10:02 UTC`. [Dashboard](../README.md#dashboard)

With an existing ClickHouse volume, `make grafana-up` verifies the supplied password by running a read query as `grafana_reader`. To rotate it, update the ClickHouse account in a local administrator session, then run `make grafana-up` with the new password. Change the Grafana admin password through Grafana's administration interface.

## 4. Ingest Wikimedia events

Set a contact you manage after submitting a job for `KAFKA_TOPIC`.

```sh
export WIKIMEDIA_CONTACT='operations@example.org'
docker compose --profile producer run --rm --build producer --duration 120 --require-ack
```

The smoke run lasts up to 120 seconds, plus any socket read or acknowledgment wait already in progress. A `Kafka ACK` log entry confirms that Kafka received a record. If the run ends without an acknowledgment, check the connection logs and whether Wikimedia emitted any eligible edits during the run. [Verify results in ClickHouse](operations.md#3-verify-results-in-clickhouse)

For continuous ingestion, enable the producer service profile in the same project and use the same topic.

```sh
docker compose --profile producer-service up -d --build producer-service
```

The service groups cursor writes into five-second intervals while receiving SSE lines and flushes pending progress at orderly shutdown. It sends valid edits to Kafka even when the SSE cursor is missing or malformed and resumes from the most recent usable cursor. The `producer-cursor` volume also stores a metadata-only dead-letter file. Docker attempts up to five restarts if the producer exits with an error. Reuse the volume with the topic and stream associated with the saved cursor. [Producer logs and dead letters](operations.md#1-quick-checks) · [Troubleshooting](operations.md#4-troubleshooting)
