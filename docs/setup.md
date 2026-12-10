# Local setup

Run commands from the repository root. You need Docker with Compose, GNU Make, and Python 3 on the host. The first build downloads the pinned images, Python dependencies, and plugins. You do not need Java or Maven on the host for the current PyFlink job.

## Choose an isolated project

Use separate Compose projects for local tests and live data. Pick unused loopback ports if another project is running. Export these variables before starting services and keep them in the same shell:

```sh
export COMPOSE_PROJECT_NAME=wiki-local
export FLINK_UI_PORT=18081
export GRAFANA_UI_PORT=13000
```

Reuse the same project name, ports, and credentials to access existing data. Pick a new project name when you want fresh volumes.

## Start the session and dashboard

```sh
make up
make ps
make jobs
```

If `CLICKHOUSE_PASSWORD` is not set and `.env` does not exist, `make up` creates a local `.env` with a generated password. Keep the password when reusing an initialized volume. Flink UI is on loopback port `8081` by default; set `FLINK_UI_PORT` if that port is in use. Wait until the UI has a registered TaskManager with a free slot before submitting a job.

For the **first** Grafana setup on a new local project, generate two passwords and run the following in the same shell. Save them securely for subsequent starts; do not generate replacements for a project that already uses them.

```sh
export GRAFANA_CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export GRAFANA_ADMIN_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
make grafana-up
```

Open `http://127.0.0.1:3000` or use the port set in `GRAFANA_UI_PORT`. Sign in as `admin` with `GRAFANA_ADMIN_PASSWORD` and open **Vietnamese Wikipedia article edits**. The job submits separately and does not restart the cluster. Keep actual credentials out of Git.

On a reused ClickHouse volume, `make grafana-up` verifies the supplied password by querying the KPI table as `grafana_reader`. If you intend to rotate this password, change the ClickHouse account explicitly from a local admin session, then run `make grafana-up` with the matching password. For an existing Grafana database, rotate the Grafana admin password in Grafana itself.

For live smoke, submit with `make submit TOPIC="$KAFKA_TOPIC"`, then run `make live-smoke` with that same `KAFKA_TOPIC` and an operator-monitored `WIKIMEDIA_CONTACT`. The live target runs for 120 seconds plus any active socket read or Kafka ACK wait. A zero-ACK run exits with a retryable failure. Sparse feed activity may leave minutes open.

## Compare Grafana with ClickHouse

Choose the same UTC minute in Grafana and ClickHouse. The [dashboard screenshot](../README.md#dashboard) uses the historical fixture at `2020-01-02 10:00 UTC`.

```sql
SELECT window_start, edit_count
FROM smoke.wiki_metrics_1m FINAL
WHERE wiki = 'viwiki' AND window_start = '2020-01-02 10:00:00';
```

Use `smoke.wiki_events FINAL` to inspect event IDs and source timestamps separately.

## Troubleshoot an empty dashboard

| What you see | What to check next |
| --- | --- |
| The job is missing or not running. | Run `make ps` and `make jobs`. In the Flink UI, check TaskManager registration, free slots, and the job's exception view. A running container does not mean the job is running. |
| The job is running, but the source output or watermark is stationary. | Run the [Flink REST status command](architecture.md#observe-a-job). Check pending Kafka records, output, watermark, and the restored attempt. An empty topic or sparse source may simply leave the current minute open. |
| The producer reports an ACK, but the detail row is absent. | Check that the job uses the producer's exact topic. Match the ACK's `event_id` in `smoke.wiki_events FINAL`; if it is still absent, inspect Flink errors and the ClickHouse writer. An ACK does not prove the sink wrote the row. |
| Event details exist, but SQL shows no finalized row. | Check the target UTC minute and whether later eligible events moved the watermark. For the synthetic `10:00` minute, W must arrive before D. A quiet source can leave a minute open. |
| SQL has a finalized row, but Grafana is blank. | Check the dashboard's absolute UTC range, then verify the provisioned ClickHouse datasource and its credentials in the same Compose project. Do not switch the dashboard to the detail table. |
| The live smoke exits with no ACKs. | Check whether it reported a connection or publish error. No matching edits in a bounded run is also possible; retry a bounded run rather than treating an empty minute as zero or proof of an outage. |

## Reuse or stop the environment

For normal development, keep the Flink Session cluster running. Use a savepoint when you intend to resume the state of the old job. Keep existing data volumes and their credentials. ClickHouse health checks verify the tables and authenticate as the writer with two empty inserts. If an old volume lacks the schema or grants, apply the missing DDL in a local admin session or start a separate project. Init scripts run on new volumes.

Stop the selected project while preserving its volumes:

```sh
docker compose --project-name "${COMPOSE_PROJECT_NAME:?Set the project name}" --profile grafana down
```

Do not add `-v` unless you intend to erase that project's data.
