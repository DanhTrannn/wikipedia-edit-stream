# Local setup

Run commands from the repository root. You need Docker with Compose, GNU Make, and Python 3 on the host. The first build downloads the pinned images, Python dependencies, and plugins. You do not need Java or Maven on the host for the current PyFlink job.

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

Open `http://127.0.0.1:3000` (or set `GRAFANA_UI_PORT`). Sign in as `admin` with `GRAFANA_ADMIN_PASSWORD` and open **Vietnamese Wikipedia article edits**. The job submits separately and does not restart the cluster. Keep actual credentials out of Git.

Use a distinct `COMPOSE_PROJECT_NAME` for the synthetic demo and live smoke so each has separate Kafka and ClickHouse volumes. Both flows must submit Flink and produce to the same Kafka topic. For live smoke, submit with `make submit TOPIC="$KAFKA_TOPIC"`, then run `make live-smoke` with that same `KAFKA_TOPIC` and an operator-monitored `WIKIMEDIA_CONTACT` (for example, `ops@example.org` for an operations mailbox you control). The corresponding User-Agent example is `wikipedia-edit-stream/1.0 (+https://github.com/DanhTrannn/wikipedia-edit-stream; ops@example.org)`; use a contact you monitor. The live target runs for 120 seconds and returns a retryable failure if it acknowledges no matching edits. Sparse feed activity may produce no closed minutes in that interval; this is not proof of an outage. The duration may exceed 120 seconds by up to one bounded 15-second socket read, plus bounded Kafka ACK wait. There is no resume or backfill guarantee after interruption.

## See a point on the dashboard

To reproduce the sample, set a distinct `COMPOSE_PROJECT_NAME` before starting services, then follow the [synthetic demo in the README](../README.md#run-the-synthetic-demo) in that same shell. Start Grafana in that project with `make grafana-up` after setting its two passwords as above; set `GRAFANA_UI_PORT` first if the default port is busy. In Grafana, select an absolute UTC range around `2020-01-02 10:00`, such as `09:59` to `10:02`. The relative default range will not show historical sample data.

Compare the displayed point to ClickHouse:

```sql
SELECT window_start, edit_count
FROM smoke.wiki_metrics_1m FINAL
WHERE wiki = 'viwiki' AND window_start = '2020-01-02 10:00:00';
```

The sample returns one point with count `3`; publishing the late event in the fixture does not change it. For ordinary development, keep the session running and submit only the updated job. If replacing a job, cancel it by its exact job ID before submitting again. A new topic avoids Kafka replay, but does not clear ClickHouse output; use a separate Compose project for a clean repeat of the same fixture. Keep existing data volumes. If an old ClickHouse volume lacks the current schema, apply the missing DDL in an authorized local session or use a separate project; Docker init scripts are not rerun automatically on existing volumes.
