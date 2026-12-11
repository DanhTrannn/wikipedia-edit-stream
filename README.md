<div align="center">
  <h1>Wikipedia Edit Stream</h1>
  <p>Track the number of observed Vietnamese Wikipedia article edits per finalized UTC minute.</p>
  <p>
    <a href="#getting-started">Getting Started</a> ·
    <a href="#dashboard">Dashboard</a> ·
    <a href="#documentation">Documentation</a>
  </p>
</div>

Wikimedia's live feed can deliver edits out of order. Reconnects and replays can repeat them, which makes minute-by-minute counts harder to get right.

- **Late events and deduplication.** Flink deduplicates event IDs for 24 hours. Edits that arrive after a minute closes remain queryable in ClickHouse and leave the finalized count intact.
- **Recovery.** Flink restores Kafka offsets, open windows, and deduplication state from a checkpoint or savepoint.
- **Replay.** Recompute retained Kafka data in an isolated database, compare counts by wiki and minute, and publish a selected range explicitly.

<details>
<summary>Table of contents</summary>

- [About the Project](#about-the-project)
- [Built With](#built-with)
- [Getting Started](#getting-started)
- [Usage](#usage)
- [Project Structure](#project-structure)
- [Development checks](#development-checks)
- [Documentation](#documentation)

</details>

## About the Project

Wikipedia Edit Stream is a local pipeline that counts observed Vietnamese Wikipedia article edits per UTC minute. It counts records with `wiki = 'viwiki'`, `namespace = 0`, and `type = 'edit'`. Flink uses the source timestamp to assign edits to a minute and a watermark to decide when to finalize the count.

![Animated pipeline from Wikimedia EventStreams through the Python producer, Kafka, and PyFlink to the ClickHouse tables and Grafana](docs/images/pipeline-architecture.gif)

| Component | Role |
| --- | --- |
| Python producer | Filters Wikimedia's SSE feed and publishes the five-field event contract to Kafka. The continuous service saves an SSE cursor across restarts. |
| Kafka | Keeps input records by topic and offset so Flink can recover or replay retained records. |
| PyFlink | Validates, filters, deduplicates by event ID, and counts in one-minute event-time windows. |
| ClickHouse | Keeps event details and finalized counts in separate tables. A late edit can appear in detail after its minute's count is finalized. |
| Grafana | Reads the finalized KPI table using a dedicated reader account. |

## Built With

| Area | Technologies |
| --- | --- |
| Ingestion | Python 3.12.8, `confluent-kafka` 2.6.1, Apache Kafka 3.8.0 |
| Stream processing | Apache Flink 1.20.3, PyFlink DataStream, Java 17 |
| Storage and BI | ClickHouse 24.8.14.39, Grafana 11.6.0, ClickHouse data source plugin 4.8.0 |
| Local tooling | Docker Compose, GNU Make |

## Getting Started

Run from the repository root with Docker Engine and Compose, GNU Make, and Python 3.

If your project already has a ClickHouse volume with the former database name, follow the [upgrade guide](docs/setup.md#upgrade-an-existing-volume) first.

1. Choose a Compose project and Kafka topic. Start Kafka, Flink, and ClickHouse.

   ```sh
   export COMPOSE_PROJECT_NAME=wiki-local
   export KAFKA_TOPIC=wiki-live
   make up
   docker compose ps
   ```

2. In Flink at <http://127.0.0.1:8081>, check that a TaskManager has a free slot. Submit the job, then open **Running Jobs** to see its status and operators.

   ```sh
   ./scripts/submit.sh --topic "$KAFKA_TOPIC"
   ```

   ![Job submission in the terminal, followed by the Running Jobs table and operator graph in Flink](docs/images/flink-job-submission.gif)

3. Set the Grafana credentials and run `make grafana-up`. Sign in as `admin` at <http://127.0.0.1:3000> and open **Vietnamese Wikipedia article edits**. [First-run credentials and port settings](docs/setup.md#3-open-grafana)

## Usage

### Wikimedia ingestion

Use an operator-managed contact for Wikimedia's User-Agent. The smoke run below uses the same topic as the Flink job.

```sh
export WIKIMEDIA_CONTACT='operations@example.org'
docker compose --profile producer run --rm --build producer --duration 120 --require-ack
```

For continuous ingestion, start the separate `producer-service` profile. Kafka and the Flink job should already be running on the same Compose project and topic.

```sh
docker compose --profile producer-service up -d --build producer-service
```

### Dashboard

Set the dashboard's UTC time range to the period you want to inspect. The panels show finalized edits per minute, their total, the peak minute, and the latest finalized minute in that range.

The walkthrough uses synthetic input from January 2, 2020. Open the dashboard, inspect the finalized point, and compare it with the ClickHouse detail rows. The late edit D appears alongside A, B, and C in ClickHouse, and Grafana still shows **3 edits at 10:00 UTC**. [Event-by-event evidence](docs/data.md#4-verify-one-minute)

![Grafana shows three finalized edits at 10:00 UTC before and after late edit D appears in ClickHouse](docs/images/grafana-kpi-verification.gif)

### Monitor or recover a job

Use `scripts/flink_status.py` with the exact Job ID to inspect counters, watermark progress, and checkpoints. Add `--watch` to monitor changes and get an alert when `future_events` increases. Checkpoints run every five seconds by default. The recovery guide covers TaskManager restart evidence, savepoint restore, and KPI publication from an isolated replay. [Operations](docs/operations.md) · [Recovery and replay](docs/recovery.md)

## Project Structure

```text
.
├── producer/       # Wikimedia SSE ingestion to Kafka
├── pyflink-job/    # Validation, deduplication, windowing, and HTTP writes
├── clickhouse/     # Table initialization, readiness, and KPI replay
├── grafana/        # Data source and dashboard provisioning
├── scripts/        # PyFlink submission and REST status commands
├── docs/           # Setup, architecture, data contract, and operations
├── compose.yaml
└── Makefile
```

## Development checks

Run these commands in a Python virtual environment. The unit suite uses synthetic inputs and runs without Docker, Kafka, or Flink.

```sh
python -m pip install -r requirements-dev.txt
ruff check producer pyflink-job clickhouse scripts tests/unit
ruff format --check producer pyflink-job clickhouse scripts tests/unit
python -m pytest
```

## Documentation

| Document | Contents |
| --- | --- |
| [Architecture](docs/architecture.md) | Service boundaries, event-time processing, storage, and permissions |
| [Data and KPI](docs/data.md) | Kafka schema, acceptance rules, ClickHouse keys, and the verification fixture |
| [Local setup](docs/setup.md) | Environment variables, startup order, Grafana, and Wikimedia ingestion |
| [Operations](docs/operations.md) | Flink REST checks, SQL verification, troubleshooting, and volumes |
| [Recovery and replay](docs/recovery.md) | Checkpoints, savepoints, and controlled publication of replayed KPIs |
| [Kafka output experiment](docs/kafka-output.md) | Checkpointed Kafka output, ClickHouse catch-up, and consumer lag |
