<div align="center">

# Wikipedia Edit Stream

A local streaming pipeline that counts Vietnamese Wikipedia article edits per finalized UTC minute.

[Getting started](#getting-started) · [Run the demo](#usage) · [Explore the docs](#documentation)

</div>

## Table of Contents

- [About the Project](#about-the-project)
- [Getting Started](#getting-started)
- [Usage](#usage)
- [Project Structure](#project-structure)
- [Documentation](#documentation)
- [Roadmap](#roadmap)

## About the Project

The project asks one question: how many qualifying edits were observed in each minute? It uses the timestamp in each event, not the time Kafka received it. The pipeline is implemented and has been verified with synthetic events. Live ingestion from Wikimedia EventStreams is not connected yet.

```text
Synthetic JSON → Kafka → PyFlink ┬→ ClickHouse: wiki_events
                                 └→ ClickHouse: wiki_metrics_1m → Grafana
```

| Component | Role |
| --- | --- |
| Apache Kafka | Buffers the five-field JSON events in a local topic. |
| PyFlink DataStream | Validates records, keeps `viwiki` article edits (`namespace = 0`, `type = edit`), deduplicates by event ID, and counts edits in one-minute UTC windows. |
| ClickHouse | Stores event details and finalized counts in separate tables. Late events can appear in detail without changing a finalized count. |
| Grafana | Plots finalized counts using a dedicated ClickHouse account that can read the KPI table but cannot write or read event details. |

### Built With

| Area | Technology |
| --- | --- |
| Streaming | Apache Kafka, Apache Flink in Session Mode, Python (PyFlink DataStream) |
| Storage and visualization | ClickHouse, Grafana, ClickHouse datasource plugin |
| Local tooling | Docker Compose, GNU Make |

## Getting Started

Requirements: Docker Engine with Compose, GNU Make, and Python 3. Java and Maven are not required on the host for the current job.

```sh
make up
make ps
```

On a new checkout, `make up` generates a local ClickHouse password if neither an environment value nor `.env` is present. For the first Grafana start on a new local project, set the two passwords below. Save them securely and reuse them on subsequent runs; do not commit them.

```sh
export GRAFANA_CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export GRAFANA_ADMIN_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
make grafana-up
```

| Interface | Default address | What to look for |
| --- | --- | --- |
| Flink Web UI | `http://127.0.0.1:8081` | A registered TaskManager with a free slot before job submission. |
| Grafana | `http://127.0.0.1:3000` | Sign in as `admin` and open **Vietnamese Wikipedia article edits**. |

See [Local setup](docs/setup.md) for alternate ports and notes on existing volumes.

## Usage

### Run the synthetic demo

Run from the repository root, in the same shell as setup. Use a fresh Compose project and volume if repeating this demo; changing only the Kafka topic leaves existing ClickHouse rows in place.

```sh
TOPIC=wiki-demo
make submit TOPIC="$TOPIC"
make jobs
```

Once the job is `RUNNING`, publish three distinct edits, one duplicate, and an edit in the next minute to advance the watermark:

```sh
printf '%s\n' \
  '{"event_id":"A","event_time":"2020-01-02T10:00:05Z","wiki":"viwiki","namespace":0,"type":"edit"}' \
  '{"event_id":"B","event_time":"2020-01-02T10:00:20Z","wiki":"viwiki","namespace":0,"type":"edit"}' \
  '{"event_id":"C","event_time":"2020-01-02T10:00:10Z","wiki":"viwiki","namespace":0,"type":"edit"}' \
  '{"event_id":"A","event_time":"2020-01-02T10:00:05Z","wiki":"viwiki","namespace":0,"type":"edit"}' \
  '{"event_id":"W","event_time":"2020-01-02T10:01:40Z","wiki":"viwiki","namespace":0,"type":"edit"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic "$TOPIC"
```

Set Grafana's absolute time range to **2020-01-02 09:59–10:02 UTC**. Check that the point at `10:00 UTC` is `3` and compare it to ClickHouse:

```sh
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT window_start, edit_count FROM smoke.wiki_metrics_1m FINAL WHERE wiki = 'viwiki' AND window_start = '2020-01-02 10:00:00'"
```

Only after the query returns `3`, publish a late edit for that same minute:

```sh
printf '%s\n' '{"event_id":"D","event_time":"2020-01-02T10:00:50Z","wiki":"viwiki","namespace":0,"type":"edit"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic "$TOPIC"
```

The detail table now contains `A`, `B`, `C`, and `D` for that minute. Grafana and the KPI query still show `3`: D arrived after the window closed. A minute without a finalized row is not shown as zero.

### Work on the job

Keep the Flink cluster running. Edit `pyflink-job/wiki_edits.py` and submit again without rebuilding the runtime image. Cancel the previous job by its exact ID before replacing it. A fresh submission reads from the earliest available offset for its topic; checkpoint recovery is not configured.

## Project Structure

| Path | Contents |
| --- | --- |
| `compose.yaml`, `Makefile` | Local services, startup commands, and PyFlink submission. |
| `pyflink-job/` | Current Python job and Flink runtime image. |
| `clickhouse/` | Table initialization, users, and grants. |
| `grafana/` | Datasource and dashboard provisioning. |
| `docs/` | Setup, architecture, and data contract. |
| `flink-job/` | Historical Java implementation; not used by `make submit`. |

## Documentation

- [Local setup and dashboard](docs/setup.md)
- [Pipeline architecture and processing rules](docs/architecture.md)
- [Input event contract and ClickHouse tables](docs/data.md)

## Roadmap

- [x] Run the local Kafka → PyFlink → ClickHouse pipeline and verify deduplication and late arrivals with synthetic events.
- [x] Provision a Grafana dashboard and compare its finalized count with ClickHouse SQL.
- [ ] Add a producer that reads Wikimedia EventStreams and publishes only the normalized fields to Kafka.
- [ ] Optional: verify Flink checkpoint recovery in a controlled restart test.
