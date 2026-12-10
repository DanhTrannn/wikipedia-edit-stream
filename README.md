# Wikipedia Edit Stream

Count Vietnamese Wikipedia article edits per finalized UTC minute. Flink uses the edit timestamp, deduplicates by event ID, and stores finalized counts separately from event details.

```text
Wikimedia SSE → Python producer → Kafka → PyFlink ┬→ ClickHouse event details
                                                └→ ClickHouse minute KPIs → Grafana
```

## Dashboard

The screenshot shows a run with synthetic inputs. ClickHouse returned detail IDs A, B, C, and late event D. The finalized KPI stayed at **3 edits at 10:00 UTC**, and Grafana displayed the same count.

![Grafana shows three finalized edits at 10:00 UTC after late event D appears in ClickHouse detail](docs/images/grafana-after-late-event.png)

## Development and live input

Run from the repository root with Docker Compose, GNU Make, and Python 3.

```sh
make up
make submit TOPIC=wiki-live
make jobs
```

Checkpointing defaults to five seconds. Use `make submit TOPIC=wiki-live CHECKPOINT=0` for a control run. The Flink UI defaults to loopback port 8081. For a reusable Grafana project, see the [local setup and password instructions](docs/setup.md#start-the-session-and-dashboard).

To read Wikimedia briefly, choose a contact you manage and use the same topic as the job:

```sh
export KAFKA_TOPIC=wiki-live
export WIKIMEDIA_CONTACT='operations@example.org'
make live-smoke
```

For continuous ingestion, start the `producer-service` profile in a separate live Compose project. It persists the SSE cursor in a volume. Replay coverage depends on source retention and the available cursor.

```sh
docker compose --profile producer-service up -d --build producer-service
```

## Repository guide

| Path | Contents |
| --- | --- |
| `compose.yaml`, `Makefile` | Services, startup commands, and job submission |
| `scripts/` | Flink REST status command |
| `producer/`, `pyflink-job/` | Wikimedia ingestion and the streaming job |
| `clickhouse/`, `grafana/` | Storage, replay publication, and dashboard provisioning |

- [Setup and troubleshooting](docs/setup.md) covers reused volumes, passwords, and operation.
- [Architecture](docs/architecture.md) explains watermark, retries, and the Flink REST observations.
- [Data contract and fixture](docs/data.md) explains the records that contribute to the count.
- [Recovery and replay](docs/recovery.md) covers checkpoint limits, savepoints, and KPI publication.
