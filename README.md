# Wikipedia Edit Stream

Count Vietnamese Wikipedia article edits per finalized UTC minute. Flink uses the edit timestamp, deduplicates by event ID, and stores finalized counts separately from event details.

```text
Wikimedia SSE → Python producer ─┐
Synthetic demo ──────────────────┴→ Kafka → PyFlink ┬→ ClickHouse event details
                                                   └→ ClickHouse minute KPIs → Grafana
```

## Run the synthetic demo

From a fresh checkout with Docker Compose, GNU Make, and Python 3:

```sh
make demo
```

The demo works with no `.env`. It creates an isolated Compose project, assigns local ports, and generates credentials in a private local file. It prints the Grafana URL, the credential file path, and the command to stop that project. The URL selects the fixture's UTC range.

The chart and SQL show **3 edits at 10:00 UTC**. The dashboard also shows a total of 3, the peak minute, and the latest finalized minute in the selected range. When late event D appears in ClickHouse alongside A, B, and C, all four panels keep the same result. An empty finalized range shows no data.

To repeat the scenario with a TaskManager restart while the minute is open:

```sh
make demo-recovery
```

The output shows the TaskManager start times, the restored checkpoint ID, and the change in source attempt. Both demos leave their own stack running for inspection.

## Development and live input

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
| `compose.yaml`, `Makefile` | Services, startup commands, job submission, and demos |
| `scripts/` | Synthetic demo and Flink REST status command |
| `producer/`, `pyflink-job/` | Wikimedia ingestion and the streaming job |
| `clickhouse/`, `grafana/` | Storage, replay publication, and dashboard provisioning |

- [Setup and troubleshooting](docs/setup.md) covers reused volumes, passwords, and operation.
- [Architecture](docs/architecture.md) explains watermark, retries, and the Flink REST observations.
- [Data contract and fixture](docs/data.md) explains the records that contribute to the count.
- [Recovery and replay](docs/recovery.md) covers checkpoint limits, savepoints, and KPI publication.
