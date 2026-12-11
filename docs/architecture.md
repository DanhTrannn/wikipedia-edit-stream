# System architecture

See the [data contract and KPI](data.md), [local setup](setup.md), and [operations guide](operations.md).

## 1. Scope

The pipeline counts observed Vietnamese Wikipedia article edits for each finalized UTC minute. Records qualify when `wiki = 'viwiki'`, `namespace = 0`, and `type = 'edit'`.

The stack runs locally in Docker Compose. The topic created by `scripts/submit.sh` has one partition, and the Flink job runs with parallelism 1 by default.

## 2. Components

| Component | Responsibility | Configuration or source |
| --- | --- | --- |
| Python producer | Reads Wikimedia EventStreams over SSE, filters messages, and waits for a Kafka acknowledgment on each eligible edit it publishes. Continuous ingestion persists the SSE cursor in a volume. | [Producer](../producer/producer.py) |
| Kafka | Stores records by topic and offset. A newly submitted streaming job starts at the earliest retained offset. | [Docker Compose](../compose.yaml) |
| Flink session cluster | The JobManager coordinates the job and provides the UI and REST API. The TaskManager runs the PyFlink operators. Python jobs can be submitted again on the same cluster. | [Job](../pyflink-job/wiki_edits.py) |
| ClickHouse | Receives one row per HTTP insert in the default path. The Kafka output experiment uses Kafka Engine to write batches into its own tables. Both paths store valid edit details separately from finalized minute counts. | [Schema](../clickhouse/init/003-wiki-tables.sql) · [Kafka output](kafka-output.md) |
| Grafana | Queries `wiki_metrics_1m FINAL` for per-minute counts, the total, the peak minute, and the most recently finalized minute in the selected range. | [Dashboard](../grafana/dashboards/wiki-edits.json) |

## 3. Event-time processing

```mermaid
flowchart LR
    Source["Wikimedia SSE"] --> Producer["Filter and normalize"]
    Producer --> Kafka --> Validate["Validate schema, scope, and future timestamps"]
    Validate --> Unique["Deduplicate by event_id"]
    Unique --> Time["Assign event time and watermarks"]
    Time --> Details["wiki_events"]
    Time --> Window["One-minute UTC windows"]
    Window --> KPI["wiki_metrics_1m"] --> Grafana
```

1. **Validate and filter.** PyFlink checks the Kafka payload, the edit scope, and the timestamp. When `event_time` leads the stored Kafka record timestamp by more than the configured threshold, which defaults to 15 seconds, the job increments `future_events` and drops the record before deduplication. By default, the broker assigns the record timestamp when it appends the record.
2. **Deduplicate.** State is keyed by `event_id` and has a processing-time TTL of 24 hours. Repeated IDs with unexpired state are dropped before watermark assignment.
3. **Assign event time and split the stream.** Flink uses the payload's `event_time` and sets its watermark 30 seconds behind the largest timestamp observed. A watermark subtask goes idle after one minute without records, so an active subtask can advance the window. The detail branch also writes valid late edits. The KPI branch groups edits by wiki and UTC minute.
4. **Finalize the window.** When the watermark reaches the end of a window, Flink writes its count. With `allowed_lateness=0`, later edits increment `late_events` and the finalized count stays fixed.

In the verification example, W has timestamp `10:01:40 UTC` and advances the watermark past the end of the `10:00` minute. A quiet source supplies no newer event time to advance the watermark, so its most recent window can remain open. The dashboard displays minutes with finalized KPI rows. [Verification example](data.md#4-verify-one-minute)

<a id="quyen-va-trien-khai"></a>

## 4. Access and deployment

| Account or resource | Purpose |
| --- | --- |
| `flink_writer` | The TaskManager writes to the destination tables. The writer reads its password from a Compose secret at initialization. |
| `grafana_reader` | Reads the ClickHouse KPI table. Grafana's separate admin account is used to sign in to the UI. |
| `smoke_admin` | Local ClickHouse account for SQL verification. |
| Named volumes | `kafka-data` stores topics, `clickhouse-data` stores data and accounts, `flink-checkpoints` stores state, and `producer-cursor` stores the SSE service cursor. |

Kafka and ClickHouse use the Compose network. The Flink UI and Grafana bind to the host's loopback interface. Use separate Compose projects to isolate live data from synthetic test runs. [Local setup](setup.md)

## 5. Operational limits

- **Job recovery.** Flink checkpoints state and Kafka offsets every five seconds. ClickHouse HTTP inserts take place outside the checkpoint transaction. If the server's response is lost, a retry can add another physical row for the same key. [Recovery and replay](recovery.md)
- **ClickHouse writes.** The writer makes up to eight insert attempts per row for connection errors and transient HTTP errors. Rejected writes report the HTTP status and the ClickHouse error code when available.
- **SSE reconnection.** The SSE cursor marks the source position, and `event_id` identifies an edit. The service advances its in-memory cursor after Kafka acknowledges an eligible edit or after it handles a filtered or rejected frame with a usable cursor. It coalesces disk writes for five seconds while receiving SSE lines and flushes on orderly shutdown. A crash can replay recent frames. Resuming depends on the saved cursor and the source's retained data. [Producer operations](operations.md)

## 6. Local performance measurements

Three runs per configuration used the same AMD Ryzen 7 5700U machine. Each run sent 1,200 synthetic edits at 400 edits per second. Flink used parallelism 1, five-second checkpoints, and one HTTP insert per row. All six runs returned 1,200 distinct IDs, 1,200 physical detail rows, and a finalized KPI of 1,200.

| Kafka partitions | Kafka acknowledgments/s | Rows visible in SQL/s | p50 (s) | p95 (s) | Peak backlog |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 400.1–400.2 | 109.2–136.4 | 5.14–5.38 | 5.69–7.81 | 959–1,130 |
| 3 | 399.8–400.0 | 107.5–112.4 | 5.23–6.91 | 7.40–7.87 | 1,007–1,199 |

Latency measures the time from the load generator's send call to the first SQL poll that returns the ID. Backlog counts acknowledged records that SQL has yet to return at each sample. Across the four runs with per-chain metrics, the Flink chain containing deduplication and detail writes accumulated 7.91–9.09 seconds of busy time, more than the source and KPI chains. The measurements cover the whole chain, with no separate timing for HTTP inserts. At parallelism 1, the measured write rate did not improve with three partitions.
