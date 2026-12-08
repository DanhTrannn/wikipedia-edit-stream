# Pipeline architecture

```text
Synthetic JSON ──────────────────┐
Wikimedia SSE → Python producer ─┴→ Kafka → PyFlink
                                             ├─→ ClickHouse: wiki_events
                                             └─→ ClickHouse: wiki_metrics_1m → Grafana
```

## Service boundaries

| Component | Responsibility | What to check |
| --- | --- | --- |
| Python producer | Filters and normalizes Wikimedia events; publishes only the [five-field contract](data.md#input-contract). | An ACK confirms receipt by Kafka, not ingestion by ClickHouse or finalization in Grafana. |
| Kafka | Buffers normalized records. Synthetic fixtures bypass the live producer and write directly to Kafka. | Producer and job use the same topic. `make submit` creates the topic if needed. |
| Flink Session cluster | JobManager coordinates the job; TaskManager runs the operators. The local configuration uses one Kafka partition per demo topic and default parallelism of one. | Check for a registered TaskManager, then check the job and its operators after submission. Editing and resubmitting the mounted Python job does not rebuild or restart the cluster. |
| ClickHouse | Stores event details and finalized minute counts in separate tables. Flink writes individual rows over HTTP. | Query the table that matches the question: accepted events or finalized counts. |
| Grafana | Plots the finalized KPI with a reader account scoped to the KPI table. | Compare the panel with SQL for the same UTC range. The reader cannot insert or read event details. |

Docker Compose starts the core services; Grafana and the live producer are optional profiles. Kafka and ClickHouse stay on the Compose network. Only the Flink and Grafana UIs publish host ports, both bound to loopback. Use separate Compose projects for synthetic and live runs so they do not share Kafka and ClickHouse data.

## How a minute closes

1. Parse the JSON and validate the contract. Keep only `viwiki` article edits (`namespace = 0`, `type = 'edit'`). Filtering before deduplication means an out-of-scope record cannot reserve the ID of an eligible edit.
2. Deduplicate by `event_id` using keyed state with a 24-hour processing-time TTL. IDs are remembered for a limited time, so arbitrary replays are not permanently deduplicated.
3. Assign event time and generate a watermark from eligible, unique events with 30 seconds of out-of-order tolerance. A future-dated record filtered out in step 1 cannot move the watermark. The 30 seconds is measured against observed event time, not a wall-clock wait after each minute.
4. Split the stream. The detail branch writes valid, unique events, including late ones. The KPI branch counts in one-minute UTC windows with no revisions after finalization. A unique edit that misses its window increments `late_events` but does not change the KPI.

In the [synthetic fixture](data.md#walk-through-one-minute), W has event time `10:01:40 UTC`, which moves the watermark past the end of the `10:00` minute. D is sent only after SQL confirms that minute closed. If no later eligible events arrive, a minute may remain open even while the job is running. Grafana does not fill missing minutes with zero.

## Replay and recovery

- A new submission starts at the earliest available Kafka offset. A new topic avoids replaying the old topic, but does not clear rows in ClickHouse.
- Checkpointing is off by default. The [TaskManager restart check](recovery.md) uses `CHECKPOINT=1` and verifies that the same job restores state and Kafka offsets from a completed checkpoint. This is a single-machine test, not a test of JobManager loss or high availability.
- ClickHouse HTTP inserts are not coordinated with Flink checkpoints. A retry can write a physical duplicate; `FINAL` consolidates rows by their sorting key on read, but does not make the sink transactional or the pipeline exactly-once.
- The bounded Wikimedia producer retries SSE connections but does not guarantee resume or backfill. A smoke run exercises the live path; it does not measure throughput or prove complete source coverage.
