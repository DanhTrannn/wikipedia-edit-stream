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
3. Assign event time and generate a watermark from eligible, unique events with 30 seconds of out-of-order tolerance. Within step 1, an edit more than five seconds ahead of the TaskManager clock increments `future_events` and stops before deduplication and watermark assignment. Watermark progress follows the event timestamps.
4. Split the stream. The detail branch writes valid, unique events, including late ones. The KPI branch counts in one-minute UTC windows with no revisions after finalization. A unique edit that misses its window increments `late_events` but does not change the KPI.

In the [synthetic fixture](data.md#walk-through-one-minute), W has event time `10:01:40 UTC`, which moves the watermark past the end of the `10:00` minute. D is sent only after SQL confirms that minute closed. If no later eligible events arrive, a minute may remain open even while the job is running. Grafana does not fill missing minutes with zero.

## Replay and recovery

- A new submission starts at the earliest available Kafka offset. A new topic avoids replaying the old topic, but does not clear rows in ClickHouse.
- Checkpointing runs every five seconds by default. `CHECKPOINT=0` disables it for control runs. The [TaskManager restart check](recovery.md) verifies that the same job restores state and Kafka offsets from a completed checkpoint.
- The HTTP writer retries transport failures and selected transient HTTP statuses. Each row has up to eight HTTP attempts. Permanent HTTP rejections surface the status and available ClickHouse exception code. The operator reads its write credentials when it starts.
- ClickHouse HTTP inserts are not coordinated with Flink checkpoints. A retry can write a physical duplicate; `FINAL` consolidates rows by their sorting key on read, but does not make the sink transactional or the pipeline exactly-once.
- The continuous Wikimedia service stores the SSE cursor after Kafka acknowledges a matching edit or after the service deliberately filters a frame. Restarts ask EventStreams to resume at that cursor. Coverage depends on the saved cursor and available upstream history.

## Observe a job

```sh
python3 scripts/flink_status.py --url http://127.0.0.1:8081 --job-id "$JOB_ID"
```

The command samples the Flink REST API twice. It reports the five validation and filtering counters per task attempt, source output, Kafka pending records when available, window watermark, restart count, and latest completed and restored checkpoints. Missing readings appear as `null`. A changed attempt or reset counter invalidates the comparison across those samples.

| Observation | Interpretation |
| --- | --- |
| `job_stopped` | Flink reports a terminal job state. |
| `kafka_backlog_without_source_progress` | Flink reports pending input and the observed source output has not increased. |
| `waiting_for_input_no_observed_kafka_backlog` | The source is running and Flink reports no pending Kafka input during the sample. Sparse traffic is possible. |
| `no_source_progress_backlog_unknown` | Output is stationary and the pending-record metric is missing. Check Kafka or producer activity to distinguish a quiet source from a stall. |
| `input_advancing_without_watermark` | Source records are flowing. Check validation counters and timestamps for eligible edits that could advance the watermark. |

There is no loss alert based on time since the last edit. A quiet source can leave the latest minute open. With partitioned inputs, idleness can release a watermark held back by a quiet input when another input is progressing. A wholly quiet source still has no newer event time to advance that watermark.
