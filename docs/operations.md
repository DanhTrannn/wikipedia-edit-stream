# Operations and troubleshooting

See the setup guide to start the stack. The recovery guide covers stopping with a savepoint and recalculating KPIs. [Setup](setup.md) · [Recovery](recovery.md)

## 1. Quick checks

```sh
docker compose ps
docker compose exec -T jobmanager flink list
docker compose logs --tail=80 taskmanager clickhouse
```

Check that Kafka and ClickHouse are healthy, a TaskManager is registered, and the expected Job ID is `RUNNING`. For job failures, open **Exceptions** in the Flink UI. For Wikimedia ingestion, check the output of the [Wikimedia smoke run](setup.md#4-ingest-wikimedia-events) or the continuous producer logs.

```sh
docker compose --profile producer-service logs --tail=80 producer-service
```

In continuous mode, the producer logs SSE frame issues with an error code and the process-local rejected-frame count. For an acknowledged edit with an unusable cursor, the log shows `published=True` and the previous usable cursor stays in effect until a later frame advances it. The `producer-cursor` volume contains `cursor.dead-letter.jsonl`, with the error code and observation time. A malformed JSON frame with a usable cursor can be skipped after its dead letter is written.

<a id="kiem-tra-flink"></a>

## 2. Inspect the job through Flink REST

Copy the Job ID from the Flink UI or the `flink list` output and assign it to `JOB_ID`.

```sh
python3 scripts/flink_status.py \
  --url "http://127.0.0.1:${FLINK_UI_PORT:-8081}" \
  --job-id "$JOB_ID"
```

The command takes two samples five seconds apart. It reports job state, five counters by subtask attempt, records emitted by the source, Kafka backlog when Flink exposes it, the watermark, restart count, and the latest completed and restored checkpoints. Unavailable metrics appear as `null`. If the attempt changes or a counter resets between samples, take another sample before drawing conclusions about progress.

Add `--watch` to keep sampling. The script prints `ALERT future_events` to stderr when the counter increases or when a positive value first appears between samples from the same attempt. `future_events_delta` reports the observed increase and is `null` when the samples cannot be compared. Without `--watch`, the command returns exit code `3` on an observed increase or `2` if the job has stopped. If an alert fires, check the broker clock, the source timestamps, and the topic's timestamp configuration.

| Observation | Meaning |
| --- | --- |
| `job_stopped` | The job has stopped. Check `job_state` and, for a failure, **Exceptions**. |
| `kafka_backlog_without_source_progress` | Flink reports pending Kafka records and the source output count stayed flat between samples. Check the source task and the downstream writer. |
| `waiting_for_input_no_observed_kafka_backlog` | The job is running, source output is flat, and Flink sees no pending records. The source may be quiet. |
| `no_source_progress_backlog_unknown` | Source output is flat and the backlog metric is unavailable. Check Kafka and the producer. |
| `input_advancing_without_watermark` | The source is emitting records. Check timestamps and filter counters for newer accepted events that could advance the watermark. |
| `watermark_advancing` | The watermark moved between samples. Compare it with the end of the minute you are checking. |

<a id="doi-soat-clickhouse"></a>

## 3. Verify results in ClickHouse

A `Kafka ACK` log entry confirms that Kafka received the record. Query the detail table with the logged `event_id` to check the next stage. The example uses A from the verification fixture. [Fixture](data.md#4-verify-one-minute)

```sh
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT event_id, event_time FROM smoke.wiki_events FINAL WHERE event_id = 'A'"
```

Compare Grafana and the KPI table over the same UTC range. The dashboard screenshot shows a count of `3` at `10:00 UTC` on January 2, 2020.

```sh
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT window_start, edit_count FROM smoke.wiki_metrics_1m FINAL
   WHERE wiki = 'viwiki' AND window_start = '2020-01-02 10:00:00'"
```

<a id="4-xu-ly-su-co"></a>

## 4. Troubleshooting

| Symptom | What to check |
| --- | --- |
| Kafka acknowledges an edit and its ID has yet to appear in ClickHouse | Match the producer topic to the job topic. Check the source task, Kafka backlog, and ClickHouse errors under **Exceptions**. |
| Detail rows exist and the minute has yet to appear in the KPI table | Match the event time to the UTC minute and check whether the watermark passed the end of the window. A quiet source can leave the latest minute open. |
| SQL returns a KPI row and Grafana is blank | Check the selected UTC range, the ClickHouse data source, and the `grafana_reader` account. For an existing volume, reuse the original password or follow the rotation instructions. [Grafana setup](setup.md#3-open-grafana) |
| ClickHouse is unhealthy | Check the initialization logs, both destination tables, and the `flink_writer` password. Initialization scripts run on new volumes. Use a local administrator session for schema or permission changes on an existing volume. |
| The producer reports an invalid cursor or a stream/topic mismatch | Check the `producer-cursor` volume. Use the project, stream, and topic associated with that cursor. To change topics, use a separate project with its own cursor. |
| The producer exhausted its restart attempts | Check the logs for HTTP, cursor file, or dead-letter write errors. Fix the cause and run `docker compose --profile producer-service start producer-service`. |

## 5. Stop the stack and keep its data

```sh
docker compose --project-name "${COMPOSE_PROJECT_NAME:?Set the project name}" \
  --profile grafana --profile producer-service down
```

The command stops and removes the project's containers and keeps its named volumes. If you need to resume with the same state and offsets, create a savepoint before stopping the stack. [Volumes](architecture.md#4-access-and-deployment)
