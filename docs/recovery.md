# Optional Flink checkpoint recovery

Regular `make submit TOPIC=name` leaves checkpointing off. `CHECKPOINT=1` opts into 5-second checkpoints, Flink's `EXACTLY_ONCE` checkpoint mode, local file checkpoint storage, and three fixed-delay restart attempts. Checkpoints restore Flink operator state and Kafka offsets; ClickHouse HTTP inserts are outside a coordinated transaction, so this is not an end-to-end exactly-once guarantee or high-availability setup.

## What the restart check proves

The local integration check compares a run without a restart to a run that stops and starts only the TaskManager. Both runs finished with KPI `3` and detail IDs A/B/C/D, including late D. The harness and run evidence stay local; the manual procedure below does not need them.

| Observation | What it establishes |
| --- | --- |
| A was already in ClickHouse, its minute was still open, and a file checkpoint triggered after that observation. | The test restarts with a known checkpoint after processing A, not an arbitrary saved checkpoint. |
| TaskManager `StartedAt` changed, the job kept the same ID, and the source attempt advanced from `0` to `1`. Flink reported restoration from the observed checkpoint or a newer one. | The task restarted and restored the existing job, rather than starting a new job from the earliest offset. |
| The new source attempt reported an actual `numRecordsOut` value of `0` three times before any new Kafka input. | In this fixture, Kafka input before the checkpoint was not replayed by the restored source. A missing metric is not evidence of zero output. |
| Resending A raised `duplicate_events` to `1`; the finalized KPI and detail IDs matched the no-restart run. | The restored job remembered A's ID while still processing B and C. D was sent only after finalization, so it was stored in detail without revising the KPI. |

The test does not cover JobManager loss, a full-stack restart, or a failure in the middle of a ClickHouse HTTP insert.

## Reproduce on a fresh clone

Requirements: Docker Compose, `curl`, `jq`, GNU Make, and Python 3. Run from the repository root. Use a unique Compose project, topic, and available UI port; `make up` creates a local ClickHouse password in `.env` when needed. Keep the project's volumes for the full run.

```sh
export COMPOSE_PROJECT_NAME="wiki-m4-manual-$(date +%s)"
export TOPIC="$COMPOSE_PROJECT_NAME"
export FLINK_UI_PORT=18081
export FLINK="http://127.0.0.1:$FLINK_UI_PORT"
make up
make submit TOPIC="$TOPIC" CHECKPOINT=1
```

Find the exact job and check its checkpoint configuration:

```sh
export JOB_ID="$(curl -fsS "$FLINK/jobs/overview" | jq -r --arg name "wikipedia-edit-stream-m1-$TOPIC" '.jobs[] | select(.name == $name) | .jid')"
curl -fsS "$FLINK/jobs/$JOB_ID/checkpoints/config" | jq '{interval, mode, checkpoint_storage}'
```

In the Flink 1.20 REST response, `checkpoint_storage` is a string. The local job's checkpoint path is checked separately from completed checkpoint details below.

Publish A, then wait until its detail row exists. Confirm the source task reports the exact `numRecordsOut` metric with a value of at least `1`, and that the KPI row does not exist before the restart:

```sh
printf '%s\n' '{"event_id":"A","event_time":"2020-01-02T10:00:05Z","wiki":"viwiki","namespace":0,"type":"edit"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC"
export SOURCE_ID="$(curl -fsS "$FLINK/jobs/$JOB_ID" | jq -r '.vertices[] | select(.name | contains("kafka-events")) | .id')"
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT count() FROM smoke.wiki_events FINAL WHERE event_id = 'A'"
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT count() FROM smoke.wiki_metrics_1m FINAL WHERE wiki = 'viwiki' AND window_start = '2020-01-02 10:00:00'"
curl -fsS "$FLINK/jobs/$JOB_ID/vertices/$SOURCE_ID/subtasks/0/metrics?get=numRecordsOut" | jq -e 'any(.[]; .id == "numRecordsOut" and (.value | tonumber) >= 1)'
export A_OBSERVED_MS="$(date +%s%3N)"
```

The first SQL result should be `1`; the second should be `0`. Wait up to five minutes for a completed checkpoint triggered after A, and confirm its file exists in the TaskManager's mounted checkpoint volume:

```sh
for attempt in $(seq 1 150); do
  CHECKPOINTS="$(curl -fsS "$FLINK/jobs/$JOB_ID/checkpoints")"
  if printf '%s' "$CHECKPOINTS" | jq -e --argjson observed "$A_OBSERVED_MS" \
    '.latest.completed | select(.id != null and .trigger_timestamp >= $observed)' >/dev/null; then
    break
  fi
  sleep 2
done
printf '%s' "$CHECKPOINTS" | jq -e --argjson observed "$A_OBSERVED_MS" \
  '.latest.completed | select(.id != null and .trigger_timestamp >= $observed)'
export CHECKPOINT_ID="$(printf '%s' "$CHECKPOINTS" | jq -r '.latest.completed.id')"
export CHECKPOINT_PATH="$(printf '%s' "$CHECKPOINTS" | jq -r '.latest.completed.external_path' | sed 's#^file:##')"
docker compose exec -T taskmanager test -e "$CHECKPOINT_PATH"
```

Capture the TaskManager container's `StartedAt` and source attempt, stop and start only this project's TaskManager, then verify the container restarted and the same job restored at or beyond the observed post-A checkpoint. The restored source attempt should advance, and exact source `numRecordsOut` must be present with value `0` in three observations before any new input is published.

```sh
export OLD_ATTEMPT="$(curl -fsS "$FLINK/jobs/$JOB_ID/vertices/$SOURCE_ID/subtasks/0" | jq -r '.attempt')"
export OLD_STARTED_AT="$(docker inspect --format '{{.State.StartedAt}}' "$(docker compose ps -q taskmanager)")"
docker compose stop taskmanager
docker compose start taskmanager
export NEW_STARTED_AT="$(docker inspect --format '{{.State.StartedAt}}' "$(docker compose ps -q taskmanager)")"
test "$OLD_STARTED_AT" != "$NEW_STARTED_AT"

ZERO_OUTPUT_READS=0
for attempt in $(seq 1 150); do
  STATUS="$(curl -fsS "$FLINK/jobs/$JOB_ID/status" | jq -r '.status')"
  CHECKPOINTS="$(curl -fsS "$FLINK/jobs/$JOB_ID/checkpoints")"
  RESTORED_ID="$(printf '%s' "$CHECKPOINTS" | jq -r '.latest.restored.id // empty')"
  NEW_ATTEMPT="$(curl -fsS "$FLINK/jobs/$JOB_ID/vertices/$SOURCE_ID/subtasks/0" | jq -r '.attempt')"
  OUTPUT="$(curl -fsS "$FLINK/jobs/$JOB_ID/vertices/$SOURCE_ID/subtasks/0/metrics?get=numRecordsOut")"
  if [ "$STATUS" = RUNNING ] && [ -n "$RESTORED_ID" ] && [ "$RESTORED_ID" -ge "$CHECKPOINT_ID" ] && \
    [ "$NEW_ATTEMPT" -gt "$OLD_ATTEMPT" ] && [ "$OLD_STARTED_AT" != "$NEW_STARTED_AT" ] && \
    printf '%s' "$OUTPUT" | jq -e 'any(.[]; .id == "numRecordsOut" and (.value | tonumber) == 0)' >/dev/null; then
    ZERO_OUTPUT_READS=$((ZERO_OUTPUT_READS + 1))
    if [ "$ZERO_OUTPUT_READS" -ge 3 ]; then
      break
    fi
  else
    ZERO_OUTPUT_READS=0
  fi
  sleep 2
done
test "$STATUS" = RUNNING && test "$RESTORED_ID" -ge "$CHECKPOINT_ID" && test "$NEW_ATTEMPT" -gt "$OLD_ATTEMPT" && test "$OLD_STARTED_AT" != "$NEW_STARTED_AT" && test "$ZERO_OUTPUT_READS" -ge 3
printf '%s' "$CHECKPOINTS" | jq '{restored_id: .latest.restored.id, restored_path: .latest.restored.external_path}'
printf '%s' "$OUTPUT" | jq -e 'any(.[]; .id == "numRecordsOut" and (.value | tonumber) == 0)'
```

After the three zero-output observations, publish one batch containing B, C, duplicate A, invalid JSON, an out-of-scope event, and W to close the minute. Require the final duplicate counter to be present with value `1`, and KPI `3` before publishing late D:

```sh
printf '%s\n' \
  '{"event_id":"B","event_time":"2020-01-02T10:00:20Z","wiki":"viwiki","namespace":0,"type":"edit"}' \
  '{"event_id":"C","event_time":"2020-01-02T10:00:10Z","wiki":"viwiki","namespace":0,"type":"edit"}' \
  '{"event_id":"A","event_time":"2020-01-02T10:00:05Z","wiki":"viwiki","namespace":0,"type":"edit"}' \
  '{invalid-json' \
  '{"event_id":"OOS","event_time":"2020-01-02T10:00:30Z","wiki":"enwiki","namespace":0,"type":"edit"}' \
  '{"event_id":"W","event_time":"2020-01-02T10:01:40Z","wiki":"viwiki","namespace":0,"type":"edit"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC"
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT edit_count FROM smoke.wiki_metrics_1m FINAL WHERE wiki = 'viwiki' AND window_start = '2020-01-02 10:00:00'"
```

Before publishing D, wait until the watermark has passed the minute end and verify the finalized KPI is `3`. This confirms the window is closed; `late_events` is not required yet. Then publish D and verify the late event appears in details while the finalized KPI stays `3`:

```sh
printf '%s\n' '{"event_id":"D","event_time":"2020-01-02T10:00:50Z","wiki":"viwiki","namespace":0,"type":"edit"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC"
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT event_id FROM smoke.wiki_events FINAL WHERE event_time >= '2020-01-02 10:00:00' AND event_time < '2020-01-02 10:01:00' ORDER BY event_id"
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT window_start, edit_count FROM smoke.wiki_metrics_1m FINAL WHERE wiki = 'viwiki' AND window_start = '2020-01-02 10:00:00'"
```

After D, require detail IDs `A`, `B`, `C`, and `D` for the minute, exactly one `W` detail row, and no `OOS` detail row. Confirm the KPI remains `3`; `late_events=1`, `invalid_events=1`, `filtered_events=1`, and the Flink duplicate metric `duplicate_events=1` must all be present with value `1`.

After saving any needed local acceptance evidence, clean up only this disposable project. This preserves its named volumes; do not add `-v` or use this command for another project:

```sh
docker compose --project-name "$COMPOSE_PROJECT_NAME" down
```
