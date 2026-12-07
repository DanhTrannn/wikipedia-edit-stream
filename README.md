# Wikipedia Edit Stream

A local streaming analytics project for Vietnamese Wikipedia article edits. The current M0 smoke path sends selected event fields from Kafka through a Flink Java DataStream job into ClickHouse. It uses synthetic input; Wikimedia EventStreams, finalized minute KPIs, and Grafana are not connected yet.

## M0 Kafka → Flink → ClickHouse

Requirements: Docker Compose, Python 3.10+ (for generating the sample timestamp), and access to a Docker daemon. The commands below work from a fresh clone and do not depend on the ignored local test harness.

Build the shaded job with pinned Maven and Java versions. Maven dependencies persist in a dedicated Docker volume:

```sh
docker volume create wiki-m0-maven-cache
docker run --rm -v "$PWD:/workspace" -v wiki-m0-maven-cache:/root/.m2 \
  -w /workspace/flink-job maven:3.9.9-eclipse-temurin-17 \
  mvn -B clean package
```

Set a local writer password, start the stack, and wait for the services:

```sh
export CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
docker compose up -d --wait
```

`CLICKHOUSE_PASSWORD` must be 64 lowercase hexadecimal characters. The local acceptance harness generates it automatically; the init script rejects other values before building SQL.

Create a unique topic and send one valid five-field M0 event. The timestamp and expected epoch milliseconds are generated without floating-point conversion:

```sh
export TOPIC="m0-smoke-$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
export EVENT_ID="m0-$(python3 -c 'import secrets; print(secrets.token_hex(12))')"
read -r EVENT_TIME EVENT_MS <<EOF
$(python3 -c 'from datetime import datetime, timezone; n=datetime.now(timezone.utc); n=n.replace(microsecond=n.microsecond//1000*1000); d=n-datetime(1970,1,1,tzinfo=timezone.utc); print(n.isoformat(timespec="milliseconds").replace("+00:00", "Z"), (d.days*86400+d.seconds)*1000+n.microsecond//1000)')
EOF
export EVENT_TIME EVENT_MS

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists \
  --topic "$TOPIC" --partitions 1 --replication-factor 1

docker cp flink-job/target/wikipedia-edit-stream-flink.jar \
  "$(docker compose ps -q jobmanager):/tmp/m0-job.jar"
docker compose exec -T jobmanager flink run -d /tmp/m0-job.jar "$TOPIC"
```

Wait until the named job reports `RUNNING` in the Flink UI at <http://localhost:8081>. Then send the same event twice:

```sh
EVENT=$(python3 -c 'import json, os; print(json.dumps({"event_id":os.environ["EVENT_ID"],"event_time":os.environ["EVENT_TIME"],"wiki":"viwiki","namespace":0,"type":"edit"}, separators=(",", ":")))')
printf '%s\n' "$EVENT" | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC"
printf '%s\n' "$EVENT" | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC"
```

Read through the separate `smoke_admin` account, which is available only to local CLI connections inside the ClickHouse container:

```sh
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT event_id, toUnixTimestamp64Milli(event_time) AS event_ms FROM smoke.flink_events WHERE event_id = '$EVENT_ID' ORDER BY event_ms FORMAT Pretty"
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  "SELECT count() FROM smoke.flink_events FINAL WHERE event_id = '$EVENT_ID'"
```

The repeated Kafka input may produce repeated physical rows. Compare with `$EVENT_MS`; the `FINAL` query should return one logical row for this event ID. ClickHouse bootstraps with its built-in `default` account, which is local-only when no `CLICKHOUSE_USER` is configured. The init script creates `smoke_admin HOST LOCAL` and a SQL-managed `flink_writer`; the writer receives only `INSERT` on `smoke.flink_events`. It hashes the hex-only `CLICKHOUSE_PASSWORD` with SHA-256 and supplies the resulting hash using `sha256_hash`, so the password is never interpolated into SQL. Read assertions use `smoke_admin`. ClickHouse publishes no host port.

ClickHouse init scripts run only when the data directory is empty. The default account's loopback-only access config is applied on each server start, but that does not prime an existing database: if a pre-existing `clickhouse-data` volume skips initialization, the new table/users/grants will not be added automatically. Retain the volume and apply the needed SQL through an authorized local administrative session rather than deleting it.

The sink has no checkpoint configured. This path does not verify at-least-once delivery, checkpoint recovery, or end-to-end exactly-once behavior.

## M1 finalized minute path

M1 uses the same pinned Flink job artifact and Compose services. Its separate entrypoint validates the exact five-field event, filters to `wiki='viwiki'`, `namespace=0`, and `type='edit'` before deduplicating `event_id` and assigning watermarks, writes unique in-scope records to `smoke.wiki_events`, and writes only closed UTC minute counts to `smoke.wiki_metrics_1m`. A 30-second bounded-out-of-order watermark and zero allowed lateness close windows. A valid event arriving afterward remains in detail and increments `late_events`, without changing the finalized count. No checkpoint is configured.

The local M1 acceptance fixture uses synthetic events dated `2020-01-02`; it does not contact Wikimedia. Build dependencies use the retained `wiki-m0-maven-cache` volume. The first KPI appears only after event-time progress advances the watermark past the window end; waiting for wall-clock time alone does not close it. To run the fixture with its M1 init SQL, use a fresh random Compose project and its new ClickHouse volume.

To run the fixture manually from tracked files, create a random local password, port, project and topic, then build and start Compose:

```sh
export CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export FLINK_UI_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
PROJECT="wiki-m1-$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
TOPIC="m1-smoke-$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
docker run --rm -v "$PWD:/workspace" -v wiki-m0-maven-cache:/root/.m2 \
  -w /workspace/flink-job maven:3.9.9-eclipse-temurin-17 mvn -B clean package
docker compose --project-name "$PROJECT" up -d --wait
docker compose --project-name "$PROJECT" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --topic "$TOPIC" --partitions 1 --replication-factor 1
docker cp flink-job/target/wikipedia-edit-stream-flink.jar \
  "$(docker compose --project-name "$PROJECT" ps -q jobmanager):/tmp/m1-job.jar"
docker compose --project-name "$PROJECT" exec -T jobmanager flink run -d -c \
  org.wikipedia.stream.WikipediaEditM1Job /tmp/m1-job.jar "$TOPIC"
```

After the M1 job is `RUNNING`, publish A and an out-of-scope event using B's ID and a far-future event time. Wait until REST reports `filtered_events=1`; discover `currentInputWatermark` through the finalized-minute KPI vertex's subtask 0 metrics and confirm it is finite, no earlier than `2020-01-02T10:00:00Z` minus 30 seconds, and before the target window ends. Confirm the KPI query returns no row. This verifies scope filtering occurs before deduplication and watermark assignment. Then publish the in-scope B followed by C, duplicate A, one malformed JSON line, and W:

```sh
python3 - <<'PY' | docker compose --project-name "$PROJECT" exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC"
import json
events = [
    {"event_id":"B","event_time":"2020-01-02T10:00:20Z","wiki":"viwiki","namespace":0,"type":"edit"},
    {"event_id":"C","event_time":"2020-01-02T10:00:10Z","wiki":"viwiki","namespace":0,"type":"edit"},
    {"event_id":"A","event_time":"2020-01-02T10:00:05Z","wiki":"viwiki","namespace":0,"type":"edit"},
]
for event in events:
    print(json.dumps(event, separators=(",", ":")))
print("{malformed-json")
print(json.dumps({"event_id":"W","event_time":"2020-01-02T10:01:40Z","wiki":"viwiki","namespace":0,"type":"edit"}, separators=(",", ":")))
PY
```

Then query Flink REST at `http://127.0.0.1:$FLINK_UI_PORT/jobs/overview`. Match the exact job name `wikipedia-edit-stream-m1-$TOPIC`; job entries identify the job with `jid`, while vertex entries use `id`. `GET /jobs/<jid>` returns job details including `vertices`. Discover counter metric IDs and `currentInputWatermark` with `GET /jobs/<jid>/vertices/<vertexid>/subtasks/0/metrics`, locating the `finalized-minute-kpi` vertex; read the discovered full metric IDs using that endpoint's `get` query parameter. Before publishing D, confirm the watermark is later than `2020-01-02T10:01:00Z`, counters are invalid=1, filtered=1, duplicate=1, late=0, and the KPI SQL below returns 3.

Fixture event fields are exactly `event_id,event_time,wiki,namespace,type`: A=`2020-01-02T10:00:05Z`, B=`10:00:20Z`, C=`10:00:10Z`, duplicate A exactly, W=`10:01:40Z`; the first batch's out-of-scope event uses ID B, timestamp `10:05:00Z`, `enwiki`, namespace 0, edit. Send the literal malformed JSON `{malformed-json` as one Kafka line. After confirming closure and KPI 3, send D=`2020-01-02T10:00:50Z`, viwiki, namespace 0, edit. Use these read queries through `smoke_admin` inside the ClickHouse container:

```sql
SELECT event_id FROM smoke.wiki_events FINAL
WHERE event_time >= '2020-01-02 10:00:00' AND event_time < '2020-01-02 10:01:00'
ORDER BY event_id;
SELECT wiki, window_start, edit_count FROM smoke.wiki_metrics_1m FINAL
WHERE wiki='viwiki' AND window_start='2020-01-02 10:00:00';
```

Run those reads with `docker compose --project-name "$PROJECT" exec -T clickhouse clickhouse-client --user smoke_admin --query '<SQL>'`. The first query must return A, B, C and the metric query must return exactly `viwiki`, `2020-01-02 10:00:00.000`, `3` before D is sent.

Expected detail IDs are A, B, C, D; the finalized table has exactly one row with count 3. W must be present in the 10:01 detail minute. The event-time cutoff is intentionally verified before D is sent, so D cannot revise the closed KPI.

Only after confirming closure and count 3, publish D and query both SQL statements above:

```sh
printf '%s\n' '{"event_id":"D","event_time":"2020-01-02T10:00:50Z","wiki":"viwiki","namespace":0,"type":"edit"}' |
  docker compose --project-name "$PROJECT" exec -T kafka \
    /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC"
```

After recording the result, stop only this isolated project with `docker compose --project-name "$PROJECT" down` (do not add `-v`).
