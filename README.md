# Wikipedia Edit Stream

A local streaming analytics project for Vietnamese Wikipedia article edits. The current pipeline is Kafka → PyFlink → ClickHouse → Grafana. It counts edits per finalized UTC minute and has been verified with synthetic input. Ingestion from Wikimedia EventStreams is not implemented yet.

- [Local setup and dashboard](docs/setup.md)
- [Pipeline architecture](docs/architecture.md)
- [Event contract and ClickHouse tables](docs/data.md)

## Persistent Flink session

Use the Makefile workflow to build the shared Flink/PyFlink image once and keep the local stack running:

```sh
make up
make ps
make submit TOPIC=m1-session
make jobs
```

`make up` waits for Compose service readiness; it does not guarantee the Flink REST API is already responding or that a TaskManager has registered a free slot. If a Flink command runs before registration, retry after checking `make jobs` and the Flink UI at <http://localhost:8081> (or the configured `FLINK_UI_PORT`). A nonempty `CLICKHOUSE_PASSWORD` supplied in the environment is validated and passed to Compose. Otherwise, Compose reads `.env`; if that file does not exist, `make up` creates it once with a random 64-character lowercase hex password and mode `0600`. Existing `.env` files are left untouched. Keep the same value for the lifetime of the existing local ClickHouse volume; subsequent runs do not reset or rotate it. To create the file yourself without risking an overwrite, use:

```sh
(umask 077; test -e .env || (set -C; printf 'CLICKHOUSE_PASSWORD=%s\n' "$(python3 -c 'import secrets; print(secrets.token_hex(32))')" > .env))
```

An empty or unprovided environment value does not override `.env`. `FLINK_UI_PORT` and `COMPOSE_PROJECT_NAME` overrides are passed through to Compose.

`make up` builds the shared custom image from the pinned Flink 1.20.3 Java 17 image, installs `apache-flink==1.20.3`, and adds the pinned Kafka connector. `make submit TOPIC=...` validates the topic before invoking Docker, checks that all stack services are running, creates the topic if absent with one partition, and submits a detached `pyflink-job/wiki_edits.py` job. It uses the source mounted read-only in the JobManager; no build or dependency download occurs during submission. The job starts at the earliest available offset, so submitting against an existing topic can reprocess its historical events. Use a clean topic for each experiment. Cancel a running job with `docker compose exec -T jobmanager flink cancel <job-id>` before submitting a replacement. The target does not stop or reset services or volumes.

## Historical M0 Java reference

The Java M0 source and manual Maven/JAR commands below document an earlier revision. They are not the supported workflow on the current PyFlink stack. To run M0, check out the pre-PyFlink revision that contained the Java job and its matching Compose configuration; the commands below are not expected to work on the current Python stack.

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


For the PyFlink M1 job, the four counters use `StreamingRuntimeContext.get_metrics_group()`. The ClickHouse password is mounted as the Compose secret `pyflink_clickhouse_password` and read from `/run/secrets/pyflink_clickhouse_password` by TaskManager-side HTTP writes. The TaskManager does not receive the password as an environment variable, avoiding exposure when Beam serializes its environment in error logs. The JobManager also receives `CLICKHOUSE_PASSWORD` through Compose; the Python job driver does not read it.

This walkthrough sends synthetic events dated `2020-01-02`; it does not contact Wikimedia. The first KPI appears only after event-time progress advances the watermark past the window end; waiting for wall-clock time alone does not close it. Run the fixture with a fresh random Compose project and its new ClickHouse volume. The Java source is a historical reference; the current fixture uses PyFlink.

To run the fixture manually from tracked files, create a random local password, port, project and topic, then build and start Compose:

```sh
export CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export FLINK_UI_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
export COMPOSE_PROJECT_NAME="wiki-m1-$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
PROJECT="$COMPOSE_PROJECT_NAME"
export TOPIC="m1-smoke-$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
make up
make submit TOPIC="$TOPIC"
```

After the M1 job is `RUNNING`, publish A and an out-of-scope event using B's ID and a far-future event time:

```sh
printf '%s\n' \
  '{"event_id":"A","event_time":"2020-01-02T10:00:05Z","wiki":"viwiki","namespace":0,"type":"edit"}' \
  '{"event_id":"B","event_time":"2020-01-02T10:05:00Z","wiki":"enwiki","namespace":0,"type":"edit"}' | \
  docker compose --project-name "$PROJECT" exec -T kafka \
    /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC"
```

Wait until REST reports `filtered_events=1`; discover `currentInputWatermark` through the finalized-minute KPI vertex's subtask 0 metrics and confirm it is finite, no earlier than `2020-01-02T10:00:00Z` minus 30 seconds, and before the target window ends. Confirm the KPI query returns no row. This verifies scope filtering occurs before deduplication and watermark assignment. Then publish the in-scope B followed by C, duplicate A, one malformed JSON line, and W:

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
