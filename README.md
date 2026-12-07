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
