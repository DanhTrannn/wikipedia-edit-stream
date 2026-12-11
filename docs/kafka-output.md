# Kafka output experiment

This optional path sends edit details and finalized minute counts from Flink to two Kafka topics. ClickHouse reads them through Kafka Engine tables and materialized views into the separate `wiki_kafka` database. The regular submission writes via HTTP to `smoke`.

```mermaid
flowchart LR
    I["Kafka input"] --> F["PyFlink"]
    F --> E["wiki-output-events"]
    F --> M["wiki-output-minutes"]
    E --> EC["Kafka Engine and materialized view"]
    M --> MC["Kafka Engine and materialized view"]
    EC --> D["wiki_kafka.wiki_events"]
    MC --> W["wiki_kafka.wiki_metrics_1m"]
```

## Run in a separate Compose project

Use a dedicated project and an unused Flink UI port. The main Compose configuration mounts the Kafka consumer configuration and SQL. If you previously exported `COMPOSE_FILE` for this experiment, unset it before starting. Run one experimental job per project because the output topics and consumer groups are shared within it.

```sh
export COMPOSE_PROJECT_NAME=wiki-kafka-lab
export COMPOSE_DISABLE_ENV_FILE=1
export FLINK_UI_PORT=18081
export CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
make up
./scripts/submit.sh --topic wiki-kafka-lab --kafka-output
docker compose exec -T jobmanager flink list
```

The script creates the output topics and prepares the ClickHouse tables before launching Flink. Use a separate Kafka input topic and keep checkpoints enabled. When restoring a savepoint, use the same input topic and output mode.

Inspect the persisted tables and the two consumer groups.

```sh
docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  'SELECT event_id, event_time FROM wiki_kafka.wiki_events FINAL ORDER BY event_time'

docker compose exec -T clickhouse clickhouse-client --user smoke_admin --query \
  'SELECT window_start, edit_count FROM wiki_kafka.wiki_metrics_1m FINAL ORDER BY window_start'

docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group wiki-clickhouse-events

docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group wiki-clickhouse-minutes
```

The output path uses checkpointed Kafka transactions. ClickHouse reads committed output and batches rows before writing through the materialized views. Kafka Engine offsets and ClickHouse writes have a separate commit boundary, so a retry can create physical duplicates. Use `FINAL` and compare the KPI value as well as the number of logical rows. [Flink Kafka sink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/) · [ClickHouse Kafka Engine](https://clickhouse.com/docs/reference/engines/table-engines/integrations/kafka)

## Recovery check

On the isolated stack, ClickHouse received A, then stopped while Flink restarted the TaskManager and restored a checkpoint. With ClickHouse still offline, a Kafka consumer in `read_committed` mode read A/B/C/W and a finalized KPI of 3. When ClickHouse returned, both output tables caught up in 2.83 seconds. Late D appeared in the detail table and the finalized KPI stayed at 3. The run finished with five physical detail rows and one physical KPI row for the minute.

The verification used a single broker and local checkpoints. Grafana queries the regular HTTP path's KPI table. Use the SQL above to inspect the experimental result.

## Local comparison

Two runs per path used the same machine, one input partition, Flink parallelism 1, and five-second checkpoints. Each run sent 1,200 synthetic edits at 400 edits per second and produced the same 1,200 IDs and KPI of 1,200.

| Output path | Rows visible in SQL/s | Send-to-SQL p95 (s) |
| --- | ---: | ---: |
| HTTP | 127.3–132.8 | 6.076–6.467 |
| Kafka and ClickHouse Kafka Engine | 127.9–153.2 | 5.745–7.593 |

The ranges overlap. The run with ClickHouse offline demonstrates that Kafka can retain Flink output until ClickHouse recovers. SQL visibility in this mode includes waiting for a completed Flink checkpoint and the ClickHouse consumer's batch flush.
