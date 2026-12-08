# Pipeline architecture

```text
Synthetic JSON or Wikimedia SSE → Kafka → PyFlink
                       ├─→ ClickHouse: wiki_events
                       └─→ ClickHouse: wiki_metrics_1m → Grafana
```

Docker Compose runs Kafka, a Flink Session cluster (JobManager and TaskManager), and ClickHouse. Grafana and the bounded live producer run in optional profiles. Synthetic JSON and the live producer must use the same topic as the submitted job; `make submit TOPIC=name` creates that topic if absent and submits the mounted Python job. Use distinct Compose project names and volumes for synthetic and live runs. The live producer sends only the normalized five-field contract, waits for Kafka ACKs (`acks=all`, finite message timeout), and does not log source payloads or broker error strings. Its duration can exceed the configured limit by one bounded in-flight socket read (up to 15 seconds), plus bounded ACK wait. A zero-ACK live window is retryable and may reflect a sparse feed.

PyFlink validates the JSON before filtering for Vietnamese Wikipedia article edits. It then deduplicates by `event_id` with a 24-hour processing-time state TTL. Only eligible, unique events advance the event-time watermark, with 30 seconds of configured out-of-order tolerance. The detail branch keeps valid, unique events even when late. The KPI branch counts in one-minute UTC windows and does not revise a closed window. If input stops, the event-time watermark may not advance; an absent KPI row is not a zero. A far-future out-of-scope event cannot move the watermark because filtering happens first.

The two branches write to ClickHouse using HTTP. Grafana reads only finalized metrics through a dedicated account with `SELECT` on the KPI table. The account can accept a per-query `max_execution_time` from the plugin; it cannot insert or read event details. Kafka and ClickHouse remain on the Compose network, and the Flink and Grafana UIs bind to loopback.

This is a single-machine setup. A fresh job submission reads from the earliest available Kafka offset. Checkpointing is off by default; use `make submit TOPIC=name CHECKPOINT=1` to enable it for the [controlled TaskManager restart check](recovery.md). Flink recovers operator state and Kafka offsets in that check, but ClickHouse HTTP inserts are not coordinated with checkpoints, so this is not end-to-end exactly-once or high availability. The Wikimedia SSE producer does not guarantee resume or backfill. Sparse live activity may leave minutes without finalized rows, and the fixture is not a throughput benchmark.
