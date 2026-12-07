# Pipeline architecture

```text
Synthetic JSON → Kafka → PyFlink
                       ├─→ ClickHouse: wiki_events
                       └─→ ClickHouse: wiki_metrics_1m → Grafana
```

Docker Compose runs Kafka, a Flink Session cluster (JobManager and TaskManager), and ClickHouse. Grafana runs in an optional profile. `make submit` creates an input topic if it is absent and submits the mounted Python job to the running cluster. Build dependencies live in the Flink image, so submitting a change to the Python source does not rebuild the image or restart the services.

PyFlink validates the JSON before filtering for Vietnamese Wikipedia article edits. It then deduplicates by `event_id` with a 24-hour processing-time state TTL. Only eligible, unique events advance the event-time watermark, with 30 seconds of configured out-of-order tolerance. The detail branch keeps valid, unique events even when late. The KPI branch counts in one-minute UTC windows and does not revise a closed window. If input stops, the event-time watermark may not advance; an absent KPI row is not a zero. A far-future out-of-scope event cannot move the watermark because filtering happens first.

The two branches write to ClickHouse using HTTP. Grafana reads only finalized metrics through a dedicated account with `SELECT` on the KPI table. The account can accept a per-query `max_execution_time` from the plugin; it cannot insert or read event details. Kafka and ClickHouse remain on the Compose network, and the Flink and Grafana UIs bind to loopback.

This is a single-machine setup. The job starts at the earliest available Kafka offset on a new submission. There is no configured checkpoint recovery or verified delivery guarantee across restarts, and the fixture is not a throughput benchmark.