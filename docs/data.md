# Data and KPI

The producer creates the Kafka payload, and the PyFlink parser validates it before the operators process it. The ClickHouse schema and Grafana queries define how the results are stored and displayed. [Producer](../producer/producer.py) · [Parser](../pyflink-job/schema.py) · [Flink operators](../pyflink-job/operators.py) · [ClickHouse schema](../clickhouse/init/003-wiki-tables.sql) · [Grafana queries](../grafana/dashboards/wiki-edits.json)

## 1. Source and Kafka contract

The producer takes `event_id` from Wikimedia's `meta.id` and converts Wikimedia's Unix timestamp in seconds to UTC. The Kafka payload contains the five fields below. The contract excludes article titles, editor identities, IP addresses, and comments.

```json
{"event_id":"A","event_time":"2020-01-02T10:00:05Z","wiki":"viwiki","namespace":0,"type":"edit"}
```

| Field | Rule |
| --- | --- |
| `event_id` | A string of 1–128 characters drawn from `A–Z`, `a–z`, `0–9`, `_`, and `-`. Records without a source ID are dropped. |
| `event_time` | An ISO 8601 timestamp with seconds and either `Z` or a `±HH:MM` offset. Flink normalizes the timestamp to UTC at millisecond precision. For example, `17:00:05.5+07:00` becomes `10:00:05.500 UTC`. |
| `wiki` | A nonempty string. The KPI uses `viwiki`. |
| `namespace` | A signed 32-bit integer. The KPI uses `0` for the article namespace. |
| `type` | A nonempty string. The KPI uses `edit`. |

Records sent directly to Kafka undergo the same checks. The parser rejects malformed JSON, duplicate keys, incorrect field types, and objects with missing or extra fields.

## 2. Which records count

| Flink counter | When it increments | Result |
| --- | --- | --- |
| `invalid_events` | Invalid JSON or fields, or a missing Kafka record timestamp | Drop during parsing. |
| `filtered_events` | A valid record outside the wiki, namespace, or edit-type scope | Drop before deduplication. |
| `future_events` | An in-scope record whose `event_time` leads the Kafka record timestamp by more than the configured threshold, which defaults to 15 seconds | Drop before deduplication and watermark assignment. |
| `duplicate_events` | An `event_id` is already in unexpired state | Drop before detail writes and KPI aggregation. |
| `late_events` | A valid, unique edit reaches the KPI branch after its window has closed | Write the detail row and keep the finalized count. |

The broker uses `LogAppendTime` for new records by default. Older records keep their stored timestamps. A topic override can use the producer's `CreateTime`. The same Kafka record and threshold yield the same timestamp-filter decision during replay. [Threshold configuration](setup.md#1-prerequisites)

## 3. ClickHouse tables and KPI

| Table | What one row represents | Sorting key |
| --- | --- | --- |
| `wiki.wiki_events` | One valid in-scope edit. The type of `event_time` is `DateTime64(3, 'UTC')`. | `(wiki, event_time, event_id)` |
| `wiki.wiki_metrics_1m` | The `edit_count` for one finalized UTC minute. `window_start` marks the start of that minute. | `(wiki, window_start)` |

The window `[10:00:00, 10:01:00)` includes edits from `10:00:00` up to, but excluding, `10:01:00`. Flink counts valid, unique edits that reach the window before it closes. Detail rows can appear while the minute is still open.

Both tables use `ReplacingMergeTree`. `FINAL` consolidates rows with the same sorting key at query time. Flink deduplicates earlier by `event_id`. When verifying a KPI, check both the count value and the number of rows returned.

For 24 hours of processing time after an ID is accepted, Flink keeps the first edit and drops later records with that ID, including records with a different timestamp. After that state expires, Flink can accept the ID again. An identical detail key still collapses under `FINAL`. A different timestamp produces a separate detail row.

Grafana reads finalized counts through `FINAL`. It calculates the total, peak minute, and latest finalized minute over the selected UTC range. If two minutes tie for peak activity, Grafana shows the more recent one. A range without finalized results appears blank.

The Kafka output experiment uses the same detail and KPI row formats in its separate `wiki_kafka` database. Its guide includes SQL queries for those tables. [Kafka output experiment](kafka-output.md)

<a id="4-doi-soat-mot-phut"></a>

## 4. Verify one minute

The walkthrough uses synthetic records from January 2, 2020. The table lists those records in arrival order.

| Record | Event time (UTC) | Result |
| --- | --- | --- |
| A, B, C | `10:00:05`, `10:00:20`, `10:00:10` | C arrives out of order while the window is still open. All three edits count. |
| A sent again | `10:00:05` | Flink drops the duplicate ID. |
| W | `10:01:40` | The watermark moves past the end of the `10:00` minute, which finalizes at `3`. W belongs to the next minute. |
| D, sent after verifying the KPI is `3` | `10:00:50` | D appears in the detail table. The KPI for `10:00` remains `3`. |

After D arrives, a detail query for the minute returns A, B, C, and D. [Grafana and SQL walkthrough](../README.md#dashboard)
