# Event contract and stored data

## Input contract

Synthetic records and the bounded Wikimedia SSE producer use the same Kafka contract. The live producer takes `event_id` from `meta.id` and converts the source `timestamp` (Unix seconds) to UTC. It drops canary events and records outside scope; it does not invent IDs or forward the raw payload. Do not send page titles, user identities, addresses, comments, or other unused fields.

```json
{"event_id":"A","event_time":"2020-01-02T10:00:05Z","wiki":"viwiki","namespace":0,"type":"edit"}
```

Each record must have exactly five fields:

| Field | Input contract |
| --- | --- |
| `event_id` | Non-empty string, 1–128 characters from `A–Z`, `a–z`, `0–9`, `_`, and `-`. |
| `event_time` | ISO 8601 timestamp with seconds and a timezone (`Z` or a numeric offset); stored in UTC at millisecond precision. |
| `wiki` | Non-blank string; only `viwiki` is in scope. |
| `namespace` | Signed 32-bit integer, not a Boolean; only `0` is in scope. |
| `type` | Non-blank string; only `edit` is in scope. |

## What Flink counts or drops

Filtering is applied again in Flink so direct Kafka inputs follow the same rules. The counters below are Flink operator metrics, not ClickHouse tables or Grafana panels.

| Flink metric | When it increases | Stored outcome |
| --- | --- | --- |
| `invalid_events` | A Kafka record fails JSON parsing or contract validation. | No detail or KPI contribution. |
| `filtered_events` | A contract-valid record is outside `viwiki` article edits. | No detail or KPI contribution. |
| `future_events` | An in-scope record is more than five seconds ahead of the TaskManager clock. | No detail, deduplication state, or watermark contribution. |
| `duplicate_events` | An eligible record repeats an `event_id` still present in deduplication state. | No new detail or KPI contribution. |
| `late_events` | An eligible, unique edit reaches the KPI branch after its event-time window closed. | Detail is written; the finalized KPI does not change. |

## ClickHouse outputs

| ClickHouse table | Logical row and sorting key |
| --- | --- |
| `smoke.wiki_events` | One observed qualifying edit per `(wiki, event_time, event_id)`. Stores the five normalized fields. |
| `smoke.wiki_metrics_1m` | One finalized count `edit_count` per `(wiki, window_start)`. The window start is UTC; the minute includes its start and excludes its end. |

Both tables use `ReplacingMergeTree`. Flink deduplicates input by `event_id`; ClickHouse `FINAL` consolidates rows on read by the table's full sorting key. These are different checks. `FINAL` is neither a global uniqueness constraint on `event_id` nor a delivery guarantee. Grafana reads `wiki_metrics_1m FINAL`, not a fresh count of `wiki_events`.

## Walk through one minute

The recorded fixture used the arrival order below. Times are UTC on January 2, 2020. The target window includes `10:00:00` and excludes `10:01:00`.

| Arrival | Event time | Why it matters |
| --- | --- | --- |
| A, B, C | `10:00:05`, `10:00:20`, `10:00:10` | C arrives after B but has an earlier timestamp. All three are distinct and count in the target minute. |
| A again | `10:00:05` | The repeated ID does not add a second detail row or increase the count. |
| W | `10:01:40` | Advances the watermark so the target minute can close. W is a valid detail event in the following minute, not part of the `10:00` count. |
| D, sent after SQL returns `3` | `10:00:50` | Valid but too late for the target KPI. It remains queryable in detail. |

Before D arrived, ClickHouse held A, B, and C and Grafana showed a finalized KPI of `3`.

![Grafana shows a finalized count of three with detail IDs A, B, and C before D arrives](images/grafana-before-late-event.png)

After D, ClickHouse returned A, B, C, and D for `10:00` while the KPI stayed at `3`. A missing KPI row means the pipeline has no finalized result for that minute. [Grafana after D arrived](../README.md#dashboard)
