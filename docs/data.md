# Event contract and stored data

Supported sources are synthetic JSON and the bounded Wikimedia SSE producer. Both send the same target event contract to the Kafka topic consumed by the job; the live producer normalizes the source event and never forwards its raw payload. Do not send page titles, user identities, addresses, comments, or other unused fields.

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

Malformed records, valid out-of-scope records, duplicates, and late arrivals are counted separately. The late-arrival counter applies to valid, in-scope, unique events that miss their window.

| ClickHouse table | Logical row and sorting key |
| --- | --- |
| `smoke.wiki_events` | One observed qualifying edit per `(wiki, event_time, event_id)`. Stores the five normalized fields. |
| `smoke.wiki_metrics_1m` | One finalized count `edit_count` per `(wiki, window_start)`. The window start is UTC; the minute includes its start and excludes its end. |

Both tables use `ReplacingMergeTree`. Grafana queries the metric table with `FINAL`; this is a read-time consolidation by sorting key, not a delivery guarantee. Do not derive the finalized count from the detail table. In the synthetic example, a late edit can be present in detail even though it was not included in the already closed minute.

The live producer acknowledges matching records individually and exits nonzero for a `make live-smoke` run that receives no ACKed edits, with a retryable message. No edits during a bounded interval can simply mean the feed was sparse; it is not proof of an outage. A sparse interval may contain no finalized minutes. The producer does not guarantee resume or backfill after it stops or loses its connection.
