# Flink recovery and replay

Regular `make submit TOPIC=name` enables 5-second checkpoints with Flink's `EXACTLY_ONCE` checkpoint mode, local file storage, and three fixed-delay restart attempts. Use `CHECKPOINT=0` for control runs. A checkpoint restores operator state and Kafka offsets. ClickHouse HTTP inserts run outside that transaction and retries can create physical duplicates.

## TaskManager restart evidence

The local run stopped and started only TaskManager after a checkpoint completed with event A in an open minute. The container's `StartedAt` changed, Flink restored checkpoint `2` on the same Job ID, and the source attempt advanced from `0` to `1`.

![Flink Checkpoints page reports one restore, with checkpoint ID 2 and source attempt 0 to 1 noted from REST](images/flink-restored-checkpoint.png)

Before publishing more records, the restored source reported `numRecordsOut=0` in three observations. Resending A then raised `duplicate_events` to `1`. After B, C, W, and late D, ClickHouse contained detail IDs A/B/C/D for the target minute and Grafana showed a finalized KPI of `3`.

## Stop and resume without closing an open minute

```sh
make savepoint-stop JOB_ID="$JOB_ID"
make submit TOPIC="$TOPIC" SAVEPOINT="$SAVED_PATH"
```

Use the path printed by Flink and the original Kafka topic. This procedure leaves open windows in the savepoint by omitting `--drain`. The verified procedure uses savepoints created with the current operator UIDs.

## Recompute and publish selected KPI keys

Use a fresh replay database and an existing Kafka topic. The bounded job reads the retained input through the end offsets captured at startup.

```sh
make submit TOPIC="$TOPIC" REPLAY_DB=replay_review
python3 clickhouse/replay.py compare replay_review \
  --start 2020-01-02T10:00Z --end 2020-01-02T11:00Z
```

Review the counts by wiki and minute. The comparison excludes trailing windows that only closed when the bounded job ended. To publish, keep the live job at a savepoint, stop the project's TaskManager, and pass the finished replay job ID with the reviewed interval.

```sh
python3 clickhouse/replay.py publish replay_review --job-id "$REPLAY_JOB_ID" \
  --start 2020-01-02T10:00Z --end 2020-01-02T11:00Z
```

Publication exchanges the prepared KPI table with the current table. Unselected keys stay in place, while the previous table is retained under the backup name printed by the command. Start the TaskManager and restore the live job after publication.
