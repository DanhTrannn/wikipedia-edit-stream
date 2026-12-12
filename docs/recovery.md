# Recovery and replay

Run these commands in the Compose project you selected during setup. Get the Job ID from the Flink UI or `docker compose exec -T jobmanager flink list`. [Local setup](setup.md)

## 1. Choose a recovery method

| Goal | Method |
| --- | --- |
| Resume a running job after a TaskManager failure | Let the job recover from a checkpoint. Use Flink REST to inspect the Job ID, the restored checkpoint, and the source attempt. |
| Stop deliberately and resume with the previous state and offsets | Stop the job with `flink stop` and submit it again with `--savepoint` on the same topic. |
| Recalculate KPIs from Kafka | Run the replay job in a separate database, compare results by key, and publish the approved range. |

The streaming job normally creates an `EXACTLY_ONCE` checkpoint every five seconds in the volume mounted at `/opt/flink/checkpoints`. After a failure, Flink attempts up to eight restarts. The backoff grows from five seconds to approximately one minute and resets after ten minutes of stable operation. Use `--no-checkpoint` for a control run. A checkpoint restores Flink's state and Kafka offsets. ClickHouse HTTP inserts take place outside that transaction, so a retry can add another physical row for the same key. [Flink restart configuration](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/task_failure_recovery/#exponential-delay-restart-strategy)

## 2. TaskManager restart evidence

In the local test, the TaskManager was stopped and started after Flink wrote checkpoint `3` with A in an open window. The container's `StartedAt` changed. Flink restored checkpoint `3` under the same Job ID, and the source attempt advanced from `0` to `1`.

![The Flink Checkpoints page shows the running Wikipedia edit job after it restored a checkpoint](images/flink-restored-checkpoint.png)

After restore, the source reported `numRecordsOut=0` across three samples taken before new input arrived. Resending A incremented `duplicate_events` to `1`, confirming that deduplication state was restored. After sending B, C, W, and late edit D, the detail query for the minute returned A, B, C, and D, and the finalized KPI remained `3`. [Grafana walkthrough](../README.md#dashboard)

In a separate test, ClickHouse was stopped for 214.65 seconds after the checkpoint containing A. Flink restarted four times while processing B and C. The A, B, and C rows were all visible within 2.94 seconds of starting ClickHouse. After W and D were sent, both the control and failure runs returned A, B, C, D, and W, a KPI of `3`, five physical detail rows, and one physical KPI row.

The Kafka output experiment has a separate recovery check. The TaskManager restored a checkpoint while ClickHouse was offline, and committed rows accumulated in the output topics. The ClickHouse consumer groups caught up after restart. [Kafka output recovery check](kafka-output.md#recovery-check)

## 3. Stop and resume with a savepoint

Set `JOB_ID` to the running job's ID and `TOPIC` to its input topic. Stop the job to create a savepoint.

```sh
docker compose exec -T jobmanager flink stop --savepointPath file:///opt/flink/checkpoints "$JOB_ID"
```

Set `SAVED_PATH` to the location printed by Flink, then submit the job again with its original topic.

```sh
./scripts/submit.sh --topic "$TOPIC" --savepoint "$SAVED_PATH"
docker compose exec -T jobmanager flink list
```

The stop command omits `--drain` to preserve open windows. The restore test used a savepoint created with the current operator UIDs. Check the job state and restored checkpoint through Flink REST. [Flink REST checks](operations.md#2-inspect-the-job-through-flink-rest)

For a savepoint created by the Kafka output experiment, resume in the same Compose project with its original input topic and add `--kafka-output` to the submit command. [Kafka output setup](kafka-output.md#run-in-a-separate-compose-project)

## 4. Recalculate and publish KPIs

1. **Free the slot and submit the replay job.** If the live job occupies the TaskManager slot, stop it with a savepoint and keep the TaskManager running. Use an existing Kafka topic and a new database with a `replay_` prefix. The job reads from the earliest retained offset to the end offset captured at startup.

   ```sh
   ./scripts/submit.sh --topic "$TOPIC" --replay-db replay_review
   docker compose exec -T jobmanager flink list
   ```

2. **Compare results by wiki and UTC minute.** Wait for the replay job to report `FINISHED`. Compare `main_count` and `replay_count` over the half-open range `[start, end)`. The comparison excludes trailing minutes that finalized only when the bounded source finished.

   ```sh
   python3 clickhouse/replay.py compare replay_review \
     --start 2020-01-02T10:00Z --end 2020-01-02T11:00Z
   ```

3. **Publish the approved results during a maintenance window.** This procedure is for the local HTTP pipeline. Publication rebuilds the entire KPI table, even for a one-minute correction. Check the size of the current table and retained copies against the available space. Leave room for the new copy and ongoing ClickHouse disk activity.

   ```sh
   docker compose exec -T clickhouse clickhouse-client --user default --query "
     SELECT name, total_bytes FROM system.tables
     WHERE database = 'wiki' AND startsWith(name, 'wiki_metrics_') ORDER BY name"
   docker compose exec -T clickhouse clickhouse-client --user default --query \
     'SELECT name, unreserved_space FROM system.disks'
   ```

   Stop the project's TaskManager, keep the JobManager running, and set `REPLAY_JOB_ID` to the ID of the completed replay job.

   ```sh
   docker compose stop taskmanager
   python3 clickhouse/replay.py publish replay_review --job-id "$REPLAY_JOB_ID" \
     --start 2020-01-02T10:00Z --end 2020-01-02T11:00Z
   ```

   `publish` swaps the KPI table with `EXCHANGE TABLES`. Keys outside the selected replay results retain their existing counts. The operator who publishes records the exact backup table name printed by the command and keeps that table until validation and an explicit retention decision. [ClickHouse EXCHANGE](https://clickhouse.com/docs/reference/statements/exchange)

4. **Verify or roll back before restarting the TaskManager.** Compare the published counts with the approved results and check the neighboring minutes. If verification fails, set `BACKUP_TABLE` to the exact table printed by this publication and run the rollback.

   ```sh
   python3 clickhouse/replay.py rollback "$BACKUP_TABLE"
   ```

   Rollback swaps the two whole tables. The backup name now points to the displaced results. If the live writer has already resumed, any rows added since publication move with the displaced table. Confirm the expected counts with SQL before restarting the TaskManager and submitting the live job from its savepoint on the original topic.
