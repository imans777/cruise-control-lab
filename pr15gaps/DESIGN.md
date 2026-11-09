# #15 gaps 1, 2, 3, 4, 5, 6, 7, 9, 12 (2026-11-04)

Worktree `builds/cc-ea-p15g`, branch `ea-p15g` off experiment-all `0f8bfdd8`. One working commit per item while
developing; split later into fork #15 / #2464 (items 1, 2, 5, and the #15-only parts of 12) and experiment-all
integration commits (3 -> #30, 4 -> #13/#9, 6 -> #13/#17 per BUGS-TO-FIX bug 2, 7 -> #2/#26, 9 -> #39, 12's user-task part).

| # | change | where it lives |
|---|---|---|
| 1 | `executor.state.checkpoint.interval.ms` (default 300000): the checkpoint is also written when nothing changed for that long, refreshing `lastUpdateTimeMs`, the outside fingerprint and the logdir fingerprint. max.age then measures the downtime. | #15 |
| 2 | `resumeCount` goes back to 0 once a resumed run completes a task: max.count limits restarts without progress. | #15 |
| 3 | With resume on, a graceful shutdown (no stop in progress) DETACHES: the executor thread leaves at its next tick, writes a last checkpoint, keeps every in-flight move and its throttles in Kafka; the restart adopts them. Resume off (or a stop already in progress): today's stop + rollback. | #15 x #30 |
| 4 | Each checkpoint saves the adjuster's per-broker throttles + slow-start-ended brokers and the per-broker inter-broker concurrency; a resumed run starts from them instead of 0.2 x max / the request's concurrency. | #15 x #13 (+#9) |
| 5 | Admin `concurrent_*`, `max_partition_movements_in_cluster`, `execution_progress_check_interval_ms` during an execution are persisted like the throttles already are. | #15 |
| 6 | `replicationThrottleAdjuster: ON / TURNED_OFF / OFF` replaces the two booleans; OFF (switched off before the start) is switched off again on resume. Old pair still read. | #15 x #13 / #17 (bug 2 design) |
| 7 | Cleanup (no resume) waits for the interrupted execution's in-flight log-dir copies too, and cancels them (alterReplicaLogDirs to the current dir, #2's trick) on timeout/stop; log-dir throttles are restored after. | #15 x #2 / #26 |
| 9 | The queued disk phase is persisted with its parameters; a resumed rebalance queues it again; a restart between the rebalance and the disk phase starts the disk phase. | #15 x #39 (2e) |
| 12 | Finished tasks of the interrupted run are restored into the task tracker (counts continue), execution ids are kept, adopted tasks keep their start time, the resumed run is registered in /user_tasks (and finishes there). | #15 (+ servlet) |

Added 2026-11-06 (during the rebase on `9c54f088`):
- Recovery lists the ongoing reassignments BEFORE it reads the replicas (#15 itself): the other order can see a reassignment of the
  execution that finished in between as a partition moved by someone else -> no resume (s9 on 11-04).
- Recording the user task with the state (12) is best-effort: a failure is logged and never fails the execution.
