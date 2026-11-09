# PR #39: queue a disk rebalance after a rebalance (BUGS-TO-FIX feature 2)

Build: `builds/cc-f2` (branch `queue-rebalance-disk`, head `e753e553`, on main `f63d19c3`), cell `./pr39/cc.sh pr` with
the lab's pr1 overlay (intra-broker goals, `disk.balance.threshold=1.4`). `./pr39/run.sh` lists the scenarios; each
executing one resets the layout to START first. `pr39/watch.py` follows the request through `/state` and `/user_tasks`
once a second (0.2 s while waiting to stop the queued phase), and can POST `stop_proposal_execution` at a chosen phase.

Layout: START plus pr38's scratch topic (8 RF1 partitions on broker 1). A plain rebalance plans 3-5 inter-broker moves
(~254 MB); a disk rebalance plans 6 moves / 3357 MB (the stacked d1 disks).

## Results, 2026-11-03 (Kafka 3.7.2, 3 brokers x 4 logdirs)

| # | scenario | what happened |
|---|---|---|
| 1 | `rebalance?queue_rebalance_disk=true&dryrun=false` | INTER (queuedExecution=REBALANCE_DISK) -> LEADER -> INITIALIZING "(queued REBALANCE_DISK)" -> INTRA (7 moves, planned after the rebalance; the plan before it had 6) -> done in 62 s. One user task: InExecution throughout, then Completed. Disk plan afterwards: 0 moves. |
| 2 | stop during the rebalance (1 MB/s) | the queued disk rebalance is dropped; user task CompletedWithError; operation log WARN "queued REBALANCE_DISK is dropped: the execution before it did not complete"; disk plan still 6 moves |
| 3 | stop once the executor is reserved for the disk phase (2 MB/s, 3 min rebalance) | the stop landed in GENERATING_PROPOSALS_FOR_EXECUTION "(queued REBALANCE_DISK)": "finished without executing: a stop was requested before it started"; CompletedWithError; no disk move |
| 4 | `goals=RackAwareGoal` (nothing to move between brokers) | the disk rebalance starts right away: 6 moves, 20 s; the task goes Active -> InExecution -> Completed; disk plan afterwards: 0 |
| 5 | validation | `dryrun=true`: 400; with `rebalance_disk=true`: 400; on `/proposals`: 400 (unrecognized parameter); executor idle |

- The model-completeness wait never triggered on this lab, even after a 3-minute rebalance (the partition windows stayed
  valid); it is covered by the code path and the cap of two `partition.metrics.window.ms`.
- Stopping an inter-broker execution took ~40 s here (STOPPING_EXECUTION): main's `ReplicationThrottleHelper` on Kafka
  3.7.2, unrelated to this PR.

Logs: `runs/s1-*.log` .. `runs/s5-*.log`, `runs/logs/cc-pr-*.out`, `logs/kafkacruisecontrol-operation.log`.

## On experiment-all `df2570c3` (`./experiment-all/run.sh 59`, `60`, `61`, `65`)

- 59: the same phases (queuedExecution during the rebalance, then "(queued REBALANCE_DISK)" with 7 disk moves planned after it),
  one user task, Completed. The last disk move parked as a complete, never-promoted future replica (`big-1` on broker 2, 815 MB):
  Kafka 3.7.2's JBOD bug, not Cruise Control; restarting kafka2 promoted it and the execution finished (689 s in all).
- 60: stop during the rebalance: `queuedExecution` disappears at once (a cancelled queued execution is not reported), no disk
  move, CompletedWithError.
- 61: `goals=RackAwareGoal`: the disk rebalance starts right away (6 moves, 20 s), Active -> InExecution -> Completed.
- 65 / scenario 6: `rebalance_disk_broker_by_broker=true` and `log_dir_throttle` inherited by the disk phase (see the run log).
