# #15 gaps 1-7, 9, 12 on the JBOD lab (2026-11-04)

Design: `DESIGN.md`. New build `builds/cc-ea-p15g` (branch `ea-p15g`: local WIP commits, since 2026-11-06 on experiment-all `9c54f088`), old build
`builds/cc-ea-lab-pr40` (`0f8bfdd8`). Kafka 3.7.2, 3 brokers, the `stacked` profile, pr30's scratch pair (`slow` 146 MB).

```bash
./pr15gaps/run.sh            # the scenarios
./pr15gaps/run.sh N          # old, then new
./pr15gaps/run.sh N new      # one side
./pr15gaps/cc.sh             # which cell serves :9090, and both state files
```

Logs per run: `runs/s<N>-<cell>.log`; the batches: `runs/batch-*.txt`.

## Results

| # | gap | old (`0f8bfdd8`) | new | VERDICT old / new |
|---|---|---|---|---|
| 3 | 3 SIGTERM mid-move, resume on | exit 19 s; slow ROLLED BACK (b3 0 MB, nothing in flight while down); restart `PENDING 1` -> copied again, 187 s | exit 2.2 s; slow LEFT TO KAFKA with its throttles (b3 18 -> 48 MB in 20 s while down); restart `ADOPT 1`, 114 s | clean / clean |
| 1 | 1 max.age 60 s, slow 95 s without a task change, kill -9 | the last checkpoint aged to 93 s; restart NOT resumed: "it last made progress 105 seconds ago, more than ... (60000 ms)"; cleanup | checkpoint never older than 15 s; restart RESUMED, slow ADOPTED | clean / clean |
| 11 | 12 kill -9 mid-move, resume on: bookkeeping | after the restart `/state` 0/1 finished/total, the run shown as a SELF-HEALING id; `/user_tasks` does not list it; slow's start time = adoption time (…807446 -> …822574); no execution id in the file | 1/2 (fast counted); the same USER task id; `/user_tasks` InExecution -> Completed with the original request URL; slow keeps EXE_ID 0 and its start time (…133450 both) | clean / clean |
| 6 | 5 admin concurrency 10 -> 1, interval 5 -> 7 s mid-run, kill -9 | the file keeps 10 / no interval; the resumed run starts with `concurrency: 10/0/null/null` | the file has 1 / 7000 right after the admin call; the resumed run starts with `concurrency: 1/0/null/null` | clean / clean |
| 4 | 3 SIGTERM mid-move, resume OFF | exit 16.9 s, slow DEAD + rolled back; restart cleans | the same: exit 22.6 s, rolled back, restart cleans (no detach with resume off) | clean / clean |
| 5 | 4 adjuster on (max 2 MiB/s), no replication_throttle, kill -9 | before: 2 MiB/s on every broker; after the restart: 419430 on every broker (0.2 x max, no metrics yet) | before: b1 419430, b2/b3 2 MiB/s; the file has the adjuster state; after the restart b2/b3 at their 2 MiB/s ("continues from the replication throttles the concurrency adjuster set before the restart"). b1 (at the helper's default, so not persisted) restarted at its headroom start 2 MiB/s -> refined: the rate of every throttled broker is persisted; rerun below | clean / clean |
| 7 | 6 adjuster config ON, switched OFF before the start, throttle 1 MB/s, kill -9 | the file: `adjusted=False disabled=False`; after the restart the adjuster runs again: b1 leader and b3 follower 1 MB/s -> 2 MiB/s (the operator's throttle overridden) | the file: `adjuster=OFF`; "Replication throttle adjustment was disabled for the whole execution -- disabling it again"; 1 MB/s holds on every broker 45 s later | clean / clean |
| 5 (rerun) | 4, after the refinement | -- | the file has all three brokers `{1,2,3}=2097152` both ways; after the restart every broker at its rate from before | -- / clean |
| 2 | 2 max.count 1: kill -9 (slow in flight), resume, slow completes, kill -9 (mid in flight) | after slow completed in the resumed run the file still says `resume=1`; restart #2 NOT resumed: "it has already been resumed 1 times" | `resume=0` once slow completed in the resumed run ("its resume count (1) starts over"); restart #2 RESUMED again, mid adopted | clean / clean |
| 8 | 7 resume OFF, cleanup timeout 60 s, kill -9 during 6 log-dir copies (rebalance_disk, log_dir_throttle 1 MB/s) | `CLEANED_UP` 8 s after the restart with 6 copies ADOPT-able in flight; the log dir throttle restored at once, so the copies ran on UNTHROTTLED (195-299 MB in seconds) and finished unsupervised -- the replicas moved with nobody watching | `WAITING_FOR_IN_FLIGHT_MOVEMENTS`, `/state` lists the 6 copies (`inFlightLogDirMovements`), still at 1 MB/s (16-19 MB); at 60 s "Cancelling 6 in-flight log dir movement(s) because the cleanup timed out", futures removed, then the throttle restored; no replica moved | clean / clean |

## 2026-11-06: rebased on experiment-all `9c54f088`, two fixes, everything rerun on the new build

`ea-p15g` = `9c54f088` + 3 WIP commits (`e32582ec`). #18 and #41 (new in experiment-all since `0f8bfdd8`) touch none of these files, so the
11-04 old-side results above stand; s9 and s10 were rerun on both sides because their 11-04 runs were not valid.

Fixes since 11-04:
- **Recovery read the replicas before listing the reassignments** (#15 itself, found by s9 on 11-04): a reassignment of the execution
  that finished in between showed as `IN_PROGRESS [2, 3] -> [1, 3] is on [1, 2, 3]` -- "the cluster has changed", no resume. Now the
  reassignments are listed first, then the metadata (`MetadataAdminClient.cluster()` fetches it fresh).
- **Recording the user task (gap 12) failed every user execution in `ExecutorTest`**: its strict `UserTaskInfo` mock answered only
  `requestUrl()`. Recording the user task is now best-effort (a failure is logged, never fails the execution), and the mock answers
  the getters. `ExecutorTest` 21/21 after, 16/21 before.

Tests (`ea-p15g`, one class at a time, `--max-workers=2`): `ExecutorRecoveryTest` 31/31 (11 new), `ExecutorTest` 21/21, and
`PersistedExecutionStateSerdeTest` 13, `FileExecutionStateStoreTest` 7, `UserTaskManagerTest` 7, `ExecutionTaskPlannerTest` 13,
`ExecutionTaskManagerTest` 7, `ExecutionTaskTrackerTest` 5, `ExecutionRecoveryUtilsTest` 21, `ReplicaPlacementFingerprintTest` 2;
checkstyle + SpotBugs clean.

Lab (batch `runs/batch-b4.txt`; the prdemote rig's leftover throttles were removed first and are put back by
`./restore-prdemote.sh`, values in `runs/prdemote-throttles-before-20261106.json`):

| # | gap | new (`e32582ec`) | VERDICT |
|---|---|---|---|
| 3 | 3 | SIGTERM -> exit 1.5 s; slow b3 27 -> 56 MB in 20 s while CC was down; restart `ADOPT 1`, done 109 s later | clean |
| 1 | 1 | max.age 60 s, 95 s without a task change: checkpoint never older than ~3 s; restart RESUMED, slow adopted | clean |
| 11 | 12 | progress 1/2 before and after; same user task id, no self-healing id; `/user_tasks` InExecution -> Completed; slow keeps EXE_ID 0 and its start time | clean |
| 6 | 5 | resumed run starts with `concurrency: 1/0/null/null` (the admin's 1, not the request's 10) | clean |
| 4 | 3 (resume off) | SIGTERM -> stopped + rolled back (exit 30.1 s, of which ~20 s the end-of-execution throttle removal read-backs); nothing in flight or throttled while down | clean |
| 5 | 4 | adjuster at 2 MiB/s on b1-b3 before, while down and after the restart ("continues from the replication throttles the concurrency adjuster set") | clean |
| 7 | 6 | "disabled for the whole execution -- disabling it again"; 1 MB/s holds 45 s after the restart | clean |
| 2 | 2 | max.count 1: resumed, a task completed (`resume=0`), killed again -> resumed again | clean |
| 8 | 7 | resume off: `WAITING_FOR_IN_FLIGHT_MOVEMENTS` with the 6 log-dir copies listed, still at 1 MB/s (futures 4-8 -> 13-21 MB); at 60 s "Cancelling 6 in-flight log dir movement(s) because the cleanup timed out", futures gone, throttle restored | clean |
| 10 | 9 | old: the kill landed at the hand-off with no state file, but the disk phase had persisted its own state just before -- the old build recovered that phase; `/user_tasks` NOT LISTED. new: killed at the hand-off (`queued=REBALANCE_DISK+params`); restart RESUMED and started the disk phase (7 moves); `/user_tasks` InExecution -> Completed | clean / clean |
| 9 | 9 | old: rebalance RESUMED, "queued REBALANCE_DISK is not resumed after the restart" (ALERT), `/user_tasks` NOT LISTED. new: RESUMED (no DROPPED task -- the race fix), `queuedExecutionResumed: REBALANCE_DISK`, "The queued REBALANCE_DISK starts next" after the resumed rebalance; `/user_tasks` InExecution -> Completed; disk plan afterwards: 0 moves | clean / clean |

On the 3-broker lab the old build's lost window (between the rebalance deleting its state and the disk phase saving its own) is under a
second, so s10 can hit it only by luck. During remote recovery, allow for the load-monitor wait
(up to two metric windows) and the time needed to generate the disk plan before the next checkpoint.

Regressions (pr15v2's scenarios, new build): r2 cleanup waits then cleans; r3 resumed, slow adopted; r5 diverged while down -> not
resumed ("broker 2: 29 -> 28 replicas outside the execution"); r8 a stop cancels the cleanup's in-flight move; r10 2 h old -> not
resumed ("it was last checkpointed 7206 seconds ago"); r11 stop on a resumed run -- all "nothing dangling".

Left after the batch (2026-11-07 01:35): :9090 = cell `nr` (new build `e32582ec`, resume on, checkpoint every 15 s), warm (5/5, 100%);
layout reset to START (`reset_lab`), slow's 99:2 marker replanted, the prdemote throttles put back as found.

## 2026-11-07: verified, split and pushed

- Fork #15: 8th commit **9797f696** (gaps 1, 2, 5, 12 and the recovery-order fix, ported onto #15 alone), fast-forward.
- Upstream #2464: one signed-off commit **83969888** (tree == fork #15).
- experiment-all **0b0b6b84** (was 9c54f088): (PR#15) + the fork commit; gap 3 in (Int 15->30), 4 in (Int 15->13), 6 in (Int
  15->17), 7 in (Int 15->26), 9 in (Int 39->15). Its tree == `e32582ec` (the build these scenarios ran on) except 4 comment lines.
- The `ea-p15g` worktree (:9090's cell `nr`) is that tested tree; the split work is in `builds/cc-ea-split`.
