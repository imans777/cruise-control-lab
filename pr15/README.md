# PR #15 on the JBOD lab — persisted execution state, and recovery after a restart

[imans777/cruise-control#15](https://github.com/imans777/cruise-control/pull/15) head `cbd09850`,
A/B base **`b2bea48e`** (`git merge-base cbd09850 origin/main`; worktree `builds/cc-pr10-base`).
The earlier version of this file said `fc85868e` -- that is PR #30's base, not this one. It is kept
as `runs/README-pr25-rig-2026-10-22.md`.

## Drive it

```bash
./pr15/run.sh            # the scenarios, numbered
./pr15/run.sh 7          # run one -- it switches :9090 to the cell it needs by itself
./pr15/run.sh reset      # back to the clean START baseline (throttles, layout, the state file)
./pr15/cc.sh             # which cell serves :9090, and the state file right now
./pr15/cc.sh resume      # pr | resume | noop | altpath | base | basebad | term | kill9
./pr15/state.py          # the live state file, decoded
./pr15/bench.sh          # checkpoint cost for 1k..100k-partition plans (no cluster needed)
```

Integration with the other fork PRs, open gaps and the design agreed for the wrap-up: [INTEGRATION.md](INTEGRATION.md).

| cell | build | what is set |
|---|---|---|
| `pr` | `cc-pr15` | the three new keys at their defaults |
| `resume` | `cc-pr15` | `resume.interrupted.execution.on.startup=true` |
| `noop` | `cc-pr15` | `executor.state.store.class=...NoopExecutionStateStore` |
| `altpath` | `cc-pr15` | `executor.state.file.path=<lab>/pr15/runs/altstate/sub/executionState.json` |
| `badclass` / `emptypath` | `cc-pr15` | an invalid class / an empty path -- must fail to start |
| `base` | `cc-pr10-base` | nothing |
| `basebad` | `cc-pr10-base` | all three keys, the class invalid -- base must ignore them |

How a crash is A/B'd: **one** execution is killed once; the base build is started on the wreck
first (it ignores the file) and observed; only then is the PR cell started with `KEEP_STATE=1` on
the same file. So base and PR are judged on the same crash.

The state file is `builds/cc-pr15/fileStore/executionState.json` for every PR cell but `altpath`
(the path is relative to the JVM's cwd, which `start-cc.sh` sets to the worktree). `cc.sh` refuses
to start a PR cell while it exists unless `KEEP_STATE=1`, because a PR cell ACTS on it at startup.

## Results

### 1. Startup with no execution, bad files, bad config -- all as designed

| start | what the PR logged / did |
|---|---|
| clean | `There is no interrupted execution to recover.` once; no file created; `git status` clean |
| truncated JSON | `ERROR Failed to parse ... Moving it to fileStore/executionState.json.corrupt and ignoring it.`; the `.corrupt` is byte-identical to what was planted; normal start |
| `"version": 99` | the same, and the `.corrupt` from the previous start is **overwritten** (fixed suffix: a second corrupt file loses the first) |
| unreadable (chmod 000) | `ERROR Failed to load the persisted execution state.` + `LAB-EXECUTOR-ALERT Failed to load ... : fileStore/executionState.json`; the file is NOT renamed; normal start |
| valid but empty (0 proposals) | `Recovering ... {uuid: lab-empty, ... proposals: 0, tasks: 0}` -> summary all zeros -> `Not resuming ... disabled` ALERT -> `interrupted execution is cleaned up`; file deleted |
| `executor.state.store.class=lab.NoSuchStore` | fails fast: `ConfigException: Invalid value lab.NoSuchStore for configuration executor.state.store.class` |
| `executor.state.file.path=` (empty) | fails fast: `IllegalArgumentException: executor.state.file.path cannot be empty.` |
| BASE with all three keys, class invalid | starts normally, never mentions them; `/state` byte-identical to the PR's idle `/state` |

Every start answered in 6-8 s. Note for a reader of a `.corrupt`: a document missing a required
field (e.g. `parameters.kafkaAssignerMode`) is treated as corrupt too -- the first "empty state"
attempt with `"parameters": {}` was moved aside, not recovered. `state.py corrupt empty` writes a
valid one.

### 2. A demotion killed -9 in its leadership phase; `resume=true` finishes it -- PASS

On START, `demote_broker` submits **all** its reorders in one batch, so there is no moment with some
reorders done and others pending; the kill has to land in the leadership phase (2 leaders done).
The restart is immediate, because Kafka's own auto leader rebalance (below) would otherwise finish
the job first.

```
Recovering the interrupted execution {..., operation: DEMOTE_BROKERS, executorState: LEADER_MOVEMENT_TASK_IN_PROGRESS,
  resumeCount: 0, proposals: 6, tasks: 12}
Adopted 0 in-progress task(s) of the interrupted execution: []
Recovered task states: {COMPLETED=9, ADOPT=0, PENDING=3, ...}          (a NOTIFICATION, not an alert)
Starting 0 inter-broker / 0 intra-broker / 3 leadership movements
Task [4ee0f7d2...] resumed execution is finished.                      29 s later
```

* `/state` while resumed: `triggeredUserTaskId ""`, `triggeredSelfHealingTaskId <original uuid>`,
  `triggeredTaskReason "Resumed after Cruise Control restart: pr15-s2 (...)"`,
  `recentlyDemotedBrokers [1]`. The uuid is **not** in `/user_tasks` any more.
* End: broker 1 leads 0 partitions; file deleted.
* The resumed file has `resumeCount 1` and holds **only the remaining 3 leader tasks** -- the 8
  completed reorders and their proposals are gone from it from the first resumed checkpoint on.
  It still says `triggeredByUserRequest true` while `/state` reports a self-healing id.

### 3. Graceful SIGTERM in the leadership phase: the real retain branch; resume then declines -- PASS

* SIGTERM -> exit in **6.9 s**, no deadlock (the leadership loop calls no synchronized `Executor`
  method), with the PR's own branch:
  `Shutdown executor may take long ...` -> `LAB-EXECUTOR-ALERT ... execution is stopped by Cruise
  Control.` -> **`User task <uuid>: Retaining the persisted execution state to recover the execution
  upon restart.`** -> `Executor shutdown completed.`
* Retained file: `LEADER_MOVEMENT_TASK_IN_PROGRESS`, leaders 1 COMPLETED / 1 IN_PROGRESS / 7
  PENDING, no DEAD -- the state as of the last checkpoint, not a STOPPING state.
* **90 s of the base build: broker 2 lost every leadership anyway.** The lab's brokers run
  `auto.leader.rebalance.enable=true` with a 60 s check, and once the reorders are done the
  preferred leader is no longer broker 2, so Kafka finishes a demotion's leadership phase by itself.
* PR restart: `Recovered task states: {COMPLETED=18, ...}. Not resuming the execution because there
  are no remaining tasks to execute.` -> cleaned up, file deleted.

So for a demotion on a cluster with auto leader rebalance, resume only matters if Cruise Control
comes back inside Kafka's next 60 s check (scenario 2), or if the reorders had not been submitted.

### 4. `remove_disks` killed -9 mid-copy; base window; resume ADOPTS the future replica -- PASS

`remove_disks?brokerid_and_logdirs=2-/var/lib/kafka/d1` (3 x `big`, 1661 MB) under a 5 MB/s log-dir
throttle; killed when 1 move was COMPLETED and `big-1`'s future was 154 MB on b2/d4; throttle then
dropped to 2 MB/s so the copy stayed in flight across both restarts.

* Base, 90 s: nothing; Kafka kept copying unsupervised (218 -> 277 -> 335 MB).
* PR resume:
  `Recovered task states: {COMPLETED=1, ADOPT=1, PENDING=1, ...}` ->
  `Adopted 1 in-progress task(s) ...: [{... INTRA_BROKER_REPLICA_ACTION(2), {big-1, ...}, IN_PROGRESS}]` ->
  `Starting 1 intra-broker partition movements.` -- only the PENDING one is submitted; the adopted copy
  is monitored, not resubmitted.
* End: b2/d1 empty, no future replicas, file deleted, `resumed execution is finished`.


### 5. An absolute state path, an unwritable directory mid-run, the Noop store -- PASS, one hazard

* `altpath` (`executor.state.file.path=<lab>/pr15/runs/altstate/sub/executionState.json`, `sub/`
  absent): the store creates the directory and writes the file `-rw-------`; nothing appears under
  the worktree. The key is honoured.
* `chmod 500` on `sub/` once the demotion reached its leadership phase: **17** `WARN Failed to
  persist the execution state.` but exactly **one** `LAB-EXECUTOR-ALERT ... failed to persist the
  execution state, so the execution may not be recoverable ...: <path>.tmp`. The demotion completed
  normally (broker 1 leads 0) -- a persistence failure never touches the execution.
* **Hazard: a failed final delete leaves a stale file that the next start reports as an interrupted
  execution.** End of the run: `Execution succeeded ...` then `WARN Failed to delete the persisted
  state of execution d7d23b20...` (AccessDeniedException) -- a WARN only, no alert. The last good
  version (mid-leadership) stays on disk. The next start then says
  `Recovering the interrupted execution {..., executorState: LEADER_MOVEMENT_TASK_IN_PROGRESS ...}`,
  `Recovered task states: {COMPLETED=12, ...}` and raises the ALERT "was interrupted by a Cruise
  Control restart" for an execution that had **succeeded**. Harmless here (nothing left to do, no
  throttle), but it is a false alarm, and with a throttled inter-broker execution it would also
  re-run the throttle cleanup. Worth one line in the PR: alert on a failed delete too, or record
  "finished" in the file before deleting it.
* `noop` with a state file present at the default path: `There is no interrupted execution to
  recover.`; the file is untouched (same sha256) -- the opt-out really reads nothing.

### 6. CONTROL: a throttled rebalance + a user stop, base then PR -- same cluster outcome

`rebalance` (ReplicaDistributionGoal, 4 MB/s, C=1) after a displacement; `stop_proposal_execution`
once one move had finished and another was in flight; then a second POST to finish the plan.

| | base `b2bea48e` | PR `cbd09850` |
|---|---|---|
| stop with a move in flight | rolled back, idle 43 s after the stop | rolled back (`hot-5` DEAD), idle 43 s after the stop |
| throttles after the stop / at the end | none / none | none / none |
| state file | nothing ever written under the base worktree | gone before /state first read idle |

The PR's file, every version (10 in ~6 min of 5 s ticks -- written only when a task changes state):

```
v001 INITIALIZING_PROPOSAL_EXECUTION   INTER:PEND=4 LEADER:PEND=2           <- uuid == the POST's User-Task-ID
v002 INTER_..._IN_PROGRESS              INTER:IN_P=1,PEND=3  [hot-8]          <- written BEFORE the reassignment
v003                                    INTER:COMP=1,PEND=3
...
v008                                    INTER:COMP=3,IN_P=1  [hot-5]
v009 STOPPING_EXECUTION                 INTER:COMP=3,DEAD=1                   <- the stop, recorded
v010 <file deleted>
```

**Lab trap found here (not a PR finding):** right after an execution + stop, the next POST answered
`500 NotEnoughValidWindowsException ... only 0 valid windows` -- sampling pauses during an
execution, and one longer than the 5 x 20 s window history leaves the model empty for ~15-30 s.
`wait_model_ready` (the /state monitor counters) said "ready" throughout; only a dry run of the same
request answering 200 is a reliable gate. `run.sh` s6 now waits for that.

### 7. kill -9 mid-movement, default recovery: base window first, then the PR on the SAME crash -- PASS

Throttled (4 MB/s, C=1) rebalance, killed the moment Kafka reported `hot-5` in flight.

* **Write-ahead holds:** at the kill the state file already listed `hot-5` IN_PROGRESS.
* With Cruise Control dead: `rates b1=b2=b3=4194304`, `hot: 5:1,5:2,5:3`.
* **Base, 3 minutes:** nothing changes -- the rates and the topic entries stay; Kafka finishes `hot-5`
  unsupervised; the pending moves never run. (This is the leftover the PR fixes.)
* **PR on the same file:**
  ```
  12:50:30 Recovering the interrupted execution {..., executorState: INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS,
           resumeCount: 0, proposals: 4, tasks: 6}
  12:50:30 Recovered task states: {COMPLETED=2, ADOPT=0, PENDING=4, ...}. Not resuming ... disabled   (ALERT)
  12:50:30 Interrupted execution ...: Removing leftover replication throttles of 4 partition(s).
  12:50:30 Removing replica movement throttles from brokers in the cluster: [1, 2, 3]
  12:51:11 Task [...] interrupted execution is cleaned up.                                              (NOTIFICATION)
  ```
  ADOPT=0 because the move finished during the base window, so there was nothing to wait for. The
  throttles came off one entity at a time (b1 by 12:50:32, b2/b3 by 12:50:47, `hot` by 12:50:59 --
  Kafka 3.7.2's ~10 s config read-back each), then the file was deleted. Cluster fully clean.
* Correction to the earlier README: "the broker carrying the in-flight move keeps its rate until the
  move completes" was a snapshot taken mid-clearing. The default path removes nothing while it waits
  (scenario 10 shows the wait), then removes everything; keeping a rate for an in-flight move is
  something only the RESUME path does, for adopted moves.

### 8. Stale and conflicting state files at startup -- refusals correct, ONE hazard

Input: the state file scenario 7 left at its kill (4 proposals, 2 completed, 4 tasks pending).

* **(a) Base on it, with an operator's throttles set after the crash** (10 MB/s on brokers 1-3, plus
  `hot: 99:1`, a partition no plan can contain): unchanged after 2 min. Base never reads the file.
* **(b) The PR on the same stale file: it DELETED the operator's 10 MB/s rates on all three brokers**;
  only the `99:1` marker survived (the cleanup strips only the partitions its own proposals name, but
  removes the whole rate KEY on every broker they touch). **Hazard worth a line in the PR:** a state
  file left by an old crash makes the next start remove broker throttles an operator set *since*.
  The same semantics as an execution's end on base, but now with a new trigger: any restart that finds
  an old file. A max-age check, or comparing the rate against the persisted `replicationThrottle`
  (4 MB/s here, not 10) before deleting it, would avoid it.
* **(c) resume=true while an UNRELATED reassignment is in flight** (`hot-2` + a third replica, frozen
  at rate 0): `Not resuming the execution because there are ongoing partition reassignments that are
  not part of the execution: [hot-2].` -> the cleanup ran instead -- and as collateral it deleted the
  0-rate freeze on brokers 1-3, so the FOREIGN move then completed. Correct refusal, but the cleanup
  is not scoped away from other people's moves.
* **(d) SYNTHETIC `executorState=STOPPING_EXECUTION`, resume=true:** `Not resuming the execution because
  the execution was being stopped when Cruise Control stopped.` -> cleaned up at once.

### 9. A cluster-wide DEFAULT throttle at recovery: the startup cleanup never converges and WEDGES the executor -- FINDING

`./pr25/throttles.py default 2097152` (an operator's `--entity-default` rate), then the PR started on
scenario 7's stale file.

* The cleanup started (`Removing leftover replication throttles of 4 partition(s)`) and then logged
  nothing more. The ProposalExecutor thread, 2 min in:
  ```
  CruiseControlMetricsUtils.retry  <- ReplicationThrottleHelper.waitForConfigs <- changeBrokerConfigs
  <- removeThrottledRateFromBroker <- clearThrottlesForProposals <- Executor$InterruptedExecutionCleanupRunnable.run
  ```
  and the AdminClient ledger shows broker 1's read-back at +10 s, +30 s, +70 s ... -- the uncapped
  doubling backoff: after the per-broker DELETE the key reads back as the inherited default
  (`DYNAMIC_DEFAULT_BROKER_CONFIG`), which never equals "deleted", so it never converges.
* **An UNTHROTTLED `demote_broker?brokerid=3` POSTed behind it was accepted and then sat in
  `INITIALIZING_PROPOSAL_EXECUTION` for 5+ minutes; broker 3 kept all 7 leaders.** The cleanup runs on
  the single ProposalExecutor thread, so every later execution queues behind it, and REST shows
  nothing wrong except a state that never advances.
* The demote's first checkpoint **overwrote the persisted state** (file uuid became the demote's), so
  the original execution's record was gone: after kill -9 + restart the PR recovered the DEMOTE
  (unthrottled, 12 proposals / 24 tasks), cleaned that up at once, and nothing ever retried the
  original execution's throttle cleanup. One state slot, last writer wins.
* The convergence bug itself is pre-existing (it is what PR #25 / PR #30 fix); PR #15 makes it
  reachable at STARTUP, without any execution being requested, and makes it block every later one.
  Base on the same file: does nothing at startup; the same demote would run (the throttle path is
  only entered by throttled executions).

### 10. A FROZEN in-flight move across restarts -- every step as designed

Throttled rebalance (4 MB/s, C=1, PrioritizeSmall); once one move had completed and `hot-1` was in
flight in Kafka AND IN_PROGRESS in the file, `hot-1` was frozen (rate 0 on brokers 1-3).

| step | observed |
|---|---|
| 60 s frozen, CC alive | **0 new versions** of the file across ~12 ticks -- saved only when something changes |
| kill -9, then BASE 2 min | `hot-1` stays frozen, rate 0 and the entries stay, nothing logged |
| PR default cell | `Waiting for 1 in-flight partition reassignment(s) to finish: [hot-1]` every 5 s; **nothing removed meanwhile** (rates, entries, file sha unchanged); `/state` says `NO_TASK_IN_PROGRESS` -- the wait is invisible to REST |
| SIGTERM during the wait | exit **8.5 s**: `Interrupted execution ...: Retaining the persisted execution state to recover it upon restart.` + `Executor shutdown completed.`; file sha unchanged |
| resume cell | same uuid; `Removing leftover replication throttles of 1 partition(s)` (the COMPLETED move) with `brokers in the cluster: []` (the adopted move's brokers kept); `Adopted 1 in-progress task(s) ... hot-1 ... IN_PROGRESS`; `Monitoring 1 adopted ...`; the throttle re-applied (4 MB/s over the hand-set 0) so `hot-1` completed; then `Starting 2 inter-broker partition movements` |
| `/state` while resumed | `triggeredUserTaskId ""`, `triggeredSelfHealingTaskId <uuid>`, `Resumed after Cruise Control restart: pr15-s10 ...` |
| a NEW rebalance POST meanwhile | 500 `Cannot start a new execution while there is an ongoing execution ...` |
| SIGTERM during the RESUMED inter-broker run (`hot-0` frozen) | exit **30.5 s**, no `Executor shutdown completed.` -- the pre-existing inter-broker shutdown deadlock; the file was kept as the last checkpoint: `resumeCount 1`, `hot-0` IN_PROGRESS, `INTER_BROKER_..._IN_PROGRESS` (not STOPPING), and only the 2 resumed proposals |

### 11. A NEW request while the cleanup waits -- the single state slot is overwritten, in a safe order

Continuing from 10's retained file (`resumeCount 1`, `hot-0` frozen in flight), the default cell:

```
13:44:57 Recovering ... resumeCount: 1, proposals: 2 ...   Waiting for 1 in-flight ...: [hot-0]   (every 5 s)
13:45:28 POST demote_broker?brokerid=3  -> External agent is reassigning partitions. The request to stop it
         is submitted successfully: [hot-0]          <- auto.stop.external.agent cancels CC's OWN interrupted move
         the demote's first checkpoint overwrites the file (uuid f04931f8, INITIALIZING); /state INITIALIZING ~35 s
13:45:32 Removing leftover replication throttles of 2 partition(s) ... [1, 2, 3]
13:46:02 Skip deleting the persisted state of execution f04931f8..., which is not the state of execution 8fc5fdea...
13:46:02 Task [8fc5fdea...] interrupted execution is cleaned up.
13:46:02 Starting 10 inter-broker partition movements.   (the demote, only now)
```
End: no file, no throttles, nothing in flight, broker 3 leads 0. The uuid guard on delete works; the
cost is that an interrupted execution's record is replaced by the next one (scenario 9 shows what
that loses when the cleanup cannot finish).

## Summary

| # | scenario | verdict |
|---|---|---|
| 1 | startup: clean, corrupt, v99, unreadable, empty-valid files; bad class/empty path; base ignores keys | PASS |
| 2 | demotion killed in the leadership phase; resume finishes it | PASS |
| 3 | SIGTERM in the leadership phase: the retain branch; resume declines (Kafka finished the leaders) | PASS |
| 4 | remove_disks killed mid-copy; resume ADOPTS the future replica | PASS |
| 5 | absolute path, unwritable dir mid-run, Noop store | PASS + **hazard**: a failed delete leaves a stale file -> a false "interrupted" alarm |
| 6 | CONTROL: throttled rebalance + stop on both builds | PASS (identical) |
| 7 | kill -9 mid-move: base leaves throttles, PR removes them | PASS |
| 8 | stale files: operator throttles; unrelated move; STOPPING | refusals PASS + **hazard**: an old file deletes rates an operator set later |
| 9 | cluster-wide default throttle at recovery | **FINDING**: the startup cleanup never converges and blocks every later execution (pre-existing convergence bug, newly reachable at startup) |
| 10 | frozen move across restarts: wait, SIGTERM in the wait, resume adopts | PASS |
| 11 | a new request during the wait | PASS (safe order; the old record is overwritten) |

Worth raising on the PR: (1) scenario 9 -- cap the cleanup's retries or run it off the executor
thread, and/or depend on #25/#30's convergence fix; (2) scenario 8 -- don't delete a broker rate that
differs from the persisted `replicationThrottle`, or age-limit the file; (3) scenario 5 -- alert on a
failed delete, or mark the file finished before deleting it; (4) the default cleanup's wait is
invisible to REST (`NO_TASK_IN_PROGRESS` while it waits, possibly forever on a frozen move).
