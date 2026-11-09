# PR #2 — rollback in-progress intra-broker replica movements on stop

[imans777/cruise-control#2](https://github.com/imans777/cruise-control/pull/2),
measured at head `02ba9cfb`, merge base `b2bea48e` (`git merge-base 02ba9cfb main`).
Resolves upstream [#2371](https://github.com/cruise-control-for-kafka/cruise-control/issues/2371).

**Submitted upstream as
[cruise-control-for-kafka/cruise-control#2453](https://github.com/cruise-control-for-kafka/cruise-control/pull/2453)**
on 2026-10-23, rebased onto upstream `main` (`3cb54bb0`) with review item 1 fixed;
upstream head `bc3b1898`. The measurements below were taken on `02ba9cfb`, which
`builds/cc-pr2` is still pinned to; `builds/cc-pr2-fix` is the submitted branch.

```bash
./pr2/run.sh              # the scenarios, numbered
./pr2/run.sh 1            # the headline, on the PR build
./pr2/run.sh 2            # the same request on the base build
./pr2/cc.sh pr|base       # 02ba9cfb | b2bea48e
./pr2/run.sh reset        # restore START, throttle off
```

Two builds, one overlay (`pr2/overlays/overlay-pr2.properties`) — the PR adds no
config key. `builds/cc-pr10-base` serves as the base side because it already sits
on `b2bea48e`, which **is** this PR's exact merge base.

## Why this PR can only be tested here

The change lives entirely on `Executor.waitForIntraBrokerReplicaTasksToFinish()`'s
`_stopSignal` branch. No dry run reaches a line of it, and no unit test can show
the Kafka-side effect, because the claim is about a *cluster state*: after
`POST /stop_proposal_execution` the replicas that were mid-copy must be back on
their original log dir with no future replica left behind.

`./apis.sh` agrees, which is a useful independent check on the framing: it maps
the diff to **no endpoint at all** — `Executor.java`, `ExecutorAdminUtils.java`
and their tests "belong to no single endpoint" — so there is no request whose
*response* this PR changes and nothing for the dry-run tooling to compare.

Three preconditions, all of which cost something to learn:

* **A throttle is mandatory, not a convenience.** Unthrottled, this profile's six
  557 MB log-dir moves all finish inside one 10 s progress tick, so there is no
  instant at which a stop can arrive "mid-move" and the two builds are
  indistinguishable. `./throttle.sh 2` (5 MB/s per broker, shared by the two
  concurrent moves) gives each move ~2.5 MB/s and a ~4 minute window.
* **`disk.balance.threshold=1.4`**, for the same reason as PR #1 and #3: at 1.1 or
  1.3 no balanced layout exists on `stacked` and the goal produces no plan at all.
* **The verdict is the placement, never Cruise Control's own report.** See the
  reporting defect below.

## The headline A/B

Same cluster, same START layout, same request
(`rebalance?rebalance_disk=true&dryrun=false`), 6 moves / 3342 MB, throttle
5 MB/s, `num.concurrent.intra.broker.partition.movements=2` so all six are in
flight at once. The stop is fired on *observed* progress — once some future
replica holds 100 MB, which on this profile only a `big` replica can reach — so
it always lands mid-copy rather than racing the dispatch tick.

| | base `b2bea48e` | PR `02ba9cfb` |
|---|---|---|
| stop POSTed at | t=35.5 s | t=34.6 s |
| MB copied per replica at that moment | 98–102 | 95–101 |
| executor idle at | t=346.6 s | **t=40.6 s** |
| **stop → idle** | **311.1 s** | **6.1 s** |
| replicas that changed log dir | **6 of 6** | **0** |
| data moved *after* the stop | ~2.7 GB | none |
| final task states | `COMPLETED` × 6 | `DEAD` × 6 |
| `Finished tasks:` line | no stopped list | `. [Stopped: [0, 1, 2, 3, 4, 5]]` |
| "Intra-broker partition movements stopped." | never printed | printed |
| future replica dirs left on disk | 0 | 0 |

`pr2/runs/s1-stop-midmove-pr.json`, `pr2/runs/s2-stop-midmove-base.json`.

The base build's 311 s is not a slow stop, it is **no stop at all** for the
in-flight batch: the samples show the six future replicas still growing all the
way from 100 MB to 557 MB while `ExecutorState` reports `STOPPING_EXECUTION`.
That is exactly the behaviour the PR describes, and the PR's own numbers.

The PR's six future replicas keep growing for ~5 s after the stop is POSTed
(101 → 113 MB) before being removed. That is not a defect: the loop that notices
`_stopSignal` sleeps `execution.progress.check.interval.ms` at the top of every
iteration (`getClusterForExecutionProgressCheck()`), so one tick is the floor on
stop latency, and 6.1 s of a 10 s tick is as good as it gets.

## The rollback deletes the move, not just the task

The sharpest test of whether a rollback is real on Kafka, rather than only in
Cruise Control's bookkeeping: an interrupted log-dir move's intent lives in the
future-replica directory on disk, so a broker that comes back **finishes the copy
unsupervised** (HARNESS.md, and seen again in the NPE run below). So after a
stop, restart every broker and look again.

`./pr2/run.sh 6` — stop fired with 110–121 MB copied on each of the six moves,
stop → idle 9.1 s, then `docker compose restart` of all three brokers:

```
placement OK: all 39 replicas are on their intended log dirs
(no future replica directories on any disk)
```

Nothing resumed, because there was nothing left to resume. Compare with the NPE
run below, where the rollback was *skipped* and the interrupted move was finished
by Kafka at the next restart.

## `remove_disks`, the other endpoint that makes intra-broker tasks

The PR's repro steps name it as well, and it goes through the same
`intraBrokerMoveReplicas()`, so it had to be checked rather than assumed.
`./pr2/run.sh 5` — `remove_disks?brokerid_and_logdirs=1-/var/lib/kafka/d1`, 3 moves
/ 1661 MB, stop fired with 104 MB of `big-0` copied:

```
stop -> idle              3.0 s
placement delta           0 replicas
future / -delete dirs     none
Finished tasks: [{EXE_ID: 12, ..., big-0 ..., DEAD}].. [Stopped: [12]]
```

Same result as the rebalance path.

## Two more runs

**Stop as early as possible** (`./pr2/run.sh 3`, `--stop-when now`): there is no
observable window between dispatch and copying — by the time `ExecutorState`
first reports `INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS` all six
`alterReplicaLogDirs` calls have been issued and all six future replicas exist.
Stopping at t=1.0 s still took **10.2 s** to reach idle, i.e. one whole
`execution.progress.check.interval.ms`. So the floor on stop latency is one tick
whether or not anything has to be rolled back. Placement delta 0, no leftovers.

**Stopping twice is harmless but uninformative.** Two further
`POST /stop_proposal_execution` calls during and after the stop both answered
`HTTP 200 {"message":"Proposal execution stopped."}` — including one issued after
the executor was already idle. `stopExecution()`'s `compareAndSet` makes the
second call a no-op internally, but the response does not distinguish "stopped an
execution" from "there was nothing to stop". Pre-existing, and worth knowing
before reading a 200 here as evidence that something was running.

## A measurement caveat for anyone reusing `pr2/stopexec.py`

The host-side byte count of a future-replica directory **over-reports by about
20 MB while the first segment is open**, because Kafka pre-allocates the offset
and time index files (`log.index.size.max.bytes`, 10 MB each) and they are sparse.
It is visible in every run as the size *dropping* between the first and second
sample (44.9 → 24.9 MB) when the index is trimmed at the first segment roll. It
does not affect any conclusion here — the trigger only needs to fire mid-copy, and
`mb:100` on this profile can only be a `big` replica either way — but do not read
those numbers as bytes replicated. `kafka-log-dirs` is the authority, and that is
what the before/after placement uses.

## The mechanism works on Kafka 3.7.2 — checked with no Cruise Control involved

The PR's claim is that `alterReplicaLogDirs(replica -> its CURRENT logdir)` makes
the broker drop the future replica (because `futureReplicaDirChanged` is true) and
start no new move (because `maybeCreateFutureReplica` returns false when the
destination equals the current dir). Issued by hand with
`kafka-reassign-partitions.sh` against a live move on this cluster:

```
Successfully started log directory move for: hot-0-1
   -> b1/d3/hot-0.<id>-future    gone within 4 s
   -> kafka-log-dirs: hot-0 on b1 current=/var/lib/kafka/d2, no future
   -> no `-delete` directory left behind, replica never left d2
```

Worth knowing as a lab fact in its own right: **this also clears a PARKED future
replica**, the Kafka 3.7.2 stuck-move bug that otherwise needs a broker restart.
The move used for the check above had parked at `isFuture: true, offsetLag 0`, and
the cancellation removed it.

## What the base build does when the stop meets the 3.7.2 park

An unplanned but reproducible finding, and the strongest operational argument for
this PR. In the base run, four of the six moves completed at t=251 s and the two
on broker 1 **parked** — future replica at `offsetLag 0`, never promoted:

```
21:01:54  4/6 (66.67%) intra-broker partition movements completed. 2228/3342 MB
21:01:54  Waiting for 2 tasks moving 1114 MB to finish
          ... and that is where it stayed.
```

`waitForIntraBrokerReplicaTasksToFinish()` has **no timeout** on the intra-broker
path (only `LEADER_ACTION` has one), so a user-requested stop that meets a parked
future replica never returns: the executor stays `STOPPING_EXECUTION` forever and
no further execution can be started. It only finished here because broker 1 was
restarted by hand, which is the documented 3.7.2 recovery.

On the PR build this exposure is gone for the stop case, because the rollback
*cancels* the future replica rather than waiting for it — and cancellation clears
a parked future, as shown above.

## Is the intra-broker stop now the same as the inter-broker one?

The point of the change, so it was checked rather than assumed — including on a
real INTER-broker execution, which needs `pr29/displace.py` to break `stacked`'s
replica-count symmetry and `replica.count.balance.threshold=1.02`
(`pr2/overlays/overlay-pr2-inter.properties`) to get a plan at all.

| | inter-broker (unchanged) | intra-broker (this PR) |
|---|---|---|
| state of a stopped in-flight task | `markTaskDead` | `markTaskDead` |
| reported in `Finished tasks:` | `. [Stopped: [...]]` | `. [Stopped: [...]]` |
| counted by `numFinished*Movements()` | `DEAD + COMPLETED + ABORTED` | same |
| `finished*DataMovementInMB` credited on DEAD | yes | yes |
| rollback waits for completion | yes, no timeout | yes, no timeout |
| "...movements stopped" summary keyed on | `_stopSignal` | `_stopSignal` (fixed here) |
| position of the stop check in the task loop | **first** | **third** (after deleted / done) |
| dead tasks rolled back as well as stopped ones | yes | no |

Measured, inter-broker, stop sent ~5 s into a ~40 s throttled reassignment:

```
04:48:05  User requested to stop the ongoing proposal execution.
04:48:08  Finished tasks: [{EXE_ID: 6, INTER_BROKER_REPLICA_ACTION, {hot-7, ...}, DEAD}].. [Stopped: [6]]
04:48:08  1/2 (50.00%) inter-broker partition movements completed. 62/122 (50.82%) MB have been moved.
04:48:48  Inter-broker ... stopped. ... 1 tasks cancelled, ... 1 tasks dead, 0 tasks completed, 60 remaining data to move
```

Identical shape to the intra-broker stop, misreporting included — so review item 1
below is a shared upstream issue, not a divergence this PR introduces. For
contrast, an earlier inter-broker run whose stop arrived with *nothing* in flight
reported honestly (`3 tasks cancelled, 0 tasks dead, 1 tasks completed, 188
remaining data to move`), which is what makes the DEAD crediting visible as the
cause.

The two structural differences are both in the intra-broker path's favour and
should stay: checking the stop **third** records a move that completed in the same
tick as `COMPLETED` instead of rolling it back (inter-broker would re-submit the
original replica set, a real reverse move), and not rolling back *dead* tasks is
right for a log-dir move whose disk has gone. `pr2/review-comments.md` item 2.

## Review points

### 1. A stopped execution reports that all of the data was moved

The PR's stop path marks each in-flight task `DEAD`, and
`ExecutorState.numFinishedMovements()` is `DEAD + COMPLETED + ABORTED`, with
`finishedIntraBrokerDataMovement` credited the same way. So the stopped run ends
with:

```
6/6 (100.00%) intra-broker partition movements completed. 3342/3342 (100.00%) MB have been moved.
Intra-broker partition movements stopped. ... 6 tasks dead, 0 tasks completed, 0 remaining data to move
```

while the measured placement delta is **0 replicas** and the ~630 MB that had been
copied was thrown away. The two lines are adjacent in the log and contradict each
other.

The `remove_disks` run shows it even more sharply, because there the counters
disagree with each other inside a single stop:

```
1/3 (33.33%) intra-broker partition movements completed. 552/1661 (33.23%) MB have been moved.
Intra-broker partition movements stopped. ... 2 tasks cancelled, ... 1 tasks dead, 0 tasks completed
```

"0 tasks completed" and "1/3 completed, 552 MB moved" are consecutive lines about
the same three tasks, and the measured placement delta is 0 — not one byte was
relocated. The 552 MB is the DEAD task's `dataToMoveInMB` credited in full.

This arithmetic is upstream's and predates the PR (HARNESS.md records it for a
*failed* execution). What the PR changes is how often an operator meets it: before
this change a stop produced no `DEAD` intra-broker tasks at all, so the 100% line
was true. After it, **every** stopped intra-broker execution reports 100% of the
data moved. `remainingIntraBrokerDataToMoveInMB` reading 0 in the "stopped"
summary has the same cause. Worth either excluding stopped tasks from the finished
counters, or saying "finished (incl. dead)" in that line.

### 2. The `getCurrentReplicaLogDir() == null` guard is shadowed by a live NPE

`cancelIntraBrokerReplicaMovements` carefully skips a task whose current log dir is
unknown:

```java
if (info == null || info.getCurrentReplicaLogDir() == null) {
  LOG.warn("Skip cancelling task {} because the current logdir of the replica is unknown.", task);
```

The state that guard is written for is "the replica's own log dir went offline".
Measured directly against Kafka 3.7.2 with `pr2/admin/LabReplicaDirs.java`, with
`b1/d4` chmod-000'd:

```
idle-3-1                 COMPLETED  current=null (lag -1)  future=null (lag -1)
idle-4-1                 COMPLETED  current=null (lag -1)  future=null (lag -1)
__consumer_offsets-1-1   COMPLETED  current=null (lag -1)  future=null (lag -1)
idle-3-2                 COMPLETED  current=/var/lib/kafka/d4 (lag 0)  future=null   (a healthy broker, for contrast)
```

So `describeReplicaLogDirs` **completes successfully with every field null** — it
does not throw. `ExecutorAdminUtils.getLogdirInfoForExecutionTask` only drops a
task from its map when the per-replica future *throws*, so the task is still in
`logdirInfoByTask`, with a null current log dir. And the branch evaluated *before*
the new stop branch is

```java
} else if (ExecutionUtils.isIntraBrokerReplicaActionDone(logDirInfoByTask, task)) {
```

whose body is `logdirInfoByTask.get(task).getCurrentReplicaLogDir().equals(...)`
— an NPE on exactly that input.

Reproduced live (`./pr2/run.sh 4`, `pr2/runs/s4-dead-source-disk-{pr,base}.json`):
a `remove_disks` of `b1/d2` with the throttle at 2 MB/s, the **source** disk
chmod-000'd one second into the first move, and the stop fired five seconds later.

```
21:08:43 ERROR User task 5c2eee8d...: Executor got exception during execution
java.lang.NullPointerException: Cannot invoke "String.equals(Object)" because the return value of
  "...DescribeReplicaLogDirsResult$ReplicaLogDirInfo.getCurrentReplicaLogDir()" is null
    at ...ExecutionUtils.isIntraBrokerReplicaActionDone(ExecutionUtils.java:712)
    at ...Executor$ProposalExecutionRunnable.waitForIntraBrokerReplicaTasksToFinish(Executor.java:2000)
    at ...Executor$ProposalExecutionRunnable.intraBrokerMoveReplicas(Executor.java:1699)
21:08:43 Execution failed: ... total time used: 10088ms
```

So for this input the new stop branch is never evaluated at all: the execution
dies at the branch before it, no task is marked `DEAD`, nothing is rolled back,
and `hot-3`'s future replica is left orphaned on `b1/d4` — 25 MB of a move that
Cruise Control has stopped tracking. And it is not inert: when the disk was
restored (which restarts the broker) Kafka **finished that move by itself**, so
`hot-3` ended up on d4, the destination of a plan that had been stopped and whose
execution had failed. That is the "an interrupted move resumes unsupervised"
property from HARNESS.md, and a successful rollback is precisely what prevents it.

Both of the underlying facts are pre-existing — `ExecutionUtils` and
`getLogdirInfoForExecutionTask` are untouched by this PR, and the base build fails
identically on the same injection — so this is not a regression. But this PR is
the first code that *cares* about a null current log dir, so it is the natural
place to make the guard real: either have `getLogdirInfoForExecutionTask` drop an
entry whose `getCurrentReplicaLogDir()` is null (which also makes
`maybeMarkTaskAsDead`'s `!containsKey` test fire, as its "destination disk is
down" message intends), or null-guard `isIntraBrokerReplicaActionDone`. Until one
of those lands, the PR's own `Skip cancelling task ...` warning can only be
reached from the unit test, which builds `logdirInfoByTask` by hand.

### 3. The rollback-wait loop has no timeout

`rollbackStoppedIntraBrokerReplicaTasks` loops until every cancelled task reports
no future replica, sleeping `execution.progress.check.interval.ms` between checks,
with no attempt budget and no deadline. In every run here the first check already
found the future replicas gone — `ReplicaManager.alterReplicaLogDirs` removes the
future log synchronously under `replicaStateChangeLock`, so the loop exits before
its first sleep, and the 6.1 s stop→idle above includes zero iterations of it.
But the loop is the one place a stop can still hang indefinitely, which is the
property the PR otherwise removes; the inter-broker path it mirrors has the same
shape, so this is a consistency question rather than a regression.

### 4. A small race between the snapshot and the cancellation

`logDirInfoByTask` is read once at the top of the progress-check iteration, and
`rollbackStoppedIntraBrokerReplicaTasks` is called after the whole task loop and
after `sendSlowExecutionAlert`. If a move completes inside that window, the
snapshot's "current" log dir is the *source*, the replica is already on the
*destination*, and the cancellation becomes a genuine new move back to the
source — untracked, since the task has just been marked `DEAD`, and waited on by
the loop above until it finishes. The window is milliseconds and was not hit in
these runs; re-describing immediately before cancelling, or dropping tasks whose
future replica is already gone, would close it.
