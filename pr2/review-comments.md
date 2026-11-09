# PR #2 — review notes

Run on a real three-broker, four-log-dir Kafka 3.7.2 cluster under load, PR head
`02ba9cfb` against its exact merge base `b2bea48e`. Evidence in `pr2/runs/`,
method in `pr2/README.md`.

The branch has since been rebased onto upstream `main` (`3cb54bb0`), item 1 has
been fixed on it, and it was submitted upstream as
[#2453](https://github.com/cruise-control-for-kafka/cruise-control/pull/2453);
head is now `bc3b1898`. The measurements below were all taken on
`02ba9cfb`, and `builds/cc-pr2` is still pinned there so they stay reproducible --
`builds/cc-pr2-fix` is the rebased branch with the fix.

The change does what it says, and it does it cleanly: stopping an execution with
six 557 MB log-dir moves in flight (~100 MB copied each) reached idle in **6.1 s**
with **0 of 39 replicas** on a different log dir and no future-replica directory
left on any disk, against **311 s** and **6 of 6 replicas moved** on the base
build. It also removes a real hang — see the note at the bottom. One item below
asks for a change; the rest is context I think is worth having on the PR.

---

## 1. The new `getCurrentReplicaLogDir() == null` guard cannot be reached, because an NPE fires first

> **Status: fixed on the branch** (2026-10-23, commit `1b52cb4e`, after rebasing onto
> `fc85868e`). `getLogdirInfoForExecutionTask` now omits a replica whose current
> logdir cannot be resolved, with a unit test that fails without the change. The
> item is kept here because it is the reasoning behind the commit.

`cancelIntraBrokerReplicaMovements` guards the case where the replica's current
log dir is unknown:

```java
ReplicaLogDirInfo info = logdirInfoByTask.get(task);
if (info == null || info.getCurrentReplicaLogDir() == null) {
  LOG.warn("Skip cancelling task {} because the current logdir of the replica is unknown.", task);
  continue;
}
```

The state that guard describes is "the log dir holding this replica went offline".
I went looking for it on the cluster and it is not reachable from here, because
the branch evaluated two positions earlier in the same loop throws first.

**Why.** `AdminClient.describeReplicaLogDirs()` does not fail for a replica whose
log dir is offline — it **completes successfully with every field null**.
`KafkaAdminClient` skips any log dir whose error is `KafkaStorageException` and
then completes each requested replica from a map pre-seeded with an empty
`ReplicaLogDirInfo`. Measured directly against Kafka 3.7.2 with a small
AdminClient reader, with one log dir `chmod 000`'d (`pr2/admin/LabReplicaDirs.java`):

```
idle-3-1                 COMPLETED  current=null              future=null     <- offline dir
__consumer_offsets-1-1   COMPLETED  current=null              future=null     <- offline dir
idle-3-2                 COMPLETED  current=/var/lib/kafka/d4 future=null     <- healthy broker, for contrast
```

So `getLogdirInfoForExecutionTask` keeps the task — it only drops one when the
per-replica future *throws* — and the task arrives in the loop with a null current
log dir. The branch before the new one is then

```java
} else if (ExecutionUtils.isIntraBrokerReplicaActionDone(logDirInfoByTask, task)) {
```

whose body is `logdirInfoByTask.get(task).getCurrentReplicaLogDir().equals(...)`,
i.e. an NPE on exactly that input.

**Measured.** `remove_disks` of a log dir holding six replicas, throttled to
2 MB/s, with that same log dir taken away one second into the first move and the
stop sent five seconds later:

```
ERROR User task 5c2eee8d-...: Executor got exception during execution
java.lang.NullPointerException: Cannot invoke "String.equals(Object)" because the return value of
  "...DescribeReplicaLogDirsResult$ReplicaLogDirInfo.getCurrentReplicaLogDir()" is null
    at ...ExecutionUtils.isIntraBrokerReplicaActionDone(ExecutionUtils.java:712)
    at ...Executor$ProposalExecutionRunnable.waitForIntraBrokerReplicaTasksToFinish(Executor.java:2000)
    at ...Executor$ProposalExecutionRunnable.intraBrokerMoveReplicas(Executor.java:1699)
Execution failed: ... total time used: 10088ms
```

No task was marked `DEAD`, nothing was rolled back, and the in-flight move's future
replica was left orphaned on the destination disk. It was not inert either: when
the disk came back (which restarts the broker) **Kafka finished that move by
itself**, so the replica ended up on the destination of a plan that had been
stopped and whose execution had failed.

**This is not a regression** — `ExecutionUtils` and `getLogdirInfoForExecutionTask`
are untouched by this PR, and `b2bea48e` fails identically on the same injection
(same `ExecutionUtils.java:712`, only the `Executor.java` line number differs). I
am raising it here because this PR is the first code that *cares* about a null
current log dir, and because the guard it adds is the fix for a case the code
cannot currently get to.

**Suggestion**, either one:

```java
// in ExecutorAdminUtils.getLogdirInfoForExecutionTask
ReplicaLogDirInfo info = entry.getValue().get(...);
if (info.getCurrentReplicaLogDir() == null) {
  LOG.warn("Replica {} has no current logdir; its log dir is likely offline.", entry.getKey());
  continue;                       // leave the task out of the map
}
logdirInfoByTask.put(taskByReplica.get(entry.getKey()), info);
```

or null-guard `isIntraBrokerReplicaActionDone`. The first is slightly better
because it also makes `maybeMarkTaskAsDead`'s `!logdirInfoByTask.containsKey(task)`
test fire, which is what its "because the destination disk is down" message
already claims to do. Worth a unit test built from a `ReplicaLogDirInfo` with a
null current dir, since the existing `ExecutorAdminUtilsTest` constructs
`logdirInfoByTask` by hand and so passes either way.

**Effort: small.** Three lines plus a test.

## 2. The stop path is faithful to the inter-broker one — including the one place I would leave it different

I checked this deliberately, because "make intra-broker behave like inter-broker"
is the whole point of the change. Everything that matters is the same:

| | inter-broker (unchanged) | intra-broker (this PR) |
|---|---|---|
| state a stopped in-flight task is put in | `markTaskDead` | `markTaskDead` |
| reported in `Finished tasks:` as | `. [Stopped: [...]]` | `. [Stopped: [...]]` |
| rollback waits for completion | yes, no timeout | yes, no timeout |
| "...movements stopped" summary keyed on | `_stopSignal` | `_stopSignal` (fixed by this PR) |
| re-execution suppressed while stopping | implicitly (nothing finishes → no retry) | explicitly (`if NO_STOP_EXECUTION`) |

Two structural differences, and I would keep both as they are:

**(a) Where the stop check sits in the task loop.** Inter-broker tests
`_stopSignal` **first**, before "was the topic deleted?" and "is the task done?".
This PR tests it **third**, after both. The intra-broker order is the safer one: a
move that completed during the same progress tick as the stop is recorded
`COMPLETED` instead of being marked `DEAD` and rolled back. On the inter-broker
path the equivalent task gets `submitReplicaReassignmentTasks` with its *original*
replica set, which on an already-completed reassignment is a real reverse move. I
have not managed to land a task in that window (it is milliseconds wide), so this
is a code reading, not a measurement — but it is a reason to prefer this PR's
order, not to match the other one. A one-line comment saying the ordering is
deliberate would stop a future reviewer "fixing" it.

**(b) Dead tasks are not rolled back, only stopped ones.**
`handleDeadInterBrokerReplicaTasks` cancels both `deadInterBrokerReplicaTasks` and
`stoppedInterBrokerReplicaTasks`; `rollbackStoppedIntraBrokerReplicaTasks` only
takes the stopped ones. That is right for a log-dir move — a task that died because
its disk died has nothing to roll back to, which is the same null current log dir
as item 1 — and it matches the base build's behaviour for dead intra-broker tasks.
Worth one sentence in the javadoc so the asymmetry reads as a decision.

A nit while in there: `handleDeadInterBrokerReplicaTasks` sanity-checks that every
task it is about to cancel is in state `DEAD` and throws otherwise.
`rollbackStoppedIntraBrokerReplicaTasks` has no equivalent; adding it would be two
lines and would catch a future caller that forgets `markTaskDead`.

## 3. A stopped execution reports that all of the data was moved — and this is NOT specific to intra-broker

Worth stating explicitly because it is the first thing an operator sees after
stopping, and because I expected it to be a difference between the two paths and it
is not.

After the stop, the intra-broker run logs:

```
6/6 (100.00%) intra-broker partition movements completed. 3342/3342 (100.00%) MB have been moved.
Intra-broker partition movements stopped. ... 6 tasks dead, 0 tasks completed, 0 remaining data to move
```

with a measured placement delta of **0 replicas** — the ~630 MB that had been
copied was discarded. The `remove_disks` run contradicts itself inside one stop:

```
1/3 (33.33%) intra-broker partition movements completed. 552/1661 (33.23%) MB have been moved.
Intra-broker partition movements stopped. ... 2 tasks cancelled, ... 1 tasks dead, 0 tasks completed
```

`ExecutorState.numFinishedMovements()` is `DEAD + COMPLETED + ABORTED` and
`updateDataMovement` credits `_finished...DataMovementInMB` on `DEAD` as well, so
a stopped task counts as moved data by definition.

**I measured the inter-broker path to check whether this PR diverges from it, and
it does not.** A throttled inter-broker rebalance stopped with one reassignment
genuinely in flight (~5 s into a ~40 s move):

```
04:48:05  User requested to stop the ongoing proposal execution.
04:48:08  Finished tasks: [{EXE_ID: 6, INTER_BROKER_REPLICA_ACTION, {hot-7, oldLeader: 2, [2, 1] -> [2, 3]}, DEAD}].. [Stopped: [6]]
04:48:08  1/2 (50.00%) inter-broker partition movements completed. 62/122 (50.82%) MB have been moved.
04:48:48  Inter-broker partition movements stopped. ... 1 tasks cancelled, ... 1 tasks dead, 0 tasks completed, 60 remaining data to move
```

Same `DEAD`, same `[Stopped: ...]`, same "50% moved" for a task that copied a few
MB and was then rolled back, same `0 tasks completed` two lines below it. (For
contrast, an earlier run where the stop arrived with *nothing* in flight reported
honestly: `3 tasks cancelled, 0 tasks dead, 1 tasks completed, 188 remaining data
to move`.)

So this is one upstream accounting issue on both paths, not something to fix in
this PR — it is the same thing as item 3 of the PR #1 review. What this PR does
change is **how often an operator meets it**: before this change a stop produced
no `DEAD` intra-broker tasks at all, so the 100% line was true; after it, every
stopped intra-broker execution reports 100% of the data moved. Either exclude
stopped/dead tasks from the finished counters, or word the line as
"finished (incl. dead)" — in a separate change covering both paths.

## Checked and clean

So the silence above is legible:

- **The cancellation mechanism itself.** `alterReplicaLogDirs` to a replica's
  *current* log dir does remove the future replica and does not start a new move on
  Kafka 3.7.2 — verified by hand with `kafka-reassign-partitions.sh` and no Cruise
  Control in the picture: the future directory was gone within 4 s, with no
  `-delete` directory left and the replica still on its original dir.
- **The rollback is complete, not cosmetic.** An interrupted log-dir move's intent
  lives in the future-replica directory, so Kafka finishes it unsupervised at the
  next broker restart (seen in item 1). After a successful stop I restarted all
  three brokers: all 39 replicas still on their intended log dirs, no future
  directories. Nothing resumed because nothing was left to resume.
- **Batching.** Six concurrent moves across three brokers are cancelled in one
  `alterReplicaLogDirs` call and all six roll back together.
- **`remove_disks`** behaves the same as `rebalance?rebalance_disk=true`: stop with
  104 MB of a 557 MB move copied → idle in 3.0 s, 0 replicas moved, no leftovers.
- **Stop latency** is one `execution.progress.check.interval.ms`, floor and
  ceiling: `getClusterForExecutionProgressCheck()` sleeps it at the top of every
  iteration, so the future replicas keep growing for ~5 s after the stop is POSTed,
  and a stop fired 1 s in with nothing to roll back still took 10.2 s. Expected,
  and not worth changing.
- **The rollback-wait loop never had to iterate.** `ReplicaManager.alterReplicaLogDirs`
  removes the future log synchronously under `replicaStateChangeLock`, so the first
  re-describe already found them gone and the loop exited before its first sleep in
  every run. Its lack of a deadline matches the inter-broker loop it mirrors.
- **Repeated stops** are harmless (`stopExecution()` is a `compareAndSet`); extra
  `POST /stop_proposal_execution` calls during and after the stop both answered
  `200 "Proposal execution stopped."`.
- **The previously unreachable summary log.** On the base build the
  `inExecutionTasks().isEmpty()` test was always true by the time it ran — the
  preceding drain loop guarantees it — so "Intra-broker partition movements
  stopped." could never print. Keying it on `_stopSignal` is right and matches
  `interBrokerMoveReplicas()`.

## Worth adding to the PR description

The change also removes a hang that the description does not claim. On the base
build, my stopped execution finished four of six moves and then sat forever:
broker 1's two future replicas parked at `offsetLag 0` (the Kafka 3.7.x
stuck-future bug, KAFKA-16061), and because the intra-broker wait path has **no
timeout** — only `LEADER_ACTION` has one — the executor stayed
`STOPPING_EXECUTION` indefinitely and no further execution could be started. It
only ended because I restarted that broker by hand. On this PR the exposure is
gone for the stop case, because cancelling a future replica also clears a parked
one. That is a stronger motivation than "the two movement types behaved
inconsistently", and it is worth a line in the PR body.
