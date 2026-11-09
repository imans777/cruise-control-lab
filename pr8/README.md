# PR #8 — ignore capacity-config disks Kafka does not have, and drop a failed disk's capacity

[imans777/cruise-control#8](https://github.com/imans777/cruise-control/pull/8), head
`0114606a`, merge base `b2bea48e`. Resolves
[cruise-control-for-kafka#2235](https://github.com/cruise-control-for-kafka/cruise-control/issues/2235).

Tested on the `stacked` profile, 2026-10-23, after the review comments of
2026-10-14 were addressed (`f1b116a`, `8b8c1fe`, `0114606`).

```bash
./pr8/run.sh          # the scenarios, as a numbered list
./pr8/run.sh 1        # run one
./pr8/check.py        # just read the disk model on :9090 against Kafka's own log dirs
./pr8/run.sh reset    # every disk back, default capacity, PR build on :9090
```

## Four builds, because two halves of the PR had to be separated

| build | sha | what it is |
|---|---|---|
| `base` | `b2bea48e` | PR #8's exact merge base (shared with PR #2 and #10) |
| `pr` | `0114606a` | PR #8 head |
| `nogoalfix` | `76f189e7` | PR #8 with **only** the `IntraBrokerDiskCapacityGoal` change reverted. Lab-only, never pushed |
| `rebased` | `117bb801` | the four commits rebased `--signoff` onto upstream main `3cb54bb0` — what gets submitted |

`nogoalfix` exists because the PR does two things that look independent and are not:
it drops a failed disk's capacity, **and** it changes what
`IntraBrokerDiskCapacityGoal#initGoalState` compares. The unit tests say the second
is needed; this build proves it against a real cluster (scenario 5).

`./apis.sh` answers "no endpoint" for this PR — it changes the model, the monitor and
one goal, and adds no parameter. The endpoints to test are therefore the four that
build a cluster model **with disk information**: `rebalance?rebalance_disk=true`,
`remove_disks`, `demote_broker?brokerid_and_logdirs=`, and
`load?populate_disk_info=true`. Nothing else can know a log dir exists.

## 1-2. A capacity-config disk that Kafka does not have

`pr8/capacity-phantom.json` gives broker 1 a fifth log dir, `/var/lib/kafka/d5`, that
is not in its `log.dirs`; brokers 2 and 3 are the control.

| | base `b2bea48e` | PR `0114606a` / rebased |
|---|---|---|
| `d5` in the model | `ALIVE`, 0 MB, 0 replicas | absent |
| broker 1 `DiskCapacityMB` | **50000** | **40000** |
| broker 1 `DiskPct` | 4.41% | 5.54% |
| WARN | — | `Ignoring disk /var/lib/kafka/d5 on broker 1, which exists in the broker capacity config but not in Kafka logdirs [...]` |
| `rebalance_disk` plan, broker 1 AFTER | `d1 1100.6`, **`d5 562.5`** | `d1 547.6  d2 391.2  d3 655.1  d4 620.7` |

The last row is the bug, in one line: the base build's plan **moves a 562 MB `big`
replica onto a log directory that does not exist**, and reports a balanced layout
because it averaged over five disks. The PR's plan spreads the same replicas over the
four real ones.

The WARN is emitted once per missing disk **per disk-info model build** — two per
scenario run here (one for `/load`, one for the rebalance). For the
infrastructure-as-code case this PR is written for the condition is permanent, so the
line repeats for as long as the disk stays out of `log.dirs`.

## 3. What that plan does when it runs

The only `dryrun=false` scenario, and it was chosen to move **no real data**: on the
base build, `remove_disks` on broker 1's `d2` sends *all six* of its replicas to `d5`,
so every task must fail.

```
WARN Encounter exception org.apache.kafka.common.errors.LogDirNotFoundException:
     The user-specified log directory is not found in the broker config.
     when trying to execute task {EXE_ID: 4, INTRA_BROKER_REPLICA_ACTION(1), {hot-4, ...
```

All six were marked `DEAD`, one per 10 s progress tick
(`concurrent_partition_movements_per_broker` = 1), and the layout of broker 1 came back
byte-identical. What the operator was told, meanwhile:

```
1/6 (16.67%) intra-broker partition movements completed.  63/386 (16.32%) MB have been moved.
...
6/6 (100.00%) intra-broker partition movements completed. 386/386 (100.00%) MB have been moved.
```

**A rebalance that moved zero bytes reported 100% complete, twice over** — in task
count and in MB. `numFinishedIntraBrokerPartitionMovements()` is `COMPLETED + DEAD +
ABORTED` and `updateDataMovement` credits the bytes on `DEAD`, so a dead task is
indistinguishable from a done one in the progress line. That is upstream behaviour, not
this PR's (see the PR #2 notes), but it is what makes the phantom disk expensive: the
only sign that nothing happened is the WARN, and `deadIntraBrokerPartitionMovement` in
the verbose executor state while the execution is still running.

## 4. A disk Kafka reports as FAILED, default capacity

`./faildisk.sh 3 d1` — 1663 MB, the three `big` replicas, which go offline.

| | base | PR |
|---|---|---|
| broker 3 state | `BAD_DISKS` | `BAD_DISKS` |
| broker 3 `DiskCapacityMB` | **40000** (still counts the dead 10000) | **30000** |
| broker 3 `DiskPct` | 5.55% | **7.40%** |

This is the item handed over from PR #3, reproduced: the review there saw 5.26% where
7.02% was true, and the same arithmetic appears here as 5.55% against 7.40%.

## 5. The same failure with the capacity declared close to the real usage

`pr8/capacity-tight-b3.json` declares broker 3 as `d1 2200, d2..d4 600` against a live
layout of `d1 1663, d2 393, d3 115, d4 51` (2221 MB total). Sized so that with four
disks alive every build passes (`3200 >= 2221`), and with `d1` failed the goal's limit
becomes `1800 x 0.8 = 1440` — which the broker's **total** load exceeds and its
**alive-disk** load does not. All three builds, same cluster, same minute:

| build | broker 3 `DiskCapacityMB` | `DiskPct` | `rebalance?rebalance_disk=true` |
|---|---|---|---|
| `base` | 4000 (counts the dead 2200) | 55.68% | 200, 5 proposals |
| `nogoalfix` | 1800 | 124.31% | **500** `[IntraBrokerDiskCapacityGoal] Insufficient disk capacity at broker 3 (Utilization 2237.65, Allowed Capacity 1440.00)` |
| `pr` | 1800 | 123.68% | 200, 5 proposals |
| `rebased` | 1800 | 123.05% | 200, 7 proposals |

So **the goal change is load-bearing**: drop the failed disk's capacity without it and
`rebalance_disk` stops working on exactly the broker that needs it — the one with a
failed disk. The measured `Allowed Capacity 1440.00` is the predicted `1800 x 0.8` to
the cent, and the `Utilization 2237.65` is the broker's load with the offline replicas
of the dead disk still in it.

`DiskPct` above 100% is the documented consequence, not a defect: the offline replicas
are still in `DiskMB` and their disk is no longer in `DiskCapacityMB`. They need
`fix_offline_replicas`, which is an inter-broker operation this goal cannot perform.

## 6. A failed log dir that the capacity config does not list at all

`pr8/capacity-no-b3d4.json` omits `d4` from broker 3's entry, with `b3/d4` already
failed. (The disk must be failed *first*: a live log dir missing from the capacity
config makes `ClusterModel.createReplica` throw `Missing disk information` on every
build — a different, pre-existing error.)

| | base | PR |
|---|---|---|
| `load?populate_disk_info=true` | **500** | 200 |
| `rebalance?rebalance_disk=true` | **500** | 200, 3 proposals |
| the error | `KafkaCruiseControlException: java.lang.NullPointerException: Cannot invoke "Disk.setState(...)" because the return value of "Broker.disk(String)" is null` | — |
| broker 3 | — | `DiskCapacityMB 30000`, `DiskPct 7.41%`, `d4` present as a dead disk |

Every disk-level endpoint is dead on the base build in this state. One missing line in
a capacity file is enough.

## 7. The other two disk-info endpoints, with a failed disk present

With `b3/d1` failed: `remove_disks` on `b1/d2` and `demote_broker` on `b3/d2`,
`dryrun=true`, both builds.

| | base | PR |
|---|---|---|
| `remove_disks` | 200, 6 intra-broker moves (393 MB) | 200, 6 intra-broker moves (398 MB) |
| `demote_broker` by logdir | 200, 3 leadership moves | 200, 3 leadership moves |
| broker 3 capacity / pct | 40000 / 5.56% | 30000 / 7.44% |

Only the capacity differs. Nothing in the failed-disk path breaks the other two
endpoints that build a disk-info model.

## 8. Control

Default capacity, nothing failed, nothing phantom: both builds produced **identical
plans** — 6 intra-broker moves, 3342 MB, the same two proposals, and the same
capacities on every broker. The PR does nothing when there is nothing to ignore.

## Things established while reading the code

- **`removeDisk`'s "must be empty" guard is unreachable in production.**
  `LoadMonitor.clusterModel()` calls `getReplicaPlacementInfo` at line 523 and
  `populatePartitionLoad` — which creates the replicas — at line 530, and that is the
  only production call site. So `Broker#removeDisk`'s `IllegalStateException` and the
  "no replica is placed yet" comment on the `markDiskDead` branch are both correct.
- **A `DEMOTED` disk is not a hole in the new `initGoalState`.** It skips every disk
  that is not `isAlive()`, and `DEMOTED` is not alive — but `Disk.State.DEMOTED` is set
  only inside `DemoteBrokerRunnable#setDemoteState`, on that request's own throwaway
  model, and that path runs `PreferredLeaderElectionGoal` alone. No disk is ever
  `DEMOTED` when `IntraBrokerDiskCapacityGoal` runs.
- **The capacity file is still the wrong place to express a dead disk** (as PR #10's
  notes say): the dead disk must stay listed, because `Broker.java` builds the `Disk`
  object from that entry and the aliveness comes from Kafka's own report. This PR does
  not change that — it changes what the *model* does with the entry afterwards.

## 10-12. Inter-broker: the path this PR cannot reach

Asked after the submission: does an inter-broker movement behave accurately when the
**destination** has a failed disk, or loses one mid-flight? Scenarios
`./pr8/run.sh 10` (dry runs), `11` (destination already failed) and `12` (fails
mid-copy).

**The PR cannot reach this path at all.** `getReplicaPlacementInfo` has one production
call site, `LoadMonitor.clusterModel()` line 523, guarded by
`populateReplicaPlacementInfo`. When that is false, `Broker`'s constructor sets
`_diskByLogdir = Collections.emptySortedMap()` — the broker has **no disks**,
`describeLogDirs` is never called, and nothing can learn that a log dir failed. Only
four requests pass it true: `rebalance?rebalance_disk=true`, `remove_disks`,
`demote_broker?brokerid_and_logdirs=`, and `load?populate_disk_info=true`. Plain
`rebalance`, `add_broker`, `remove_broker`, `fix_offline_replicas` and `proposals` all
build a diskless model. Cruise Control says so itself in a goal error:

```
Broker[id=3,rack=r3,state=BAD_DISKS,replicaCount=18,logdirs=[]]
```

Note what that line also shows: the diskless model **does** know the broker is
`BAD_DISKS` and which replicas are offline — that comes from cluster metadata, not from
`describeLogDirs`. Only the capacity consequence is missing.

**So the PR leaves one broker with two capacities.** One Cruise Control, one broker, the
same second, with `b3/d1` (10000 MB of 40000) failed:

| asked how | b1 | b2 | b3 |
|---|---|---|---|
| `load?populate_disk_info=true` | 40000, 5.52% | 40000, 5.58% | **30000, 7.42%** |
| `load` | 40000, 5.52% | 40000, 5.58% | **40000, 5.56%** |

Before this PR both views said 40000; it fixes the disk-aware one and leaves the other
as it was. That is not a regression, but it is worth knowing which way the remaining
error points: the inter-broker `CapacityGoal` reads `broker.capacityFor(DISK)`, so it
believes it may fill broker 3 to `0.8 x 40000 = 32000 MB` where only
`0.8 x 30000 = 24000 MB` exists — **8 GB of headroom that is not there** — and the
damaged broker reports **5.56% full instead of 7.42%**, i.e. *emptier than it is*, which
makes it a more attractive destination than its healthy peers. Closing that would mean
calling `describeLogDirs` on the diskless path too, which is a design question for
upstream, not a fix this PR can smuggle in.

**Measured, with the destination's disk already failed** (scenario 11, `hot` moved via
`ReplicaDistributionGoal` after `pr29/displace.py --target 1`): Cruise Control planned
3 inter-broker moves (199 MB) and chose **broker 3 as the destination for two of them**
with `b3/d1` offline. The copy then proceeded normally — Kafka placed the incoming
replica on a surviving log dir, `b3/d4/hot-6`, and it reached full size. So the
*execution* is unaffected by the failed disk; the inaccuracy is confined to capacity
planning. The run was stopped before all three moves finished (the cluster was wanted
back), and `stop_proposal_execution` left nothing behind: no pending reassignment, no
broker- or topic-level throttle config.

**Not established: the mid-flight failure.** Scenario 12 is written and ready but has
not been run. Two traps it is already fixed for, both found the hard way: the plan must
be taken *after* the disk is failed (`dryrun=false` recomputes, so a dry run taken
before the failure is not the plan that runs), and the watcher must track every new
replica directory on the destination rather than the first — with
`concurrent_partition_movements_per_broker=1` the moves arrive one at a time, and
watching only the first arrival makes a progressing execution look stuck.

**Sizing a throttle needs the replica's real size, not its designed size.** The first
attempt used 3 MB/s, chosen from the `6 x C x W` floor for a 65 MB `hot` replica. The
replica was actually **214 MB**, because the Kafka 3.7.2 retention stall had been
re-triggered by the broker restarts of the earlier scenarios. Check
`kafka-log-dirs` for the real size before computing a throttle, or
`clear_retention_stall` first.

## Rebase and submission

`git rebase --signoff refs/remotes/upstream/main` applied all four commits with **no
conflicts** onto `3cb54bb0`, and the resulting diff is byte-identical to the
pre-rebase one. Upstream main still has `@RunWith(PowerMockRunner.class)` in
`AbstractKafkaSampleStoreTest`, so the fourth commit is still needed.

On the rebased branch: `checkstyleMain`, `checkstyleTest`, `spotbugsMain` and 54 tests
in 11 classes (`IntraBrokerGoalsWithFailedDiskTest`, `IntraBrokerRebalanceTest`,
`RemoveDisksTest`, `LoadMonitorTest`, `MonitorUtilsTest`, `AbstractKafkaSampleStoreTest`,
`ModelCompletenessRequirementsTest` and the `model` package) all pass. Scenario 9
re-runs the headline and the tight failed-disk case on that build and reproduces the
PR-head numbers.
