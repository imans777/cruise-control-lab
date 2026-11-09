# Round 2, on `581c605e`

The eight new commits close all eleven items from the [first round](https://github.com/imans777/cruise-control/pull/3#issuecomment-6135386931).
I re-checked them on a cluster rather than in the diff: `remove_disks` moves
`__consumer_offsets-0` off a disk it is emptying and reports `FIXED`; `goals=` is
accepted for `rebalance_disk` and a 400 naming `intra.broker.goals` for an inter-broker
goal; `unbalanced` reaches **0** after `IntraBrokerDiskUsageDistributionGoal(FIXED)`; a
bare `remove_disks` is a 400; `diskStatistics` is nested, with `numAliveDisks` and
`utilizationPct`; `DISKS` and `DISK USAGE` are separate lines; a `remove_disks` response
carries no broker-level block at all; and `/partition_load?populate_disk_info=true`
returns `leaderLogdir` / `followerLogdirs`. The one I could not reproduce is the `/load`
capacity failure, which needs a `-1`-only capacity file.

What follows is what the new state then turned up. Setup: 3 brokers x 4 disks on JBOD
(Kafka 3.7.2, KRaft), `disk.balance.threshold=1.4`,
`topics.excluded.from.partition.movement=__.*`, with an executed `remove_disks`, a disk
failed for real (its log dir made unwritable, so Kafka reports
`KafkaStorageException`) and a paused broker.

Each item says whether this PR introduced it. **Three of the five are upstream behaviour
this PR inherits** — they are here because this PR is what makes them visible or
reachable, not as blockers.

## 1. `remove_disks` leaves no trace, so the next `rebalance_disk` refills the disk

Observed: `remove_disks` executed on `1-/var/lib/kafka/d1` emptied it (0 replicas), and
the very next dry run put a replica straight back:

```
POST /rebalance?rebalance_disk=true&dryrun=true
  big-1: broker 1 /var/lib/kafka/d3 -> /var/lib/kafka/d1
```

A removed **broker** is remembered: the executor stamps it
(`Executor._latestRemoveStartTimeMsByBrokerId`), `removal.history.retention.time.ms`
keeps it for `TimeUnit.HOURS.toMillis(336)` = **14 days**, and with
`exclude_recently_removed_brokers` (default `true`) `RunnableUtils` turns that into
`OptimizationOptions.excludedBrokersForReplicaMove`, which every goal honours.

A removed **disk** has no equivalent at any layer: `markDiskForRemoval` is called only
in `RemoveDisksRunnable`, on that one request's cluster model, and `OptimizationOptions`
has no disk-level exclusion field at all (`_excludedTopics`,
`_excludedBrokersForLeadership`, `_excludedBrokersForReplicaMove`). So the emptied disk
comes back as an ordinary alive disk — and, being the least utilized disk on the broker,
it is the *first* place `IntraBrokerDiskUsageDistributionGoal` wants to fill.

**Not caused by this PR** (nothing in the diff touches the executor's history or the
exclusions), but `remove_disks` only became usable with this PR, so this is where the
gap starts to matter: an operator who drains a disk to pull it out of the machine gets
replicas written back onto it minutes later.

Suggestion: stamp removed logdirs the way removed brokers are stamped, reuse
`removal.history.retention.time.ms`, and add `excludedDisksForReplicaMove` to
`OptimizationOptions` (a `Map<Integer, Set<String>>`) that the intra-broker goals treat
as unavailable destinations. If that is out of scope, say so in REST-APIs.md: a
`remove_disks` is a one-shot drain with no memory, and the disk must be taken out of
the broker's `log.dirs` (or out of the capacity file) before the next rebalance.

## 2. A dead disk keeps its capacity in the broker's total

With `3-/var/lib/kafka/d4` failed (`KafkaStorageException`, 0 replicas) and the capacity
file still listing it at 10000 MB — which is the normal state, since nobody edits the
capacity config the moment a disk dies — the same response says both of these:

```
diskStatisticsBefore: numAliveDisks=11                      <- correct, d4 excluded
loadBeforeOptimization: broker 3 DiskCapacityMB=40000.0     <- counts the dead disk
                        DiskMB=2104.5  DiskPct=5.26         <- 2104.5/30000 = 7.02%
```

There are two ways to kill a disk in the model and only one keeps the books:

- `ClusterModel#markDiskDead` → `Rack` → `Host` → `Broker#markDiskDead`, which
  subtracts the disk's capacity from the broker, host, rack and cluster, and marks its
  replicas original-offline. **Production never calls it** — the only caller in the tree
  is the test helper `RandomCluster`.
- `Disk#setState(DEAD)` called directly, which sets that one disk's capacity to `-1` and
  nothing else. This is what `MonitorUtils#getReplicaPlacementInfo` does for every real
  failed log dir Kafka reports (line 404), next to the new `addDeadDisk` branch (line
  402).

So while a disk is dead, every broker-level DISK number is inflated by its configured
capacity: the reported `DiskPct`, and anything that reasons on `broker.capacityFor(DISK)`
— `DiskCapacityGoal` among them, which is a default goal. A broker with one dead disk
looks emptier than it is, and is a *more* attractive destination for inter-broker moves
than its surviving disks can hold.

The replicas are not affected: they are marked offline from Kafka's own metadata
(`isOriginalOffline=true, isCurrentOffline=true` was visible in a `fix_offline_replicas`
response for `__consumer_offsets-0`), and the broker is correctly `BAD_DISKS`. It is only
the capacity arithmetic that is skipped.

**Not introduced by this PR** — the `setState(DEAD)` call predates it. It belongs to this
PR because the PR is what makes the two views visible side by side: `numAliveDisks: 11`
and a 12-disk broker capacity, in one response. Either route the failed-logdir path
through `ClusterModel#markDiskDead`, or subtract the capacity in `Disk#setState` and drop
the unused model path.

Verified in the same run: `rebalance_disk` does **not** propose moving anything onto the
dead disk — 9 placements, none on `3-/var/lib/kafka/d4` — because every candidate loop in
`IntraBrokerDiskUsageDistributionGoal` and `IntraBrokerDiskCapacityGoal` is guarded by
`Disk::isAlive`, and the balance still reaches `unbalanced: 0` across the 11 alive disks.

**Not covered by PR #8.** That PR drops configured disks Kafka does **not report at all**
(`logdir -> !kafkaLogDirs.contains(logdir)` against the `describeLogDirs` key set) and
subtracts their capacity through a new `removeDisk(...)` chain — the case of a disk taken
out of `log.dirs`. A *failed* disk is still reported by `describeLogDirs`, with an error
(that is how Cruise Control knows to call it `DEAD` at all, and how
`/kafka_cluster_state` listed `{'3': ['/var/lib/kafka/d4']}`), so it is in that key set
and PR #8 leaves it alone. The two cases are complementary, and PR #8's `removeDisk`
chain — or the existing, unused `ClusterModel#markDiskDead` — is the natural vehicle for
this one.

## 3. `remove_disks` on a disk whose replicas are offline: allowed, and a silent no-op

Run against the dead disk itself — which is the obvious thing to reach for, "the disk is
gone, drain it" — the answer is a success with nothing in it:

```
POST /remove_disks?brokerid_and_logdirs=3-/var/lib/kafka/d4&dryrun=true&verbose=true
HTTP 200
[]
Optimization has 0 inter-broker replica(0 MB) moves, 0 intra-broker replica(0 MB) moves
```

Three replicas were still on that disk at the time. The response is indistinguishable
from "already empty", so an operator reasonably concludes the disk is drained and pulls
it.

Both reasons are sound in themselves, which is why this should be an error and not a
no-op:

- `IntraBrokerDiskCapacityGoal` sorts replicas with
  `ReplicaSortFunctionFactory.selectOnlineReplicas()` as its first selection function, so
  offline replicas are not candidates and the goal has nothing to move.
- Nothing *could* move them intra-broker anyway: an intra-broker move reads the data from
  the source log dir, and that log dir is exactly what failed. The only way back is to
  re-fetch the replica from another broker, i.e. `fix_offline_replicas`, an inter-broker
  operation.

Nothing gates the request either. `RemoveDisksRunnable` checks `sanityCheckDryRun`,
`sanityCheckBrokerPresence` for the target brokers, and `checkCanRemoveDisks`. The
cluster-wide guard `RunnableUtils#sanityCheckBrokersHavingOfflineReplicasOnBadDisks` only
throws in Kafka Assigner mode, and is wired into `proposals`, `add_broker` and
`remove_broker` — not `remove_disks`, nor `rebalance`. So a `remove_disks` also runs
happily while a *different* broker is down with 16 offline replicas, which is where the
`null` logdirs of item 5 come from.

Suggestion: fail the request when a disk to remove holds offline replicas, naming them
and pointing at `fix_offline_replicas`; and decide explicitly whether offline replicas
elsewhere in the cluster should block it (upstream does not, and that part is
pre-existing).

Tested, so not worth reporting as a risk: with a **dead** disk as the removal target,
`checkCanRemoveDisks` does not throw — the target's capacity is excluded from
`remainingCapacity` by construction. A dead *bystander* disk on the same broker does
contribute its model capacity of `-1` to that sum instead of its configured size, which
is wrong but harmless at this scale.

## 4. One dead broker hides every per-disk row of the plaintext load tables

With a broker down, `GET /load?populate_disk_info=true` prints only broker rows — no
`LOGDIR` column, no per-disk rows — even though the JSON response carries
`DiskState` for both healthy brokers. The same tables inside a `remove_disks` or
`rebalance_disk` response lose their disk rows too:

```
Current load:
          HOST         BROKER      RACK      DISK_CAP(MB)       DISK(MB)/_(%)_
UNKNOWN_HOST-0,             1,         ,             0.000,       2094.285/-1.00,
     localhost,             2,       r2,         40000.000,       2103.823/05.26,
     localhost,             3,       r3,         40000.000,       2097.032/05.24,
```

Cause, `BrokerStats#toString`:

```java
boolean hasDiskInfo = !_brokerStats.get(0).diskStatsByLogdir().isEmpty();
```

The flag for the whole table is read off **the first broker only**. A dead broker has no
disks in the model, and it sorts first (`UNKNOWN_HOST-0` before `localhost`), so one dead
broker turns the disk-level view off for every healthy broker in the response.
`anyMatch` instead of `get(0)` fixes it.

**Not introduced by this PR** — the line is upstream, last touched by *"Add support to
demote specific logdir of broker. (#665)"*, and this PR does not modify it. It is in
scope anyway: this PR adds the per-logdir `LEADER_NW_IN`/`FOLLOWER_NW_IN`/`NW_OUT`/
`PNW_OUT` columns to that very table, and a disk-level response that silently falls back
to broker level is exactly the failure this PR exists to remove.

While there: the dead broker's row reports `2094.285/-1.00` — a `-1.00` utilization
percentage from dividing by a 0 capacity. `DEAD` is already the convention one line
below, for dead disks.

## 5. `oldReplicaLogdirs` and `newReplicaLogdirs` cannot be read as pairs

The two lists this PR adds are each ordered like their own replica list — but the two
replica lists are not in the same order, so position *i* is a different broker in each.
From a `remove_disks` dry run with broker 1 down:

```json
"oldReplicas":        [1, 2, 3],
"oldReplicaLogdirs":  [null, "/var/lib/kafka/d4", "/var/lib/kafka/d4"],
"newReplicas":        [2, 1, 3],
"newReplicaLogdirs":  ["/var/lib/kafka/d3", null, "/var/lib/kafka/d4"]
```

Read positionally, that says broker 1 moves from nothing to `d3`. The actual move is
broker 2, `d4 -> d3`; broker 1 is the dead broker whose logdir is unknown, hence `null`.
The plaintext form of the same proposal is unambiguous because it pairs each logdir with
its broker:

```
{idle-3, oldLeader: 2, [2-/var/lib/kafka/d4, 1-null] -> [2-/var/lib/kafka/d3, 1-null]}
```

So the JSON should pair them as well — logdirs keyed by broker id, or each replica as an
object `{"broker": 2, "logdir": "..."}` — and a replica whose logdir is unknown is better
left out than rendered as `null`.

The execution itself is not affected, which is worth stating in the field's javadoc:
`ExecutionProposal` derives intra-broker moves from `newReplicas` entries that are not in
`_oldReplicas`, and `1-null` appears in both, so an offline replica produces no move.

**Introduced by this PR** (`oldReplicaLogdirs` / `newReplicaLogdirs` are new fields).
