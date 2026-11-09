# Round 3 — two items left, on `91512e59` (not posted yet)

Round 2's five items re-tested on the rebuilt branch, on the same rig (3 brokers x 4
disks, JBOD on Kafka 3.7.2 KRaft, `disk.balance.threshold=1.4`,
`topics.excluded.from.partition.movement=__.*`), with broker 1's `/var/lib/kafka/d4`
failed for real (`KafkaStorageException`, 3 offline replicas) and broker 1 paused and
resumed:

| round-2 item | commit | result |
|---|---|---|
| 5. logdirs unpairable | `0a9a58a5` | **fixed** — maps keyed by broker id, unknown logdirs omitted, plaintext prints `1` not `1-null` |
| 4. dead broker hides disk rows | `7e7463c5` | **fixed** — `anyMatch`; 8 per-logdir rows in `/load`, 16 in a `remove_disks` response; the dead broker's utilization reads `DEAD`, not `-1.00` |
| 3. `remove_disks` on a failed disk | `a45f798e` | **fixed**, with one wart below |
| 1. one-shot drain | `91512e59` | **documented**, including the `cordoned.log.dirs` (KIP-1066) advice — behaviour unchanged, which is a fair call |
| 2. dead disk keeps its capacity | — | **still open**, see below |

`a45f798e` also fixed the capacity arithmetic a dead *bystander* disk skewed —
`futureUsage` and `remainingCapacity` now filter `Disk::isAlive` — and "Invalid log dirs
provided for broker N" now lists the broker's actual log dirs. Both were loose ends in
round 2's items 2 and 3.

## 1. A dead disk still keeps its capacity in the broker's total

```
GET /load?populate_disk_info=true
  broker 1 state=BAD_DISKS  DiskCapacityMB=40000.0  DiskPct=5.27
    d4: every metric DEAD              <- 3 alive disks, 30000 MB usable, so 7.02%
```

The comment added in `Broker#markDiskForRemoval` says *"The capacity of a dead disk is
not dropped here: remove_disks rejects dead disks, and ClusterModel#markDiskDead drops
the capacity of a disk that dies."* The first half now holds. The second half does not
reach production: `ClusterModel#markDiskDead` has exactly one caller in the tree, the
test helper `RandomCluster`. Every real failed log dir goes through
`MonitorUtils#getReplicaPlacementInfo`, which calls `Disk#setState(DEAD)` directly — that
sets the disk's own capacity to `-1` and leaves the broker, host, rack and cluster totals
untouched.

So while a disk is dead, `broker.capacityFor(DISK)` is still inflated by its configured
size, the reported `DiskPct` understates how full the broker is, and `DiskCapacityGoal`
— a default goal — will size the broker as if the dead disk could hold replicas. The
response states both views at once: `numAliveDisks: 11` beside a 12-disk capacity.

Routing that call through `ClusterModel#markDiskDead`, or subtracting in
`Disk#setState`, closes it. PR #8's new `removeDisk(...)` chain is the same shape and
would do as well. (PR #8 itself does not cover this: it drops disks `describeLogDirs`
does not report, and a failed disk *is* reported, with an error.)

## 2. Rejecting a dead disk is a 500

The new message is exactly right:

```
Cannot remove disk /var/lib/kafka/d4 of broker 1: the disk is DEAD, and replicas cannot
be moved off a failed disk to another disk of the broker. Offline replicas of broker 1:
[__consumer_offsets-1, idle-3, idle-4]. Move them to other brokers with
fix_offline_replicas, then take the disk out of the broker's log.dirs.
```

It arrives as **HTTP 500**, wrapped in `KafkaCruiseControlException`, because
`checkCanRemoveDisks` runs inside `workWithClusterModel()` rather than during parameter
parsing. Asking to remove a disk that is dead is a user error, and round 1's item 6 drew
exactly this line for a missing parameter (400). A caller cannot tell this apart from an
internal failure without reading the text.

Checking the target disks against the cluster model cannot happen at parse time, so this
probably means mapping `IllegalArgumentException` from the model-checking phase to 400,
or raising `UserRequestException` there instead.

Worth noting for the round-2 item that asked for an explicit decision about offline
replicas: `topic_configuration` already refuses outright —
`IllegalStateException: Topic partition idle-4 has offline replicas on brokers [1]` —
while `remove_disks` on an *alive* disk proceeds with offline replicas elsewhere on the
broker. Whichever way that goes, the two endpoints disagree today.
