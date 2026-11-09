Tested this end-to-end on a real JBOD cluster rather than just reading the diff:
3 Kafka 3.7.2 KRaft brokers, **3 log dirs each**, RF=2, four topics at different
load levels (plus an empty one), ~23 GB of data under sustained produce +
multiple consumer groups, with the hot leaders deliberately pinned onto one disk
of one broker. Cruise Control ran on the host from this branch.

**The goal works.** With `intra.broker.goals =
IntraBrokerDiskCapacityGoal, IntraBrokerDiskIORateDistributionGoal, IntraBrokerDiskUsageDistributionGoal`
it found the hotspot and fixed it, moving two of the three co-located `hot`
leaders off the loaded disk:

```
IntraBrokerDiskCapacityGoal             NO-ACTION
IntraBrokerDiskIORateDistributionGoal   FIXED
IntraBrokerDiskUsageDistributionGoal    VIOLATED

broker 1  I/O avg 7293 KB/s  limits [5324, 9263]
   d1  17700 OVER  ->  8229 ok
   d2   1478 under ->  6353 ok
   d3   2702 under ->  7298 ok
moves: hot-0 d1->d2, hot-1 d1->d3, cold-4 d3->d1   (+2 more on broker 3)
```

`hot-1 d1->d3` paired with `cold-4 d3->d1` is a real two-way swap, so the
`AbstractGoal#maybeSwapReplicaBetweenDisks` fix is doing its job.

Three things came up that I think are worth addressing.

---

### 1. `disk.balance.threshold` is shared, so the I/O band cannot be tuned independently

`initGoalState` derives the band from `resourceBalancePercentage(Resource.DISK)`,
i.e. `disk.balance.threshold`, which also drives
`IntraBrokerDiskUsageDistributionGoal` and `ClusterModelStats`. The PR lists this
as a known limitation, but in practice it was more than cosmetic — it blocked the
goal outright at the default value.

The space band is `±(threshold-1) × BALANCE_MARGIN` of the per-disk mean. At the
default `1.10` that is ±9%; on my ~3 GB disks that is **±270 MB, smaller than a
single 500 MB replica**. Every action the I/O goal could propose therefore
violated `IntraBrokerDiskUsageDistributionGoal`'s limit, and no amount of I/O
imbalance could be fixed. I had to raise `disk.balance.threshold` to `1.30` to
get any proposal at all — which simultaneously loosened the *I/O* band from ±9%
to ±27%, the opposite of what I wanted.

That coupling seems wrong in principle too: disk space drifts slowly, whereas
disk I/O swings minute to minute, so the two naturally want different
tolerances. Would you consider an `intra.broker.disk.io.balance.threshold` that
defaults to `disk.balance.threshold` for backwards compatibility?

### 2. Where the goal sits in `intra.broker.goals` decides whether it does anything

The new config comment says:

> To balance the estimated disk I/O rate among disks of each broker, add
> `com.linkedin.kafka.cruisecontrol.analyzer.goals.IntraBrokerDiskIORateDistributionGoal`

Read literally, "add" means append — which makes it the **lowest** priority goal.
With `Capacity, Usage, IORate` on the same cluster, the usage goal won outright:

```
IntraBrokerDiskCapacityGoal             NO-ACTION
IntraBrokerDiskUsageDistributionGoal    FIXED
IntraBrokerDiskIORateDistributionGoal   VIOLATED      <- no actions taken

broker 1 space:  d1 5456 -> 4396   d3 5456 -> 4341   d2 3114 -> 5289
```

5 movements, 4.2 GB — all of it levelling disk *space*, none of it I/O. The I/O
goal reported `VIOLATED` having been left nothing it could still do.

To be fair to the PR: that run had a genuine space imbalance (a Kafka retention
stall, see the note below), so the usage goal legitimately had work. But that is
exactly the point — a real cluster usually has *some* space imbalance, so a
reader who appends the goal as documented will often find it is effectively a
no-op. Suggest the config comment and the wiki say explicitly that the goal must
be ranked **above** `IntraBrokerDiskUsageDistributionGoal` if I/O balance is
meant to take precedence, and note the trade-off (in my I/O-first run the usage
goal ended `VIOLATED`, with broker 3's disks at 520/1609/3455 MB — you are
choosing I/O balance over space balance, which is the correct semantics, just
worth stating).

### 3. Minor: intra-broker proposals do not show log dirs

Not introduced here, but this PR makes intra-broker movement a first-class use
case, so it bites harder now. `ExecutionProposal.getJsonStructure()` emits only
broker ids, so every `rebalance_disk=true` proposal reads as a no-op:

```
hot-0   oldReplicas=[1, 2]  newReplicas=[1, 2]
hot-1   oldReplicas=[1, 3]  newReplicas=[1, 3]
```

Neither the JSON nor the plaintext output names the source or destination log
dir, and the per-logdir rows in the load tables only carry `DISK(MB)` and
`LEADERS/REPLICAS` — no network columns. To verify what the goal had actually
decided I had to reconstruct the five moves from the per-disk `DISK(MB)` deltas
between the "Current load" and "Optimized load" tables and recompute the I/O
myself. Including the logdirs in the proposal output (or per-disk NW columns in
the verbose load table) would make this goal much easier to operate and review.

---

### Testing notes for anyone reproducing on Kafka 3.7.x

Two Kafka-side problems, not PR problems, but they cost me a while and both
produce misleading results for *this* goal specifically:

- **`alterReplicaLogDirs` can silently never complete.** With many moves in
  flight, `ReplicaAlterLogDirsThread.updateReassignmentState`
  (`ReplicaAlterLogDirsThread.scala:119`, from `maybePromoteFutureReplica`)
  throws an NPE and the future replica is never promoted — the move stays pending
  indefinitely and re-issuing it does nothing. Restarting the broker completes it.
- **Log retention stalls after log-dir moves.** Replicas grew far past
  `retention.bytes` and stayed there (observed 2932 MB against a 500 MB cap,
  while the sibling replica on another broker sat at 527 MB). A broker restart
  cleared it within a minute. This matters because the resulting uneven replica
  sizes give `IntraBrokerDiskUsageDistributionGoal` real work, which then
  outranks the I/O goal (see point 2).

Also worth knowing when interpreting results: Cruise Control assigns a follower
the partition size reported by its **leader**, so a leader/follower size
divergence shows up as a per-disk space imbalance that `kafka-log-dirs` does not
corroborate. In one run the model saw broker 1 as 5456/5456/3114 MB where the
real segment bytes were an even 3453/3066/3102.
