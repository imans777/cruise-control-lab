# PR #3 review — manual testing on a real JBOD cluster

Tested on a 3-broker / 4-log-dir KRaft cluster under load (`stacked` profile,
`disk.balance.threshold=1.4`), A/B against this PR's exact merge base `24a555b6`.
Ordered by criticality. Captures in `pr3/runs/{pr,base}/`.

---

## 1. `remove_disks` cannot empty a disk holding an excluded topic — it should force-move

Removing a disk that holds a replica of a topic matched by
`topics.excluded.from.partition.movement` fails outright:

```
[IntraBrokerDiskCapacityGoal] Utilization (5.82) for disk
Disk[logdir=/var/lib/kafka/d1,state=ALIVE,capacity=0.000000,replicaCount=1]
on broker 1 is above capacity limit. Add at least 1 disk with a total capacity of 7.27.
```

`capacity=0.000000` is the mark-for-removal, `replicaCount=1` the replica that cannot
move. `remove_disks` should behave like `remove_broker` and move **everything** off the
target, exclusions included.

The mechanism is one predicate. `ReplicaSortFunctionFactory`:

```java
public static Function<Replica, Boolean> selectReplicasBasedOnExcludedTopics(Set<String> excludedTopics) {
  return r -> r.isOriginalOffline() || !excludedTopics.contains(r.topicPartition().topic());
}
```

An **offline** replica is exempt — that is how broker removal and broken-disk
self-healing force-move excluded topics. A disk marked for removal is still
`state=ALIVE`, so its replicas are not `isOriginalOffline()` and the filter blocks them.
`IntraBrokerDiskCapacityGoal` applies this filter unconditionally and nothing exempts a
disk being removed.

Fix, either way round:

- have `RemoveDisksRunnable` pass an empty excluded-topics set — it already knows the
  operation is "empty these disks", and it matches `remove_broker`'s semantics; or
- extend the predicate to exempt replicas on a disk marked for removal — this PR adds
  `Disk#isMarkedForRemoval()`, which is exactly the test needed.

How much this matters: with the default `topics.excluded.from.partition.movement=__.*`,
11 of the 12 disks in this cluster hold a `__consumer_offsets` or
`__CruiseControlMetrics` replica, so **only one disk in the whole cluster can be
removed at all.** Everything else in this PR's `remove_disks` output is unreachable
until this is fixed.

Also worth fixing while in there: the message above is the wrong branch. The accurate
one exists in the same loop —

```java
if (disk.isAlive() && isUtilizationOverLimit(disk)) { ...throw "above capacity limit", + ProvisionRecommendation(numDisks=1) }
if (_shouldEmptyZeroCapacityDisks && disk.capacity() == 0 && !disk.replicas().isEmpty()) { ...throw "Could not move all replicas from disk %s on broker %d" }
```

— but a marked disk has `capacity() == 0`, so `isUtilizationOverLimit` is trivially true
and the first branch always wins. The second message is only reachable when the disk is
dead. Testing both: a marked disk reports "above capacity limit / add at least 1 disk",
a dead disk reports "Could not move all replicas from disk /var/lib/kafka/d4". The
misleading branch also attaches `ProvisionRecommendation(UNDER_PROVISIONED, numDisks=1)`,
so a `remove_disks` request that cannot complete reports the cluster as
**under-provisioned** — that feeds provisioning automation, not just a reader.

## 2. `/load?populate_disk_info=true` cannot resolve capacity from the `-1` default

With a capacity file that relies only on `brokerId: -1` — the documented way to give
every broker the same capacity — the endpoint that shows the new per-log-dir columns
fails:

```
HTTP 500 BrokerCapacityResolutionException: Unable to resolve capacity of broker 1.
```

and `allow_capacity_estimation=true` on the request does **not** help, because
`LoadMonitor.clusterCapacity()` resolves with estimation disabled. Listing every broker
explicitly in the capacity file is the only workaround.

Upstream, not introduced here — but this PR's headline load-table columns
(`LEADER_NW_IN`, `FOLLOWER_NW_IN`, `NW_OUT`, `PNW_OUT`) are only reachable through
`populate_disk_info`, so in practice the feature is unusable on a `-1`-only config. For
contrast, `remove_disks` is unaffected: it resolves the `-1` default fine, and only
`allow_capacity_estimation=false` makes it refuse — which is the new parameter working
as intended.

## 3. The intra/inter rendering decision comes from config, so `remove_disks` can print the broker-level block

`OptimizerResult#isIntraBrokerGoal()` tests the goal **name** against
`intra.broker.goals`. But `RemoveDisksRunnable` does not take its goal from config:

```java
Goal intraBrokerDiskCapacityGoal = new IntraBrokerDiskCapacityGoal(true);
_goalsByPriority = new ArrayList<>(Collections.singletonList(intraBrokerDiskCapacityGoal));
```

So with

```properties
intra.broker.goals=com.linkedin.kafka.cruisecontrol.analyzer.goals.IntraBrokerDiskUsageDistributionGoal
```

a `remove_disks` request prints the full `AVG/MAX/MIN/STD` block this PR set out to
suppress, **plus** the `DISKS` line — same goal, same request, one unrelated config key
changed:

```
[     2 ms] Stats for IntraBrokerDiskCapacityGoal(FIXED):
AVG:{cpu: 2.100 networkInbound: 3007.170 networkOutbound: 6014.203 disk: 2071.460 ...}
MAX:{...}  MIN:{...}  STD:{...}
DISKS:{alive: 11 unbalanced: 11 aboveCapacityLimit: 0 ...}
```

Ask the goal, not the config: both intra-broker goals act on
`ActionType.INTRA_BROKER_REPLICA_MOVEMENT`, so an `isIntraBroker()` on `Goal` — or
having `RemoveDisksRunnable` declare the goals it constructed — makes the rendering
correct by construction and removes the need to thread `intraBrokerGoalNames` from
`GoalOptimizer` into `OptimizerResult`.

## 4. The disk endpoints should accept `goals`, and `remove_disks` should follow `intra.broker.goals` by default

```
POST /remove_disks?...&goals=IntraBrokerDiskUsageDistributionGoal
  -> HTTP 400 Unrecognized endpoint parameters in REMOVE_DISKS POST request: [goals].
```

Today neither disk endpoint takes a goal list: `rebalance_disk` hardcodes
`[IntraBrokerDiskCapacityGoal, IntraBrokerDiskUsageDistributionGoal]` in
`ParameterUtils.getGoals()` and rejects an explicit `goals=`, and `remove_disks`
hardcodes a single `IntraBrokerDiskCapacityGoal` in code. Both should accept `goals` as
a request parameter, and `remove_disks` should default to `intra.broker.goals` rather
than to one goal chosen in Java.

This is not only ergonomics — it is why the disk-balance line this PR adds to
`remove_disks` can never improve. The usage goal never runs, so the remaining disks are
never rebalanced:

| request | reported |
|---|---|
| remove 1 disk of 12 | `unbalanced disks 12 -> 11` (11 of the 11 remaining still unbalanced) |
| remove 1 disk on each of 3 brokers | `unbalanced disks 12 -> 9` (9 of 9 still unbalanced) |

With `intra.broker.goals` honoured, the usage goal would run after the capacity goal and
the number would mean what it looks like.

A related trap: dropping `IntraBrokerDiskCapacityGoal` from `intra.broker.goals` makes
`rebalance_disk` fail with `IllegalArgumentException: Goals
[IntraBrokerDiskCapacityGoal] are not supported`, because the hardcoded pair must still
appear in a configured list. Accepting `goals` and honouring the config would remove
that coupling too.

## 5. `numUnbalancedDisks` is reported against a wider band than the goal enforces

`DiskBalanceStats.compute` uses the raw `disk.balance.threshold` as a multiplier:

```java
double upperLimit = brokerDiskUtilization * balancePercentage;               // thr
double lowerLimit = brokerDiskUtilization * Math.max(0, 2 - balancePercentage);
```

while `IntraBrokerDiskUsageDistributionGoal` applies `BALANCE_MARGIN = 0.9` first:
`brokerUtil * (1 ± (thr-1)*0.9)`. At `thr=1.4` that is **±40% reported against ±36%
enforced**, so a disk between 1.36× and 1.40× of its broker average is reported
balanced while the goal still wants to move it.

The formula is upstream's — `ClusterModelStats` computed it this way and never reported
it — but this PR is what puts the number in front of users, so it is the right place to
either align the band with the goal's or document the difference.

## 6. `remove_disks` with no `brokerid_and_logdirs` answers 200 and does nothing

```
POST /remove_disks?dryrun=true                 -> HTTP 200, 0 moves, 0 proposals
POST /remove_disks?brokerid_and_logdirs=       -> HTTP 400 "begin 0, end -1, length 0"
```

The base build answers identically, so neither is from this PR:
`ParameterUtils.brokerIdAndLogdirs()` is documented "Default: An empty map", and the
empty-value case leaks a raw `StringIndexOutOfBoundsException` from
`e.substring(0, index)` with `index == -1`.

Still worth fixing here, for two reasons. This PR makes the no-op *look* like a real
operation: `verbose=true` is only accepted after this change, and with it a request that
removes nothing returns **10,530 bytes** including a
`Cluster load after removing disks {}` section. And `dryrun=false` is accepted too, so
on a cluster with a disk over `disk.capacity.threshold` it would execute real moves for
an empty target list. This PR already edits `RemoveDisksParameters`: make
`brokerid_and_logdirs` required, and validate each `brokerId-logdir` pair.

## 7. `diskStatistics` should be shaped like `statistics`, with AVG and MIN

The new block is a flat bag of nine keys mixing aggregates, identifiers and counters:

```json
"diskStatistics": {
  "maxDiskUtilizationBroker": 1, "maxDiskUtilizationPct": 6.247302045822144,
  "maxDiskUtilizationSpreadPct": 2.837481908798218, "maxDiskUtilizationSpreadBroker": 2,
  "maxDiskUtilizationLogdir": "/var/lib/kafka/d3", "numAliveDisks": 12,
  "numUnbalancedDisks": 1, "numDisksAboveCapacityLimit": 0,
  "diskUtilizationStDevPct": 1.0711293919294196
}
```

Every other resource in the same response is reported as `statistics`, keyed by
aggregate:

```json
"statistics": { "AVG": {"disk": 2072.03, ...}, "MAX": {...}, "MIN": {...}, "STD": {...} }
```

`diskStatistics` should follow it, which also fixes the two aggregates that are simply
missing — there is **no AVG** (and the broker average is what the band is centred on,
so you cannot see what the goal is working towards) and **no MIN**:

```json
"diskStatistics": {
  "AVG": {"utilizationPct": 4.21},
  "MAX": {"utilizationPct": 6.25, "broker": 1, "logdir": "/var/lib/kafka/d3"},
  "MIN": {"utilizationPct": 0.73, "broker": 2, "logdir": "/var/lib/kafka/d4"},
  "STD": {"utilizationPct": 1.07},
  "maxSpreadWithinBroker": {"pct": 2.84, "broker": 2},
  "numAliveDisks": 12, "numUnbalancedDisks": 1, "numDisksAboveCapacityLimit": 0
}
```

The three counters have no aggregate analogue, so they stay flat. Plaintext should
follow the same four-line shape as the existing block rather than one long `DISKS` line.

## 8. In a `remove_disks` response, `before -> after` counts two different disk sets

Removing one disk from each of three brokers, on a 12-disk cluster:

```
Disk balance (before -> after): unbalanced disks 12 -> 9, ...
[Stats for IntraBrokerDiskCapacityGoal]  DISKS:{alive: 9 unbalanced: 9 ...}
```

`12 -> 9` reads as "three disks were fixed". It is 12 unbalanced out of 12 before and
9 out of **9** after. Taking "before" prior to `markDiskForRemoval` is right — the
alternative hides the disk being removed — but the rendered line gives no hint of it,
and `numAliveDisks` appears only in the per-goal block.

Add `numAliveDisksBefore` / `numAliveDisksAfter` to the summary (additive, like the rest
of the change) so the denominator is visible. `rebalance_disk` is unaffected: both sides
are over the same 12 disks and `12 -> 0` means what it looks like.

## 9. The per-goal `DISKS` line reads as a verdict on the goal

```
Stats for IntraBrokerDiskCapacityGoal(NO-ACTION):     DISKS:{... unbalanced: 12 ...}
Stats for IntraBrokerDiskUsageDistributionGoal(FIXED):DISKS:{... unbalanced:  0 ...}
```

`unbalanced: 12` next to `NO-ACTION` reads as "this goal left 12 disks unbalanced".
It is correct — `GoalOptimizer` stores `clusterModel.getClusterStats(...)` **after**
`goal.optimize(...)`, and the capacity goal does not balance anything, its own criterion
`aboveCapacityLimit: 0` being satisfied — and the two lines together usefully show
12 → 0 across the goal order. But nothing in the output says that. Either say it in
`REST-APIs.md` and the `optimizations` javadoc, or print per goal only the metrics that
goal optimizes.

## 10. `pp` is undocumented, and the JSON calls percentage points `Pct`

`maxSpreadWithinBroker: 16.62pp` and `utilizationStDevFromBrokerAvg: 7.02pp` are
percentage **points** of disk utilization: broker 1's fullest disk was 16.62 points above
its emptiest (17.35% vs 0.73%). Not derivable from the output, and the field names argue
against it — `maxDiskUtilizationSpreadPct` and `diskUtilizationStDevPct` are not
percentages of anything. The plaintext summary is also inconsistent about the unit:

```
max disk utilization 17.33% -> 6.18%,        <- unit on both values
max spread within a broker 16.62 -> 2.83pp.  <- unit only on the second
```

Define the unit in `REST-APIs.md`, put it on both values of the spread pair, and
consider `...SpreadPp` / `...StDevPp` — or keep the names and document them.

## 11. `/partition_load` still cannot say which log dir a replica is on

Its records carry broker ids only (`topic`, `partition`, `leader`, `followers`,
`msg_in`, `disk`, …), so after this PR the log dir is visible in proposals and in the
load tables, but the one per-partition endpoint still forces a join against
`kafka-log-dirs.sh --describe` to answer "which disk is `hot-3` on?". A flag in the
spirit of `/load`'s `populate_disk_info`, adding the log dir of the leader and of each
follower, would fit this PR's premise and make the per-disk rates checkable from Cruise
Control alone.

---

**Verified against the cluster, and holding:** the four new per-log-dir rates sum
exactly to their broker row and match `/partition_load` per partition;
`oldReplicaLogdirs` is the log dir each replica really occupies; `diskStatistics`
matches a recomputation from Kafka's own byte counts; every JSON change is additive
(+26/+26/+20/+4 keys across `rebalance`/`proposals`/`remove_disks`/`load`, none
removed); a normal non-disk rebalance is byte-identical to the base build (+0/−0 keys,
no disk fields, 0 proposals carrying log dirs); and a real `dryrun=false` execution put
**6 of 6 replicas exactly where `newReplicaLogdirs` said**, which was unverifiable
before this change.
