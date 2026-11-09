# PR #29 on the JBOD lab — in-flight partition movement progress

[imans777/cruise-control#29](https://github.com/imans777/cruise-control/pull/29)
head `d051f00d`, merge base `24a555b6` (= current `main`, so `builds/cc-base`
is the exact base and the A/B is this PR and nothing else).

PR #29 is an **executor** change, which makes it the first PR tested here that
cannot be exercised with dry runs at all: every claim is about what `/state`,
the executor metrics and the slow-task alert say **while data is moving**. So
every scenario is a real `dryrun=false` execution, slowed down with
`./throttle.sh` until it can be sampled.

## Verdict after five scenarios

The feature does what it says. On a real throttled JBOD cluster `/state` reported
MB-level progress that matched Kafka's own future-replica sizes to within one
sampling interval over four minutes, the rate matched the configured throttle,
the ETA was internally consistent, the metric accrued without double counting,
and a stalled movement alerted in **10 s** instead of the 46 minutes the old
estimate implies. Nothing regressed on the base-build comparison.

Five things worth raising on the PR, in the order I would raise them:

1. **`ExecutionTaskPlanner`'s intra-broker alert threshold is missing a `* 1000`**
   -- a bug in `main`, not in this PR, which this PR masks and should fix.
   Measured three ways (scenarios 1/2/3).
2. **A short movement never reports a rate, an ETA, or a rate-based stuck verdict**,
   because a rate needs two observations one check interval apart -- so with the
   shipped 60 s default, nothing under ~2 minutes is covered, and those movements
   fall back to the broken estimate (scenario 5).
3. **`moved == total` on an IN_PROGRESS task silences the stuck alert entirely**,
   and that state occurs normally when retention trims the source (scenario 1).
4. **The slow-task alert is invisible on a stock build** -- the default notifier
   discards it and nothing logs it.
5. **The plaintext `/state` still prints `0.00%` beside the new moved figure**, and
   `inProgressMovedData` reads `0` whether tracking is off or nothing has moved.

## What it claims, and what the lab can check

| claim | the lab's independent measurement |
|---|---|
| `/state` reports MB moved by in-flight movements | the FUTURE replica's size from `kafka-log-dirs --describe` (intra-broker), the destination replica's size (inter-broker) |
| the reported rate is real MB/s | the `replica.alter.log.dirs.io.max.bytes.per.second` throttle the rig set |
| `estimatedRemainingTimeMs` is remaining/rate | recompute it from the same response |
| a stuck movement alerts in seconds, not hours | force a 10 KB/s throttle and time the alert |
| the two executor metrics move during a movement | read them over JMX (`pr29/jmx/LabJmx.java`) |

## The rig

```
pr29/
  run.sh              the scenarios, numbered -- ./pr29/run.sh [N|reset]
  cc.sh               which build+overlay serves :9090  (pr|base|notrack|stuck|slowcheck)
  watch.py            samples /state next to kafka-log-dirs, writes a csv
  displace.py         manufactures the inter-broker imbalance scenario 5 needs
  overlays/           one overlay per side; the same file serves pr and base
  notifier/lab/       a logging ExecutorNotifier -- see below
  jmx/LabJmx.java     the only way to read the two metrics this PR changes
  runs/{dry,exec,logs}
```

Two things this PR forced into the rig that no earlier PR needed:

**A logging `ExecutorNotifier`.** The default `executor.notifier.class` is
`ExecutorNoopNotifier`, whose `sendAlert()` body is literally empty, and
`Executor.sendSlowExecutionAlert()` builds the message and hands it to the
notifier **without logging it**. So on a stock build the stuck-movement alert
this PR rewrites cannot be observed at all. `pr29/notifier/lab/` is a 20-line
class that logs it at WARN; `cc.sh` compiles it and prepends it to `CLASSPATH`
(`kafka-cruise-control-start.sh` appends to `$CLASSPATH` when it is set), so no
tracked file and no worktree is touched.

**JMX.** `partition-data-movement-rate-MB` and `partition-movement-MB-per-second`
are exported only through `JmxReporter` in domain `kafka.cruisecontrol`
(`KafkaCruiseControlApp`), so `cc.sh` starts CC with `JMX_PORT=9099` and
`pr29/jmx/LabJmx.java` reads them. The mbean names in the PR's `Sensors.md`
addition were checked against a running server this way and are correct.

## 1 — in-flight progress of a throttled disk rebalance  (`./pr29/run.sh 1`)

Build `d051f00d`, `stacked`, 6 intra-broker moves of a ~557 MB `big` replica
(2 per broker, the per-broker concurrency), `replica.alter.log.dirs.io.max.bytes.per.second`
= 5 MB/s per broker, progress check interval 5 s. Full series in
`runs/exec/s1-pr.csv`; `truth` is the sum of FUTURE replica sizes read from
`kafka-log-dirs --describe` in the same poll.

| t (s) | `inProgressIntraBrokerMovedData` | `finishedIntraBrokerDataMovement` | rate MB/s | eta | truth |
|---|---|---|---|---|---|
| 1.8 | 0 | 0 | – | – | 29 |
| 8.6 | 63 | 0 | – | – | 125 |
| 20.6 | 142 | 0 | 15.77 | 203 s | 287 |
| 49.1 | 627 | 0 | 13.23 | 205 s | 682 |
| 98.0 | 1308 | 0 | 12.42 | 164 s | 1348 |
| 154.4 | 2075 | 0 | 13.41 | 94 s | 2119 |
| 223.7 | 2979 | 0 | 13.99 | 26 s | 3056 |
| 248.4 | 3328 | 0 | 13.13 | 1 s | 0 |
| 255.4 | *(state cleared)* | | | | |

**It works, and the numbers are right.** Four independent checks:

* **Against Kafka.** Reported moved data tracks the future-replica sizes with a
  20–60 MB lag, which is the sampling skew: Cruise Control's figure is from its
  last `describeLogDirs` (up to 5 s old) and the lab reads Kafka 1–2 s later, so
  at 13 MB/s a 20–60 MB gap is exactly right. No drift over 4 minutes.
* **Against the throttle.** `inProgressIntraBrokerDataMovementRate` settles at
  12.4–15.8 MB/s. The throttle was 5 MB/s per broker on three brokers = 15 MB/s
  cluster-wide, and the field is the SUM of the per-task rates, so it should read
  the cluster-wide throttle. It does.
* **Internally.** `estimatedRemainingTimeMs` = (total − finished − inProgressMoved)
  / rate at every row: at t=20.6, (3342 − 0 − 142)/15.77 = 203 s against the
  reported 202976 ms.
* **The metric.** `Executor.partition-data-movement-rate-MB` Count rose
  1663 → 3255 → 3344 during the move and ended at 3344 against 3342 MB moved, so
  the in-progress marking does not double-count what completion marks.

**`finishedIntraBrokerDataMovement` was 0 for the entire 255 s** and the state was
cleared the moment the execution ended, so on the base build there is no instant
at which `/state` reports what moved -- not "0 until the end then a jump", but 0
and then nothing. That is scenario 2.

### Observations worth raising on the PR

1. **The plaintext `/state` contradicts itself.** The same line now reads
   `completed(0)/total(3342) bytes in MBs: 0.00%, moved(2565) bytes in MBs by
   in-progress intra-broker partition movements`. The percentage -- the figure an
   operator reads first, and the one the issue complains about -- is still 0.00%
   while 2565 MB has provably moved. The PR puts the truth next to the old number
   without reconciling them.
2. **The stuck-movement alert cannot be seen on a stock build.** `ExecutorNoopNotifier`
   is the default `executor.notifier.class` and its `sendAlert()` body is empty;
   `Executor.sendSlowExecutionAlert()` logs nothing of its own. So the second
   headline feature is a no-op for anyone who has not written a notifier. One
   `LOG.warn` next to `_executorNotifier.sendAlert(...)` would fix that; this lab
   had to compile its own notifier to observe the feature at all.
3. **`moved == total` on an IN_PROGRESS task silences the alert entirely, and it
   happens on a live cluster.** At t=248 three of the six tasks read `552/552 MB`
   while still IN_PROGRESS: `totalDataToMoveInBytes` is the LIVE source replica
   size, and retention had trimmed the source to 552 MB while the future replica
   already held 552 MB. The new alert path requires

   ```java
   now - _startTimeMs > executionTimeAlertingThresholdMs
       && _movedDataInBytes < _totalDataToMoveInBytes      // <- false in that state
       && _dataMovementRateInMBPerSec < rateThreshold
   ```

   and it does **not** fall through to the estimate-based path, which only runs
   when the rate is unknown. So a movement that has copied every byte the source
   currently has but never completes is reported by neither path, where the base
   build would have alerted at its `_alertTimeMs`.

   **This is not hypothetical: it happened during scenario 3.** The last of the six
   moves parked with

   ```
   broker 3  /var/lib/kafka/d4  big-1  562.5 MB  FUTURE      <- the whole replica, copied
   ExecutorState: finished(5)/total(6), completed(2780)/total(3342) bytes: 83.18%
   ```

   i.e. the Kafka 3.7.2 stuck-future bug HARNESS.md documents: the future replica
   holds every byte and is never promoted, and `maybeMarkTaskAsDead` has no timeout
   on the intra-broker path, so the executor waited indefinitely (7 minutes before
   a broker restart cleared it). That task had `moved == total` and a rate of 0 --
   the one movement on this cluster that genuinely never finishes is precisely the
   one the new alert cannot report. It was caught here only because scenario 3 had
   tracking **off**, so the old estimate path alerted at 91 s.

   Dropping the `moved < total` condition -- a rate at or near zero is the real
   stuck signal, and `moved >= total` on a live source means "should have finished
   by now", not "healthy" -- would close the hole.
4. **`Executor.partition-movement-MB-per-second` keeps its last value after the
   execution ends** (13.43 MB/s for as long as the executor stayed idle). That is
   pre-existing behaviour, not something this PR introduces, but the PR now
   refreshes the gauge often enough that a dashboard will show a stale non-zero
   rate indefinitely after a rebalance finishes.

## 2 — the same execution on the merge base  (`./pr29/run.sh 2`)

Build `24a555b6`, identical overlay, identical 5 MB/s throttle, same 6 moves.

```
executor state summary keys, base build, mid-execution:
  finishedIntraBrokerDataMovement      <- 0, for the whole execution
  totalIntraBrokerDataToMove           <- 3342
  num{Pending,InProgress,Finished,Aborting}IntraBrokerPartitionMovements
  {maximum,minimum,average}ConcurrentIntraBrokerPartitionMovementsPerBroker
per-task keys, base build:
  brokerId, executionId, proposal, state, type
```

No `inProgressIntraBrokerMovedData`, no `...DataMovementRate`, no
`estimatedIntraBrokerRemainingTimeMs`, and nothing per task. With 223 MB of
future replicas already on disk at t=16 s, `/state` reported `0`. That is the
whole bug, reproduced.

Two side notes from this side of the A/B:

* **The two new config keys are accepted silently on the base build** -- no
  `isn't a known config` warning anywhere in the log, because Cruise Control
  never calls `AbstractConfig.logUnused()`. So a config file carrying them
  against an older Cruise Control does nothing and says nothing. Convenient for
  this A/B (one overlay, both sides), worth knowing in a rollback.
* The lab notifier loaded unchanged on the base build, which is what makes the
  alert comparison in scenario 4 fair.

### The A/B turned up a bug in `main` that PR #29 hides but does not fix

Scenario 2 raised a slow-task alert that scenario 1 did not — on the **base**
build, for a **healthy** move, 90 s in:

```
[15:41:21] WARN LAB-EXECUTOR-ALERT Slow tasks are detected:
  ID: 0  start_time:2026-10-16T12:09:51Z  detail:{EXE_ID: 0, INTRA_BROKER_REPLICA_ACTION(1),
         {big-0, oldLeader: 1, [1, 2, 3] -> [1, 2, 3]}, IN_PROGRESS}
  ... all six tasks, 90 s after they started
```

`ExecutionTaskPlanner` computes each task's alert time from the estimated
partition size — and the intra-broker branch is missing the seconds-to-ms
conversion the inter-broker branch has:

```java
// inter-broker, line ~195: correct
Math.round(proposal.dataToMoveInMB() / _interBrokerReplicaMovementRateAlertingThreshold * 1000)
// intra-broker, line ~243: no  * 1000
Math.round(proposal.dataToMoveInMB() / _intraBrokerReplicaMovementRateAlertingThreshold)
```

So a 557 MB replica at the shipped 0.2 MB/s yields **2785 ms**, not 2785 s, and
`max(2785, task.execution.alerting.threshold.ms)` collapses to the 90 s floor for
every intra-broker task of any size. On any JBOD cluster where a disk-to-disk move
takes longer than 90 s — i.e. any real one — **every intra-broker move is alerted
as slow**. That is the opposite failure mode from the one the PR describes for
inter-broker movements (~59 days for 500 GB): intra-broker alerts are not too late,
they are always.

Three consequences for this PR:

* It **masks** the bug where it matters: with tracking on, a task with a known rate
  never consults `_alertTimeMs`, which is why scenario 1 ran 255 s with no alert
  while scenario 2 alerted at 90 s. That is an improvement, and an unadvertised one.
* It **leaves the bug in place** as the fallback — `ExecutionTaskPlanner` is not in
  the PR's 15 changed files — so the false positives come straight back with
  `partition.movement.progress.tracking.enabled=false`, and during any window where
  the rate is not yet known (the first two progress checks of each task).
* The PR's own doc text for both rate thresholds now says the fallback rate "is
  estimated from the size of the partition", which for intra-broker is not true at
  any partition size. Adding `* 1000` to that line is a two-character fix and
  belongs with this change.

## 4 — a stalled movement  (`./pr29/run.sh 4`)

PR head, `overlay-pr29-stuck.properties` (`task.execution.alerting.threshold.ms=10000`),
log-dir throttle 10 KB/s = 0.0098 MB/s against the shipped 0.2 MB/s intra-broker
rate threshold.

```
tasks started            2026-10-16T12:16:35Z
alert                    2026-10-16T12:16:45Z      <- 10 s, = task.execution.alerting.threshold.ms
  ID: 0  moved_data:0/552 MB  data_movement_rate:0.000 MB/s  {big-0, ...} IN_PROGRESS
  ID: 1  moved_data:0/552 MB  data_movement_rate:0.000 MB/s  {big-0, ...} IN_PROGRESS
  ... all six in-flight tasks, one alert
```

Exactly the claim: **10 s, with the observed rate and the moved/total figures in
the message**, where the base build would have waited for its `_alertTimeMs` —
90 s here only because of the units bug above, and 46 minutes (552 MB / 0.2 MB/s)
if that bug were fixed.

Two details worth keeping:

* `estimatedIntraBrokerRemainingTimeMs` is **absent** from the response when the
  rate is 0, rather than present as infinity or as a huge number
  (`putDataMovementRateAndEstimatedRemainingTime` only writes it when `>= 0`).
  `inProgressIntraBrokerDataMovementRate` is present and `0.0`. That is the right
  pair of signals for "stuck": a rate of zero and no estimate.
* `inProgressIntraBrokerMovedData` read 4 MB after 9 s at a 10 KB/s throttle,
  i.e. more than the quota strictly allows — the alter-log-dirs quota window lets
  the first segment through in a burst. Not a Cruise Control effect; worth knowing
  before reading too much into the first sample of any throttled run.

## 5 — the inter-broker path  (`./pr29/run.sh 5`)

The intra-broker path above is only half the change; the inter-broker path is
separate code (`updateInterBrokerDataMovementProgress`: moved = size of the
replicas being created on the destinations, total = the current leader's size x
the number of destinations) and it is the one the issue was filed about.

`stacked` is replica-count symmetric by design, so `pr29/displace.py` piles three
`hot` followers onto one broker (counts 15/16/21 around a mean of 17.3) and the
request asks `ReplicaDistributionGoal` to undo it with `excluded_topics=big|idle`
so only real-data replicas can move, at `replication_throttle=1048576`.

**The path works** -- `inProgressMovedData` reached 1 MB mid-move and
`finishedDataMovement` then stepped to 5 of 6 MB, i.e. the inter-broker fields are
populated from real `describeLogDirs` data, and the plaintext line reads
`moved(1) bytes in MBs by in-progress inter-broker partition movements`.

**But the lab could not make the move last**, and that is the finding:

* Cruise Control sized the two chosen moves at **6 MB total** for replicas that
  are ~62 MB on disk. The displaced replicas were newly created, so the model's
  `DISK` for them was still near zero -- the stale `PARTITION_SIZE` behaviour
  HARNESS.md already documents, here biting the proposal's own size estimate.
* At that size each task finished inside one progress check, so
  **`inProgressDataMovementRate` and `estimatedRemainingTimeMs` were never
  reported at all** -- both stayed `unknown` (the keys are omitted, and the
  plaintext prints `data movement rate of in-progress movements: unknown,
  estimated remaining time: unknown`) for the whole execution.

That last point generalises past this scenario and is worth raising:
**a rate needs two observations at least one check interval apart, so with the
shipped `partition.movement.progress.check.interval.ms=60000` no movement shorter
than ~2 minutes ever reports a rate, an ETA, or a rate-based stuck verdict.**
Those movements fall back to the estimate path -- which for intra-broker is the
broken `_alertTimeMs` above. The PR is squarely right for the 500 GB partitions
in the issue; for ordinary movements the new fields will often be blank, and the
docs do not say so.

To get a long inter-broker move on this rig, displace a replica and then let the
model see its true size for several metric windows before asking for the plan
(`./modelcheck.sh`), or build a profile whose topics are RF=2 and large.

## 3 — the kill switch  (`./pr29/run.sh 3`)

PR head, `partition.movement.progress.tracking.enabled=false`, same 5 MB/s
throttle, same 6 moves.

| t (s) | `inProgressIntraBrokerMovedData` | future replicas on disk |
|---|---|---|
| 2.5 | 0 | 20 |
| 17.7 | 0 | 239 |
| 45.9 | 0 | 336 |
| 87.9 | 0 | 1204 |

The switch works: no progress is reported and no `describeLogDirs` goes out. Two
things are worth having measured rather than assumed.

**The field is present and reads `0`, where the base build omits it.**
`ExecutorState` always `put`s `inProgressMovedData` /
`inProgressIntraBrokerMovedData`, and only the rate and the ETA are conditional.
So three states a dashboard must tell apart -- "tracking off", "nothing moved
yet", "stuck at zero" -- all render as `0`, and only the *absence* of the key
means "old build". Reporting the key only when tracking is enabled, matching how
the rate and ETA are already handled, would remove that ambiguity.

**The 90 s false positive comes straight back**, which closes the loop on the
`ExecutionTaskPlanner` bug:

```
tasks started   2026-10-16T12:32:14Z
alert           2026-10-16T12:33:45Z     <- 91 s, no moved_data, no data_movement_rate
                {big-0, ...} IN_PROGRESS   -- a perfectly healthy 5 MB/s move,
                                              1204 MB already copied
```

Three runs, one conclusion:

| build / config | healthy 5 MB/s move | alert |
|---|---|---|
| base `24a555b6` | 255 s | **at 90 s**, estimate path |
| PR, tracking **on** | 255 s | none |
| PR, tracking **off** | 255 s | **at 91 s**, estimate path |

So the PR's rate-based path is what suppresses the false alarm, and the moment
anyone sets the kill switch -- or runs a movement too short to produce a rate
(see scenario 5) -- they are back on the broken estimate. Fixing the missing
`* 1000` makes the fallback behave as its own documentation claims.

## 10 / 11 — an inter-broker imbalance you can execute yourself

Scenario 5 showed the inter-broker path works but could not make a move last.
These two split that into a setup you can trust and an execution you trigger.

```
./pr29/run.sh 10      displace, wait for the model, verify a real plan exists -- does NOT execute
./pr29/run.sh 11      POST it once and watch         (or run the curl 10 prints, plus ./pr29/watch.py -v)
./pr29/run.sh reset   put the cluster back
```

Two things scenario 5 got wrong and this fixes:

**The imbalance has to be big enough.** `ReplicaDistributionGoal`'s band is
`mean x replica.count.balance.threshold` = 17.3 x 1.10 = 19.1 replicas. Piling
all three missing `hot` replicas onto one broker only reaches 19 -- inside the
band, `NO-ACTION`, `Balancedness Score Before (100.000)`, measured twice. The two
missing `idle` replicas are added for count pressure only (they carry 0 bytes),
which takes the loaded broker to ~23 and the drained one to ~13.

**The model has to have seen the replicas.** Freshly displaced replicas are priced
at near zero by the model, which is how scenario 5 ended up with a 6 MB plan for
three 62 MB replicas. `run.sh 10` refuses to hand over until `./modelcheck.sh -q`
agrees *and* the plan is at least 100 MB. It took about four minutes to converge.

The request excludes `big` (RF=3, nothing can move) and `idle` (0 bytes), so the
only legal moves are `hot` replicas -- real data. The resulting plan:

```
Optimization has 4 inter-broker replica(135 MB) moves, 0 intra-broker replica(0 MB) moves
Stats for ReplicaDistributionGoal(FIXED)    On-demand Balancedness Score Before (0.000) After(100.000)
```

at `replication_throttle=524288` (0.5 MB/s per broker), so ~135 MB takes minutes
rather than finishing inside one progress check -- which is what makes
`inProgressMovedData`, `inProgressDataMovementRate` and `estimatedRemainingTimeMs`
observable on the inter-broker path at all.
