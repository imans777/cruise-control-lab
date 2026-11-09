# PR #26 — intra-broker goal violation detection + log dir throttling

[imans777/cruise-control#26](https://github.com/imans777/cruise-control/pull/26),
rebased onto `main` (`3cb54bb0`) on 2026-10-23 and tested from the worktree
`builds/cc-pr26` (`lab/pr26-head`). Three commits:

1. **log dir throttle** — new config `default.log.dir.throttle`, new `rebalance`
   parameter `log_dir_throttle`, new `LogDirThrottleHelper` that sets Kafka's
   dynamic broker config `replica.alter.log.dirs.io.max.bytes.per.second` on the
   brokers moving replicas between their own disks, and restores it in
   `Executor#execute()`'s `finally`.
2. **intra-broker goal violation detection + self-healing** — new anomaly type
   `INTRA_BROKER_GOAL_VIOLATION` (priority 6), checked by `GoalViolationDetector`
   when at least one broker's capacity declares multiple logdirs, self-healed by
   `rebalance_disk` under `self.healing.intra.broker.goal.violation.enabled`.
3. **threshold multiplier** — `IntraBrokerDiskUsageDistributionGoal` now honours
   `goal.violation.distribution.threshold.multiplier` (and
   `disk.low.utilization.threshold`) when the optimization is triggered by goal
   violation, via `GoalUtils.computeResourceUtilizationBalanceThreshold`.

Run it with `./pr26/run.sh` (numbered menu) after `./pr26/cc.sh <variant>`.
The cluster is the shared `stacked` profile: 3 brokers x 4 log dirs, each broker
holding d1=1663 d2=388 d3=104 d4=59 MB against a 10000 MB declared disk, i.e. a
3x spread around a 5.53% per-broker mean.

## Rebase

Only one conflict, in `AnomalyDetails.java`: the PR added two static imports of
`KafkaAnomalyType.GOAL_VIOLATION` / `INTRA_BROKER_GOAL_VIOLATION` that main's
"Java cleanups" (#2434) had removed as unused — and they are unused, because
both names appear only as `case` labels of a `switch` over the enum. Resolved by
keeping main's side. Every commit compiles, `checkstyleMain`/`checkstyleTest`
pass, and the PR's own 77 unit tests pass.

Still carried in the PR after the rebase: a 10-line unrelated change to
`AbstractKafkaSampleStoreTest` (the PowerMock removal that also lives in #8/#15/#29).

## What the rig proves, and what it cannot

| # | scenario | variant | result |
|---|---|---|---|
| 1 | detection with nothing configured | `detect` | **detected** — `IntraBrokerDiskUsageDistributionGoal` reported fixable, status `IGNORED`, nothing executed |
| 2 | `anomaly.detection.intra.broker.goals=` | `nodetect` | **off**, and off for the right reason (empty goal list, no cycle work) |
| 3 | one declared log dir, four real ones | `nojbod` | **gate holds**, and Cruise Control says why: *"Skipping intra-broker goal violation detection because the capacity of no broker specifies multiple logdirs."* Inter-broker detection unaffected, model still 23/23 valid |
| 4 | the threshold multiplier | `mult1` vs `mult` | see below |
| 5-8 | the throttle and self-healing | — | real executions; see below |

### Detection is ON by default for every existing JBOD deployment

`anomaly.detection.intra.broker.goals` is unset by default, and
`AnomalyDetectorUtils.getIntraBrokerDetectionGoals` then falls back to
`intra.broker.goals` — which every JBOD deployment has configured. So scenario 1
needed no configuration at all to produce an anomaly, and an operator upgrading
to this PR gets intra-broker goal violations reported (not fixed — self-healing
is separately gated) without asking for them. That is a defensible default, but
it is a behaviour change and the PR description does not call it out.

### Commit 3 needs an A/B inside the PR, not against main

`origin/main` cannot be the other side of this comparison: it has no
intra-broker detection to compare against. So the rig holds everything constant
(same build, same cluster, `disk.balance.threshold=2.0`) and varies only the
multiplier:

```
mult1  multiplier 1.0  detection band = manual band  55 .. 1051 MB   d1 (1663 MB) outside
mult   multiplier 2.5  detection band widened to      0 .. 1797 MB   every disk inside
```

Under `mult` the detector evaluated the goal and reported **nothing**, while a
manual `rebalance_disk` dry run on the same cluster in the same minutes answered
`IntraBrokerDiskUsageDistributionGoal FIXED`, 6 moves, 3342 MB, balancedness
62.3 -> 100. That is commit 3 working: the manual band is untouched and only the
detection band moves.

## Two things that made earlier readings wrong

**"No violation reported" has four meanings, and three of them are not a
verdict.** `pr26/anomalies.py` now exits `0 detected / 1 quiet (goal evaluated) /
2 skipped (JBOD gate) / 3 incomplete (goal never ran) / 4 no-goals / 5 no cycle
yet`, and prints the detector's own last log line. The first run of scenario 4
"proved" the multiplier while the detector had in fact skipped the goal with
`WARN Skipping intra-broker goal violation detection for
IntraBrokerDiskUsageDistributionGoal because load completeness requirement is
not met.` — an unevaluated goal reports no violation for a reason that has
nothing to do with any threshold. Seeing that line requires the detector package
at DEBUG, which `pr26/cc.sh` now sets by default.

**That completeness skip is intermittent, and it is upstream.**
`IntraBrokerDiskUsageDistributionGoal.clusterModelCompletenessRequirements()`
asks for `num.partition.metrics.windows` VALID windows (5 here), while
`IntraBrokerDiskCapacityGoal` asks for 1 — so in the same cycle the capacity
goal is evaluated and the usage goal is skipped, for minutes after a restart and
then on and off afterwards, while `/state` cheerfully reports
`numMonitoredWindows: 5, monitoringCoveragePct: 100.0`. `main` has the identical
skip for inter-broker detection goals (`GoalViolationDetector` line 217), so
this is inherited behaviour, not something commit 2 introduced — but it does mean
**intra-broker detection fires in some cycles and not others**, and the only
signal is a WARN. Anyone reading "self-healing will fix disk imbalance" should
know that.

## Lab fix this PR's testing forced

`start-cc.sh` believed `kafka-cruise-control-start.sh` prepends
`-Dkafka.logs.dir=$LOG_DIR`. On current `main` it does not — `LOG_DIR` there only
names the console output file and the GC log (and `KAFKA_LOG4J_OPTS` is now read
through the `CRUISE_CONTROL_LOG4J_OPTS` alias, upstream `aaf355da`). So every
Cruise Control started by this lab was writing `kafkacruisecontrol.log` into the
**worktree's** `./logs`, relative to the `cd $REPO` in the launcher — invisible to
every script here, and the reason scenario 3 first appeared to log nothing.
`start-cc.sh` now passes the property itself.

## The throttle, measured (scenario 5)

`rebalance?rebalance_disk=true&dryrun=false&log_dir_throttle=5242880`, with no
`default.log.dir.throttle` set, so anything on the brokers came from the request:

```
      14s  INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS  futures 6 (  170.6 MB)  [b1=5MB/s b2=5MB/s b3=5MB/s]
     157s  ...                                             futures 6 ( 2261.5 MB)  [b1=5MB/s b2=5MB/s b3=5MB/s]
     241s  ...                                             futures 6 ( 3426.6 MB)  [b1=5MB/s b2=5MB/s b3=5MB/s]
     256s  NO_TASK_IN_PROGRESS                             futures 0 (    0.0 MB)  [none set]
  throttle was present in 53 of 54 samples
  after the execution: no broker has the config -- restored/removed
```

* `INFO Setting log dir throttle of 5242880 bytes/sec on brokers [1, 2, 3].` is
  logged before the first `alterReplicaLogDirs`, and the per-broker
  `DYNAMIC_BROKER_CONFIG` is readable from Kafka one sample later.
* **Enforced, not merely accepted**: 1165 MB of future-replica growth in 84 s
  across three brokers moving in parallel = 4.6 MB/s per broker against a
  configured 5. 3342 MB in 251 s wall clock, where unthrottled this rig measures
  >111 MB/s.
* Removed afterwards, and `./throttle.sh` shows all three brokers unthrottled.
* Worth knowing: `numFinishedIntraBrokerPartitionMovements` stayed **0/6** and
  `finishedIntraBrokerDataMovement` **0/3342 MB** for the entire execution, then
  the executor went to `NO_TASK_IN_PROGRESS` reporting `0/0`. All six tasks are one
  batch (`num.concurrent.intra.broker.partition.movements=2` is per broker), so the
  counters only move when the batch ends and the state is cleared by then. During an
  intra-broker execution the only honest progress signal is the future-replica bytes
  on disk.

## Self-healing, end to end (scenario 8)

`self.healing.enabled=false`, `self.healing.intra.broker.goal.violation.enabled=true`,
`self.healing.intra.broker.goals=IntraBrokerDiskUsageDistributionGoal`,
`default.log.dir.throttle=5242880`, and nobody driving:

```
11:18:25 WARN INTRA_BROKER_GOAL_VIOLATION detected {Fixable: {IntraBrokerDiskUsageDistributionGoal}} Self healing start time ...
11:18:25 WARN Self-healing has been triggered.
11:18:25 INFO User task 54430073: Starting 0 inter-broker partition movements.
11:18:25 INFO User task 54430073: Starting 6 intra-broker partition movements.
11:18:25 INFO Setting log dir throttle of 5242880 bytes/sec on brokers [1, 2, 3].
11:18:25 INFO [54430073] Self-healing started successfully.
```

`/state` showed the anomaly at `status=FIX_STARTED`, the throttle was present in 46 of
48 samples and gone afterwards, and the disks ended balanced — per broker
**1663/387/105/60 MB -> 553/384/653/622 MB** — with no request at any point. This also
settles the config-only path (scenario 6): the throttle came from
`default.log.dir.throttle`, not from a parameter, which is the same route
`remove_disks` executions take.

One instrument gap, not a product one: the scenario reads `triggeredSelfHealingTaskId`
after the watcher returns, and by then the executor has gone idle and cleared it, so it
prints `None`. The log lines above are the evidence; read them, or sample `/state`
during the execution.

## Validation (scenario 9)

```
log_dir_throttle=0    -> 400  UserRequestException: Requested log dir throttle must be positive (Requested: 0).
log_dir_throttle=-1   -> 400  same
log_dir_throttle=abc  -> 400  NumberFormatException (raw stack trace, as every numeric parameter does on main)
log_dir_throttle=1    -> 200
rebalance (inter-broker) with log_dir_throttle -> 200, accepted and inert
default.log.dir.throttle=0 -> Cruise Control refuses to start:
  ConfigException: Invalid value 0 for configuration default.log.dir.throttle: Value must be null or at least 1.
```

## Kafka 3.7.2 got in the way twice, and both are documented bugs

Neither is a PR #26 failure, but anyone running these scenarios will hit them:

* **A parked future replica stalls the last move.** Twice, 5 of 6 tasks finished and
  the sixth sat at `offsetLag 0` with a `-future` directory that stopped growing. The
  intra-broker wait path has no timeout, so the executor waits forever. The documented
  cancel trick (`alterReplicaLogDirs` to the replica's CURRENT dir) dropped the future
  but a new one appeared; `docker compose restart kafka<N>` ended it — the task is then
  marked dead and the execution finishes, which still runs the throttle restore.
* **A stale per-logdir size metric silently disarms detection.** After a reset, `big-0`
  reported `DISK = 0` and Cruise Control's model saw d1 as 1110 MB instead of 1663. The
  per-broker mean drops with it, the band narrows to 268..569 MB in absolute terms, and
  every candidate move of a 555 MB replica would overshoot the destination bound — so
  the goal produced no proposals and the detector reported **no violation on a visibly
  imbalanced cluster**. `./modelcheck.sh` names it in one line; bouncing the leader of
  the zero-size partition fixes it. **Run `./modelcheck.sh` before concluding anything
  about detection.**

## The restore path, verified twice over (scenario 7)

Brokers 1 and 3 were given `replica.alter.log.dirs.io.max.bytes.per.second=9437184`
(9 MB/s) by hand, broker 2 nothing, and then an execution asked for 5 MB/s:

```
during : b1=5242880  b2=5242880  b3=5242880     (Cruise Control's value wins)
after  : b1=9437184             b3=9437184      (b2 absent)
```

So a borrowed operator value comes back, and a value Cruise Control introduced is
removed rather than left at the rate it chose. The *other* branch was verified by
accident on an earlier run: the hand-set values were deleted mid-execution, and the
restore then did the right thing and said so —

```
INFO Skip restoring replica.alter.log.dirs.io.max.bytes.per.second on broker 1,
     since it has been changed to null during the execution.
```

Both runs also show the restore happening on an execution that did **not** finish
cleanly: 5 of 6 tasks done and the sixth killed by bouncing the broker under it. The
restore lives in `Executor#execute()`'s `finally`, and that is where it needs to be.

## What this did not test

* `remove_disks` was never executed — it reaches the throttle through the same
  `KafkaCruiseControl#executeProposals` overload that scenario 8 exercised, so the path
  is covered, but the endpoint itself was not driven here.
* A **cluster-wide default** (`--entity-default`) for the throttle: the helper
  distinguishes a per-broker value from a cluster default (`isPerBrokerValue`) and the
  unit test `testRestoreToClusterWideDefaultThrottle` covers it. Not re-tested on the
  cluster.
* Batching across more than 500 brokers (`MAX_RESOURCES_PER_ADMIN_REQUEST`) — a
  3-broker lab cannot say anything about it; `LogDirThrottleHelperTest` can.
* The `nojbod` variant's balancedness claim was only checked as "100.0 on the PR
  build"; a true A/B against `origin/main` with the same single-logdir capacity was not
  run.

---

# Round 2 — the review questions

Six questions, answered on the rebased head `51a2f968` (pushed, PR now `MERGEABLE`).
New scenarios: `./pr26/run.sh 11` (capdetect), `12` (diskfail), `13` (crash).

## Q2 — detection goals separate from self-healing goals: YES, and it works

The PR ships both halves of the pair the inter-broker side has:

| | detect | fix |
|---|---|---|
| inter-broker | `anomaly.detection.goals` | `self.healing.goals` |
| intra-broker | `anomaly.detection.intra.broker.goals` | `self.healing.intra.broker.goals` |

Fallbacks differ in a way worth knowing: **unset** detection goals fall back to
`intra.broker.goals`; an **empty** list means "detect nothing". `self.healing.intra.broker.goals`
falls back to `intra.broker.goals` when empty.

The asked-for configuration — wake up only on capacity, but plan with usage —
was run end to end (scenario 11, declared capacity 2000 MB/log dir so d1 at
1663 MB breaches 0.8 x 2000):

```
anomaly.detection.intra.broker.goals = IntraBrokerDiskCapacityGoal
self.healing.intra.broker.goals      = IntraBrokerDiskCapacityGoal,IntraBrokerDiskUsageDistributionGoal
```

```
17:52:13 INTRA_BROKER_GOAL_VIOLATION detected {Fixable: {IntraBrokerDiskCapacityGoal}}   <- capacity only
17:52:13 Skipping INTRA_BROKER_GOAL_VIOLATION fix because load completeness requirement is not met for goals.
17:53:13 ... detected ... Skipping ... fix because load completeness ...
17:54:13 ... detected ... Starting 6 intra-broker partition movements.                   <- fix runs
         Setting log dir throttle of 5242880 bytes/sec on brokers [1, 2, 3].
         Self-healing started successfully.
```

Layout 1663/385/105/60 -> **547/387/662/624 MB**. A capacity-only fix would have
moved one replica off d1 and left d3/d4 nearly empty; all four disks ending flat is
the usage goal shaping the plan. So the separation does what you want.

**The two-cycle delay is the thing to know.** `isAnomalyInProgressReadyToFix` tests
completeness against the **self-healing** goal list, and the usage goal needs
`num.partition.metrics.windows` valid windows where the capacity goal needs 1. So
with a cheap detection goal and an expensive fix goal, Cruise Control logs
`INTRA_BROKER_GOAL_VIOLATION detected` + `Self-healing has been triggered` and then
**drops the fix** with a WARN, status `COMPLETENESS_NOT_READY`, for as long as the
windows are thin — minutes after every restart. It recovers on a later cycle because
the detector re-detects; it is not deferred (see Q4). Mechanism is upstream-symmetric,
but the combination makes it much more visible than on the inter-broker side.

## Q3 — with PR #1 and PR #16 merged

**Textual conflicts, all small.** PR #1 and PR #26 both touch
`RebalanceRunnable`, `Executor`, `KafkaCruiseControl`, `ParameterUtils`,
`RebalanceParameters` and `rebalance.yaml`, and both change the *same*
`executeProposals(...)` argument list (PR #1 appends `_isRebalanceDiskBrokerByBroker`,
PR #26 inserts `_logDirThrottle`). Whichever lands second rebases with a one-line fix
per call site.

**One duplicated fix.** PR #1's commit `af609ac8` "Clear the per-broker disk balance
thresholds when the goal is initialized" is the same change as half of PR #26's
commit 3 (`_balanceUpperThresholdByBroker.clear()` in `initGoalState`). Harmless, but
one of them should drop it to keep the history honest.

**PR #16's I/O goal does NOT honour the multiplier — this is the real integration
gap.** `IntraBrokerDiskIORateDistributionGoal.initGoalState` computes
`(resourceBalancePercentage(DISK) - 1) * BALANCE_MARGIN` directly and ignores
`optimizationOptions.isTriggeredByGoalViolation()`. Once both merge, that goal is in
`intra.broker.goals` and therefore in the detector's default list, where it will use
the *manual* band — exactly the over-eager detection PR #26's commit 3 removed from
the usage goal. It needs the same `GoalUtils.computeResourceUtilizationBalanceThreshold`
treatment before the two are combined. Worse, the I/O goal's status is known to be
flaky on this rig (two dry runs minutes apart can disagree), so leaving it in the
default detection list means autonomous executions triggered by a flaky signal.
**Recommendation: once PR #16 lands, set `anomaly.detection.intra.broker.goals`
explicitly rather than relying on the `intra.broker.goals` fallback.**

**Scoping is NOT inherited.** `IntraBrokerGoalViolations.rebalanceRunnable()` builds a
`RebalanceRunnable` with `SELF_HEALING_DESTINATION_BROKER_IDS` (empty) and, with PR #1
merged, `SELF_HEALING_IS_REBALANCE_DISK_BROKER_BY_BROKER` = false. So if only broker 2's
disks are out of band, self-healing still rebalances **all three brokers' disks, in
parallel**. PR #1 gives the mechanism to do better (`destination_broker_ids` in disk
mode, and broker-by-broker execution); PR #26 does not use it. Note the cost of fixing
this is not zero: a scoped disk rebalance also narrows the reported goal status
(`updateGoalState` iterates `brokersToBalance()`), so a scoped self-healing fix would
report FIXED where the unscoped one reports VIOLATED.

## Q4 — priority, and a disk failure at the same time

Priorities (lower = handled first):

```
BROKER_FAILURE 0  MAINTENANCE_EVENT 1  DISK_FAILURE 2  METRIC_ANOMALY 3
GOAL_VIOLATION 4  TOPIC_ANOMALY 5  INTRA_BROKER_GOAL_VIOLATION 6   <- last
```

Measured (scenario 12: `./faildisk.sh 3 d4` with the disks imbalanced):

```
17:36:52 WARN DISK_FAILURE detected {...}
17:36:55 INFO Skipping anomaly detection because there are dead brokers/disks in the
              cluster, flawed brokers: [3]
```

So **a disk failure does not race the new anomaly, it switches it off**:
`getAnomalyDetectionStatus(checkOfflineReplica=true, ...)` returns
`SKIP_HAS_OFFLINE_REPLICAS` and the *whole* goal violation detector returns before
looking at any goal — inter- and intra-broker alike. A disk over its capacity threshold
is therefore **not acted on at all while any disk in the cluster is offline**; the disk
failure must be healed first. That is upstream behaviour, unchanged by this PR, and it
is the answer to "a disk failure and a disk capacity violation at once".

Two further facts:

* **Nothing except a maintenance event preempts a running execution.**
  `stopOngoingExecution()` is false for every anomaly but `MAINTENANCE_EVENT`, so
  whichever fix starts first owns the executor.
* **A postponed intra-broker violation is dropped, not deferred.**
  `postProcessAnomalyInProgress` schedules a delayed re-check only for
  `BROKER_FAILURE`; everything else is marked `IGNORED`. Combined with
  `SKIP_EXECUTOR_NOT_READY` (detection is skipped entirely while any execution runs),
  the practical rule is: the disk imbalance is re-detected from scratch on a later
  cycle, so expect it to wait out a long inter-broker rebalance and then start over.

## Q5 — throttle lifecycle vs PR #30 / #25 / #15

| | #25 inter | #30 inter | #15 inter | **#26 log dir** |
|---|---|---|---|---|
| batched config RPCs | yes | — | — | **yes** (describe+alter+verify, chunks of 500) |
| verifies the cluster reflects the change | yes | yes | — | **yes** (bounded retry, 30 x backoff to 10 s) |
| handles a cluster-wide default (no convergence hang) | yes | yes | no | **yes** (`isPerBrokerValue`) |
| removed on stop / failure / clean shutdown | no | **yes** | partly | **yes** (`clearAllThrottles` in `execute()`'s `finally`) |
| externally changed value left alone | — | — | — | **yes** (`Skip restoring ... changed to X during the execution`) |
| **swept if the removal itself fails** | no | **yes** (background `LeftoverReplicationThrottleCleaner`, 5 bounded retries) | partly | **NO** |
| **survives `kill -9`** | no | no | **yes** (state persisted) | **NO** |

The first five rows are genuinely covered — measured in scenarios 5, 7 and 8. The last
two are the gap, and the crash case is worse here than for the inter-broker throttle.

Measured (scenario 13), `kill -9` once the throttle was visible on all three brokers:

```
17:47:58  kill -9 69737
          brokers still read replica.alter.log.dirs.io.max.bytes.per.second=5242880
          six -future directories keep copying, unsupervised, at that rate
60 s later: still 5242880 on all three
```

Why it is worse than #30's exposure:

1. It is a **dynamic broker config**, so it survives broker restarts and `./stop.sh`.
   Nothing in Cruise Control ever looks at it again.
2. On the next start `_originalThrottleByBroker` is empty, so the leftover looks like
   **the operator's own setting**. Scenario 7 measured exactly that path: a per-broker
   value present before an execution is faithfully restored afterwards. So a crash
   converts a temporary 5 MB/s into a permanent cluster-wide log-dir rate limit that
   every later execution preserves — and the symptom is "disk rebalances are mysteriously
   slow", with no Cruise Control config to explain it.
3. `clearAllThrottles()` is best-effort and clears its map in a `finally`: if the
   describe or alter fails (broker briefly unreachable at that moment), it logs
   `WARN Failed to restore ...` **once** and forgets. #30 added the background sweeper
   precisely for this.

**Recommendation**: port #30's `AppliedThrottles` + sweeper shape to
`LogDirThrottleHelper` (a sweeper that removes a log-dir throttle while no execution
is running is simpler than the inter-broker one, because there are no per-topic
`throttled.replicas` lists to reconcile), and note in the config doc that a hard crash
leaves the value behind until it is removed by hand
(`kafka-configs --alter --entity-type brokers --entity-name <id> --delete-config
replica.alter.log.dirs.io.max.bytes.per.second`, or `./throttle.sh 4` in this lab).

## Q6 — further scenarios, edge cases and integration notes

**A custom `anomaly.notifier.class` silently ignores the new anomaly.**
`AnomalyNotifier.onIntraBrokerGoalViolation` is a `default` method returning
`AnomalyNotificationResult.ignore()`. Good for compatibility — every existing custom
notifier keeps compiling — but a deployment with its own notifier that implements the
interface directly gets **no alert and no self-healing** for intra-broker violations
however the configs are set, and nothing warns about it. Anyone extending
`SelfHealingNotifier` (including the Alerta/Slack/MS Teams ones, which the PR updates)
is fine. Worth a one-line WARN at configure time, or a sentence in the docs.

**`/admin` can toggle it at runtime.** Measured:

```
POST /admin?enable_self_healing_for=INTRA_BROKER_GOAL_VIOLATION
  -> {"selfHealingEnabledBefore":{"INTRA_BROKER_GOAL_VIOLATION":false},
      "selfHealingEnabledAfter":{"INTRA_BROKER_GOAL_VIOLATION":true}}
POST /admin?disable_self_healing_for=INTRA_BROKER_GOAL_VIOLATION   -> back to false
```

So an operator can arm and disarm the new self-healing without a restart. The
**throttle** has no such knob: `default.log.dir.throttle` is read at construction and
`/admin` cannot change it, so the only per-execution override is `rebalance`'s
`log_dir_throttle`. Asymmetric with the concurrency knobs, which `/admin` can change
mid-flight.

**`remove_disks` is throttled, by config only — and that is consistent, not a gap.**
Corrected after a closer read: `RemoveDisksRunnable` is untouched by this PR and calls
the *old* `executeProposals(...)` overload, which the PR redefines to pass
`_config.getLong(DEFAULT_LOG_DIR_THROTTLE_CONFIG)`. So `remove_disks` executions do get
the throttle, exactly as the PR description claims. There is no `log_dir_throttle`
parameter on that endpoint — but there is no `replication_throttle` parameter either
(`RemoveDisksParameters` accepts only `brokerid_and_logdirs`, `dryrun`,
`stop_ongoing_execution`, `reason`, `json`), so the config-only route is how
`remove_disks` has always handled throttles. Adding a per-request override would be a
new feature for *both* throttles and does not belong in this PR.

**The throttle is set once per broker per execution, not maintained.** `setThrottles`
skips brokers already in its map, so if someone removes the value mid-execution the
moves run unthrottled for the rest of that execution (the restore then correctly leaves
it alone). That is a usable escape hatch — raise the rate mid-flight and Cruise Control
will not fight you — but it should be documented as such rather than discovered.

**A failure to SET the throttle aborts the execution.** `setThrottles` throws
`IllegalStateException`, which propagates out of `intraBrokerMoveReplicas` into
`ProposalExecutionRunnable`'s catch, so one broker that will not accept the config kills
the whole execution (and then restores on the way out). This matches the inter-broker
helper's behaviour, and is arguably right — better not to move than to move
unthrottled — but it is worth a line in the config doc: setting
`default.log.dir.throttle` makes every disk rebalance depend on the brokers accepting
a dynamic config.

**Executor progress is unreadable during an intra-broker execution** (not this PR's
doing, but it bites anyone testing it): `numFinishedIntraBrokerPartitionMovements`
stayed `0/6` and `finishedIntraBrokerDataMovement` `0/3342 MB` for the whole run, then
the state reset to `0/0`. Watch the `-future` directories instead.

**Kafka 3.7.2, three independent traps** hit during this round, all documented upstream
behaviour rather than PR defects — a deterministically parked future replica on
`big-1 -> d4` (bounce the broker to clear), a stale per-logdir size metric that
silently disarms detection *and* empties a manual plan, and the fact that an
interrupted log-dir move completes by itself once the broker is back. `./modelcheck.sh`
before trusting any plan; `pr26/run.sh` now calls it in every scenario that asks for one.
