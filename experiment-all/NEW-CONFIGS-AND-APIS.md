# experiment-all (218dc09f): new configs, and new API surface for cruise-control-ui

> Updated 2026-11-03 for the BUGS-TO-FIX rewrite (`8d4dc8e7` -> the new tip): #1 refuses a disk rebalance on a broker with an offline logdir (bug 1); new PRs #37 (MinTopicLeadersPerBrokerGoal holds topics a request cannot move; with #34, pinned min-leaders topics stay in their broker set), #38 (`num.concurrent.partition.movements.per.logdir`), #39 (`queue_rebalance_disk`, `queuedExecution`, `queuedExecutionNotResumed`).
>
> Updated 2026-11-03 for `8d4dc8e7`: #13 slows down only the broker that is behind (fix 3).
>
> Updated 2026-11-03 for `b2db4814`: #30 lists only the replicas being added as follower throttled replicas (fix 1) and adds `clear.replication.throttles.before.execution` (bug 3); #13 counts in-sync followers of moving partitions in the needed and used throttle (fix 2).
>
> Updated 2026-11-01 for the adjuster changes at `ae8acbab` (#13 + its #9 wiring, appended to experiment-all, not folded yet): the new start-fraction config, a throttle raised only while the movements use it, out-of-sync replicas of every kind counted, and admission against the live throttle.

Everything below is new relative to upstream main `f63d19c3` and is in the fork's `experiment-all` branch at `218dc09f`.
It is taken from the diff of the config constants, `ParameterUtils` and the OpenAPI spec
(`cruise-control/src/main/resources/yaml/`). PR #35 is not in the branch.

## 1. New configs, with the values the lab arrived at

"Lab" means the 3-broker, 4-log-dir JBOD lab (Kafka 3.7.2). Where the lab gave no reason to move off a default, the
recommendation is the default.

### Disk planning (intra-broker goals)

| config | PR | default | recommended / lab finding |
|---|---|---|---|
| `intra.broker.disk.balance.threshold` | #7 | unset (= `disk.balance.threshold`) | Leave unset unless the disks of a broker should use a different band than the brokers do. The lab showed both directions work: 1.4 (loose) with `disk.balance.threshold=1.1`, and 1.1 (strict) with 1.4. It also drives the "unbalanced disks" counts in the disk stats and the intra-broker violation detection (#26). |
| `intra.broker.disk.io.balance.threshold` | #16 | unset (= `intra.broker.disk.balance.threshold`) | Leave unset: it follows the intra threshold. |
| `intra.broker.disk.io.read.weight` | #16 | 1.0 | 1.0. Per-disk I/O cannot be measured; the goal estimates it from per-replica network rates, which this weights. |
| `intra.broker.goals` (now accepts `IntraBrokerDiskIORateDistributionGoal`) | #16 | capacity + usage (I/O goal not included) | Keep the shipped default (capacity, usage). Adding the I/O goal also turns on its violation detection and self-healing, unless the two lists below are set (decision D5). |

### Intra-broker anomaly detection and self-healing

| config | PR | default | recommended / lab finding |
|---|---|---|---|
| `anomaly.detection.intra.broker.goals` | #26 | unset (= `intra.broker.goals`) | Set explicitly (D5): `IntraBrokerDiskCapacityGoal,IntraBrokerDiskUsageDistributionGoal`. |
| `self.healing.intra.broker.goals` | #26 | empty (falls back to the above) | Set explicitly (D5): the same two goals. The lab's self-healing cell used `IntraBrokerDiskUsageDistributionGoal` alone. |
| `self.healing.intra.broker.goal.violation.enabled` | #26 | `self.healing.enabled` | On if disks should heal themselves. Healing only touches the violating brokers (D6, via `destination_broker_ids`). |
| `intra.broker.goal.violations.class` | #26 | `IntraBrokerGoalViolations` | Default. |
| `goal.violation.distribution.threshold.multiplier` | #26 (existing key) | 1.0 | Now also applied to the I/O goal's detection (26→16). |
| `default.log.dir.throttle` | #26 | unset (log-dir moves unthrottled) | Set it. The lab used 5242880 (5 MB/s); every self-healing run moved at that rate, then had the original value restored. Without it, self-healing and plain `rebalance_disk` copy at full disk speed. Size it per disk type. |

### Inter-broker throttling and scheduling

| config | PR | default | recommended / lab finding |
|---|---|---|---|
| `concurrency.adjuster.replication.throttle.enabled` | #13 | false | `true` together with `ThrottleAwareReplicaMovementStrategy` in `replica.movement.strategies` (below). Lab (pr13x9): with both, all moves finished at ~4% over the network capacity. #13 alone ran 66–72% over, and a fixed throttle that was too high ran 50–64% over. The switch can be flipped at runtime (`admin?replication_throttle_adjustment=`); D2: turning it off pins the operator's throttle. |
| `concurrency.adjuster.replication.throttle.target.network.utilization` | #13 | 0.8 | Default. |
| `concurrency.adjuster.replication.throttle.initial.headroom.fraction` | #13 | 0.2 | Default (added 2026-11-01). An execution without `replication_throttle` starts each broker at 0.2 of its network headroom (brokers with unknown headroom at 0.2 of the max), then the adjuster doubles a throttle while the movements fill it (>= 50% used, "slow start") until the broker's first decrease or limit violation, by steps after that. With `ThrottleAwareReplicaMovementStrategy`, admission follows this live throttle: lab (12 MB/s brokers, concurrency 4) started 2 moves per round, all 4 done in 7 min. |
| `concurrency.adjuster.min.replication.throttle` / `...max.replication.throttle` | #13 | 1 MB/s / 1 GB/s | Defaults. The lab capped `max` at 2 MB/s only to make kill tests deterministic; that is not a production value. |
| `concurrency.adjuster.additive.increase.replication.throttle` | #13 | 10 MB/s | Default. Since 2026-11-01 the step (or 5% of the NIC, if larger) applies only while the movements fill the throttle (>= 50% used), after slow start; a throttle below 25% use at two consecutive checks is lowered to the use plus a step. |
| `concurrency.adjuster.multiplicative.decrease.replication.throttle` | #13 | 2 | Default. |
| `concurrency.adjuster.replication.throttle.min.isr.check.enabled` | #13 | true | Default. Since 2026-11-03 (fix 3, `8d4dc8e7`) it slows down only the broker that is behind -- whose replica of an (At/Under)MinISR partition without offline replicas is out of sync: both its throttles halved down to their need, and no new inter-broker move to or from it until it is back in sync. The healthy brokers it shares partitions with are no longer braked (the sawtooth a large production run showed). Lab: only the paused broker was braked; brokers 1 and 2 kept climbing. |
| `concurrency.adjuster.replication.throttle.write.rate.margin` | #13 | 1.0 | Default. Since 2026-11-03 the need floor is `(1 + margin) * w` per out-of-sync replica plus `w` per in-sync follower of a moving partition (Kafka counts in-sync traffic against the throttle): 5 MB/s of writes, a kept follower in sync and one new replica need 15 MB/s from the leader, 20 MB/s once the kept follower falls behind. |
| `clear.replication.throttles.before.execution` | #30 | false | Before the first task of an execution, remove every replication throttle in the cluster (all topics' throttled replicas incl. `*`, the rates set on each live broker), keeping those of partitions still being reassigned, the rates of their brokers, cluster-wide defaults and down brokers. A failure fails the execution before it moves anything. Turn on where nothing but this Cruise Control sets throttles (it also removes other tools' throttles). |
| `replica.movement.throttle.write.rate.margin` | #9 | 0.2 | Default (used by `ThrottleAwareReplicaMovementStrategy` when the adjuster is off). |
| `replica.movement.strategies` / request param `replica_movement_strategies` (new class names) | #9, #11 | unchanged | Add `com.linkedin.kafka.cruisecontrol.executor.strategy.ThrottleAwareReplicaMovementStrategy` (with the adjuster, above). `OneReplicaPerPartitionMovementStrategy` moves one replica of a partition at a time, for RF ≥ 3 moves; it chains with the throttle-aware one. |
| `num.concurrent.partition.movements.per.logdir` | #38 | 0 (off) | 1 on HDD-based JBOD brokers: at most one movement reads from or writes to each disk at a time. The executor picks and pins the logdir of each new replica (an online logdir under the limit, preferring one with room), and a movement that would exceed the limit waits without taking its broker's slot. Lab (pr38): RF1 -> RF3 of 8 partitions, off: up to 5 movements on one logdir and new replicas 8/2/2/4 over d1..d4; on: 1 on every logdir and 4/4/4/4. Off costs nothing (no extra request). |

### Progress tracking and alerts

| config | PR | default | recommended / lab finding |
|---|---|---|---|
| `partition.movement.progress.tracking.enabled` | #29 | true | true. It reports in-flight progress, rate and ETA. Known gap (D10): a partition written at its throttle keeps growing but never catches up, so its ETA does not come true (lab item 30: ~870 s for 64 MB at 1 MB/s). The adjuster is what acts on such a movement. |
| `partition.movement.progress.check.interval.ms` | #29 | 60000 | 60000 in production: each check is one `describeLogDirs` per involved broker. The lab used 5000 only to watch progress closely. |
| `inter/intra.broker.replica.movement.rate.alerting.threshold` (existing) | — | 0.1 / 0.2 MB/s | #29's stuck-movement alert compares against these. With a very low `log_dir_throttle` (e.g. 2000 B/s) every intra move alerts. Keep the log-dir rate per move above 0.2 MB/s, or lower the threshold. |

### Persistence and recovery

| config | PR | default | recommended / lab finding |
|---|---|---|---|
| `executor.state.store.class` | #15 | `FileExecutionStateStore` | Default. |
| `executor.state.file.path` | #15 | `fileStore/executionState.json` (relative to CC's working dir) | An absolute path on storage that survives restarts and redeploys (not inside the release directory if that is replaced on upgrade). D3 writes `<path>.throttles` next to it: the throttles that could not be removed yet. |
| `resume.interrupted.execution.on.startup` | #15 | false | false is the safe default. The lab validated resuming: pr15v2 3/4/11 and pr15x30 3/5/7 resumed with nothing dangling. Turn it on if interrupted executions should continue after a restart. The guards and the throttle cleanup apply either way. |
| `resume.interrupted.execution.max.age.ms` | #15 | 3600000 | Default (a 2 h old state is cleaned up, not resumed). |
| `resume.interrupted.execution.max.count` | #15 | 3 | Default. |
| `interrupted.execution.cleanup.timeout.ms` | #15 | 3600000 | Default. Bounds the wait for in-flight reassignments before they are cancelled (the lab's 60 s run cancelled by itself). |

### Topic pinning (#34)

| config | default | recommended |
|---|---|---|
| `replica.to.broker.set.mapping.policy.class` (new option `com.linkedin.kafka.cruisecontrol.config.TopicPatternBrokerSetMappingPolicy`) | `TopicNameHashBrokerSetMappingPolicy` | For "topic X only on the 10G brokers": this policy, plus `BrokerSetAwareGoal` in the goals, plus a `topicPattern` (full-match regex) per broker set in `broker.set.config.file`. Topics that match no pattern can be placed anywhere. |
| `topics.with.min.leaders.per.broker` (existing), changed by #37 and (Integration PR#37 -> PR#34) | `""` | Topics a request cannot move (excluded, or without new replicas in an RF change) no longer fail it: they are held (not fixed, not made worse; the goal reports VIOLATED if one stays short). With `BrokerSetAwareGoal` before `MinTopicLeadersPerBrokerGoal` (the default order), a pinned topic matching this pattern stays in its broker set, and its minimum is computed over that set; with `.*` this is what makes #34's pinning work at all. |

## 2. New API surface for cruise-control-ui

### New request parameters

| endpoint | parameter | type | PR | notes for the UI |
|---|---|---|---|---|
| `POST rebalance` | `rebalance_disk_broker_by_broker` | bool | #1 | Only with `rebalance_disk=true` or `queue_rebalance_disk=true`: runs the intra-broker moves one broker at a time. |
| `POST rebalance` | `queue_rebalance_disk` | bool | #39 | With `dryrun=false` (not with `rebalance_disk=true`): once the rebalance's execution completes, the executor stays reserved for the same user task and runs a disk rebalance computed from a fresh model (`intra.broker.goals`; inherits `excluded_topics`, `included_topics`, `destination_broker_ids`, `concurrent_intra_broker_partition_movements`, `log_dir_throttle`, `rebalance_disk_broker_by_broker`). Dropped if the rebalance is stopped or fails; `stop_proposal_execution` cancels it before it starts. One user task covers both. |
| `POST rebalance` | `log_dir_throttle` | long (bytes/s) | #26 | Throttle of intra-broker (log-dir) moves; falls back to `default.log.dir.throttle`. |
| `POST rebalance`, `GET proposals`, `POST add_broker`, `POST remove_broker`, `POST fix_offline_replicas`, `POST topic_configuration` | `included_topics` | regex | #6 | Alternative to `excluded_topics` (full match). It overrides the configured exclusion, so `__.*` topics can be included explicitly. |
| `POST rebalance`, `GET proposals` | `destination_broker_ids` (existing) | list | #1, #4 | Now also scopes `rebalance_disk` to those brokers (#1), and swaps honor it (#4). |
| `POST admin` | `replication_throttle` | long or the literal `null` | #17 | Changes the replication throttle of the ongoing execution; `null` removes it, `0` pauses moves. Refused (400) with `null` while the adjuster is on (D2). |
| `POST admin` | `log_dir_throttle` | long (≥ 1) or `null` | #17 | Changes or removes the log-dir throttle of the ongoing execution. |
| `POST admin` | `replication_throttle_adjustment` | bool | #13 | Turns the throttle adjuster on or off at runtime (global; a restart reverts it to the config). |
| `POST admin` | `enable_self_healing_for` / `disable_self_healing_for` (existing) | anomaly types | #26 | New type `intra_broker_goal_violation`. |
| `GET partition_load` | `populate_disk_info` | bool | #3 | Adds the logdir of each replica. |
| `POST remove_disks` | `allow_capacity_estimation`, `verbose`, `get_response_schema`, `doAs` | bool / string | #3 | `verbose` returns the proposals and the load before the removal. |
| `POST demote_broker` | `excluded_topics`, `included_topics` | regex | #18, (Int 18->6) | The matching partitions keep (excluded) or are the only ones to get (included) a new leader; mutually exclusive (400). Without either, every topic is demoted, `__.*` included. |
| `POST demote_broker` | `skip_urp_demotion` (existing), `exclude_follower_demotion` (existing) | bool | #18 | `skip_urp_demotion=false` now demotes an under-replicated partition only to an in-sync replica on another broker, and leaves one without; the default `true` still skips every under-replicated partition. `exclude_follower_demotion=false` also moves the demoted followers to the end. |

New goal, strategy and policy names, for goal pickers and parameter dropdowns:
- Goal `IntraBrokerDiskIORateDistributionGoal` (#16).
- Strategies `ThrottleAwareReplicaMovementStrategy` (#9) and `OneReplicaPerPartitionMovementStrategy` (#11).
- Policy `TopicPatternBrokerSetMappingPolicy` (#34).

### New response fields (JSON)

**`state` (ExecutorState), #39:** `queuedExecution` (string, e.g. `REBALANCE_DISK`) while a disk rebalance is queued after the
ongoing execution; while it is prepared and executed, `triggeredTaskReason` ends with `(queued REBALANCE_DISK)`. The recovery
block (#15) gains `queuedExecutionNotResumed` when an interrupted execution had one queued: a restart does not resume it.

**Errors, #1 (bug 1):** a disk rebalance (or `remove_disks`, or a queued disk rebalance) with `dryrun=false` whose plan moves
replicas between the disks of a broker with an offline logdir fails with "Cannot move replicas between the disks of brokers
[N]: they have offline logdirs {N=[...]} ...", naming the remedy and `destination_broker_ids`.

**`rebalance` / `proposals` / `remove_disks` (OptimizationResult), #3, #16:**
- `diskStatisticsBefore`, `diskStatisticsAfter`, of type `DiskBalanceStats`:
  - `numAliveDisks`;
  - `usage`: `AVG`, `MAX`, `MIN`, `STD`, `maxSpreadWithinBroker`, `numUnbalancedDisks`, `numDisksAboveCapacityLimit`. `MAX` and `MIN` are `{utilizationPct, broker, logdir}`.
  - `ioRate`: `AVG`, `MAX`, `MIN`, `STD`, `maxRatio`, `maxSpreadWithinBroker`, `numUnbalancedDisks`. Values are `{rateKBps, ratioPct, broker, logdir}`.
- Per goal, `clusterModelStats.diskStatistics` (the same `DiskBalanceStats`).
- Per proposal, `oldReplicaLogdirs` and `newReplicaLogdirs`: broker id → logdir, intra-broker moves only.
- With `destination_broker_ids`, the stats cover the requested brokers only.

**`load?populate_disk_info=true` (brokerStats, per disk), #3:** `LeaderNwInRate`, `FollowerNwInRate`, `NwOutRate`, `PnwOutRate` in KB/s. Each is a number, or `"DEAD"` for a dead disk.

**`partition_load?populate_disk_info=true`:** `leaderLogdir`, and `followerLogdirs` (null entries for unknown logdirs).

**`state?substates=executor` (ExecutorState):**
- New state value `RECOVERING_INTERRUPTED_EXECUTION` (#15), shown while an interrupted execution is being cleaned up. New executions are refused meanwhile, and `stop_proposal_execution` ends the cleanup.
- `ongoingReplicationThrottle` (bytes/s) and `ongoingLogDirThrottleByBroker` (broker → bytes/s), present while throttled (#17).
- `ongoingReplicationThrottleByBroker` (#13, added 2026-10-31): broker → `{"leader": bytes/s, "follower": bytes/s}` (schema `BrokerReplicationThrottle`), the rates in force on each broker the ongoing inter-broker movements throttle, i.e. what the adjuster set. Present while some broker is throttled, JSON only. `ongoingReplicationThrottle` stays the base rate (with no `replication_throttle` and the adjuster on, that is `initial.headroom.fraction` x `concurrency.adjuster.max.replication.throttle`, ~205 MiB/s by default -- the rate of brokers whose headroom is unknown -- while the others start at that fraction of their headroom).
- In-flight progress (#29):
  - inter-broker: `inProgressMovedData` (MB), `inProgressDataMovementRate` (MB/s), `estimatedRemainingTimeMs`;
  - intra-broker: `inProgressIntraBrokerMovedData`, `inProgressIntraBrokerDataMovementRate`, `estimatedIntraBrokerRemainingTimeMs`;
  - per task (verbose): `movedDataInMB`, `totalDataToMoveInMB`, `dataMovementRateInMBPerSec`, `dataMovementProgressUpdateTimeMs`.
  - The rate and ETA fields are absent until the progress has been observed twice.
- `recovery` (#15, schema `InterruptedExecutionRecovery`), shown until the next execution starts:
  - fields: `uuid`, `reason`, `triggeredByUserRequest`, `startTime`, `interruptedTime`, `resumeCount`, `status`, `reasonNotResumed`, `divergences[]`, `tasksByRecoveryAction{COMPLETED, ADOPT, PENDING, ROLLBACK_IN_FLIGHT, FINISHED_WITH_ERROR, DROPPED}`, `inFlightPartitionMovements[]`, `cleanupDeadline`, `keptThrottles[]`, `error`;
  - `status` is one of `DECIDING`, `RESUMED`, `WAITING_FOR_IN_FLIGHT_MOVEMENTS`, `WAITING_FOR_KAFKA`, `CANCELLING_IN_FLIGHT_MOVEMENTS`, `REMOVING_THROTTLES`, `CLEANED_UP`, `FAILED`, `RETAINED_FOR_RESTART`;
  - `keptThrottles` lists rates set by someone else (kept) and brokers whose throttles are "retained" until they are reachable (D3).

**`state?substates=anomaly_detector`, #26:**
- `recentIntraBrokerGoalViolations` (an `AnomalyDetails` list).
- The key `INTRA_BROKER_GOAL_VIOLATION` in `selfHealingEnabled`, `selfHealingEnabledRatio` and `metrics.meanTimeBetweenAnomaliesMs`.
- The anomaly's description names the brokers to heal ("Brokers to heal: [..]", D6).

**`admin` response:**
- `replicationThrottleAdjustmentRequest`, e.g. "Replication throttle adjustment is modified (before: true after: false)" (#13).
- `ongoingConcurrencyChangeRequest` also carries the throttle messages (#17). For example:
  - "Replication throttle of the ongoing execution is set to N bytes/sec";
  - "... is removed";
  - a no-op that names the executor state, such as no ongoing movement or not throttled.

### Monitoring only (JMX, not REST)

These are for dashboards, not the UI. The full list and meanings are in `docs/wiki/User Guide/Sensors.md`.
- `Executor.ongoing-execution-{inter,intra}-broker-data-movement-{total,finished,completed,in-execution,remaining}-MB` and `Executor.ongoing-execution-duration-ms` (#24).
- `AnomalyDetector.num-of-self-healing-{started,ended}-for-<type>` and `AnomalyDetector.ongoing-self-healing-duration-ms-for-<type>`, for all 7 types including `intra_broker_goal_violation` (#24).
- `Executor.partition-data-movement-rate-MB` and `partition-movement-MB-per-second` now include in-progress data (#29), and leave out rolled-back moves (29→2).
