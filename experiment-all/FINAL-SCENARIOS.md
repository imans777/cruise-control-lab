# experiment-all — manual end-to-end scenarios (running list)

For the last manual pass before production. One entry per PR feature and per integration, added as each
step lands; at the end they become a numbered menu (`./experiment-all/final.sh N`), run against the final
branch. "E2E" = something to look at on the live lab, not a unit test. Dry runs unless marked EXECUTES.

Status: all phases A-F (steps 1-19, 21-23; step 20 was #35, removed). Final tip 218dc09f.
`./experiment-all/final.sh` lists them; `./experiment-all/final.sh <id>` shows one and runs its script (it EXECUTES: not while another run is going).

Where to run what: everything runs on the tip (`./experiment-all/run.sh N`, the sD*.sh scripts, or by hand on :9090).
PR #35 is not in the plan any more (2026-10-30: bugs to fix first); its scenarios went with it (they are in
INTEGRATION.md's appendix). Results: PROGRESS.md.

## Phase A — disk planning

| # | feature | what to do | what to see |
|---|---|---|---|
| A1 | #3 disk-level stats | `./experiment-all/run.sh 1`, or by hand: `rebalance?rebalance_disk=true&dryrun=true&verbose=true` | per goal: `DISKS:{alive: 12}` + `DISK USAGE` and `DISK IO RATE` lines only (no broker AVG block); summary `Disk usage balance (before -> after): unbalanced disks a of 12 -> b of 12 ...`; per-logdir rows in the load tables; proposals as `[1-/var/lib/kafka/d1, ...] -> [...]` |
| A2 | #3 remove_disks + Int 1->3 | `remove_disks?brokerid_and_logdirs=1-/var/lib/kafka/d2&dryrun=true&verbose=true` | load before and after the removal (d2 empty, not DEAD), broker 1's capacity drops by d2's; summary `Disk usage balance of brokers [1] (before -> after)`, counts only broker 1's disks (4 before, 3 after) |
| A3 | #8 phantom disk | `./experiment-all/run.sh 2`, or by hand: capacity file with a d5 on broker 1 that Kafka lacks (`pr8/capacity-phantom.json`) | WARN `Ignoring disk /var/lib/kafka/d5 on broker 1 ...`; `/load` shows broker 1 at 40000 MB, no d5; no proposal targets d5 |
| A4 | #8 failed disk | `./experiment-all/run.sh 3`, or by hand: `./faildisk.sh 3 d1`, then `/load?populate_disk_info=true` and a disk dry run; `./faildisk.sh restore` | b3/d1 DEAD and its capacity gone from broker 3; with a capacity file that does not list the failed dir, still 200 (base: NPE) |
| A5 | #10 busy loop | `./experiment-all/run.sh 4`, or by hand: overlay `disk.balance.threshold=1.0`, disk dry run | `IntraBrokerDiskUsageDistributionGoal` answers in ~1 ms (base ~6000 ms) |
| A6 | #10 two-way swap | `./experiment-all/run.sh 5`, or by hand: `./pr10/run.sh 4` (capacity split that needs a swap) | a swap exchanges the disks of both replicas |
| A7 | #7 own intra band | `./experiment-all/run.sh 6`, or by hand: overlay `disk.balance.threshold=1.1` + `intra.broker.disk.balance.threshold=1.4` | disk goal FIXED with the loose plan while inter-broker `DiskUsageDistributionGoal` still uses 1.1; summary's unbalanced count uses the intra band (Int 7->3) |
| A8 | #1 scope | `./experiment-all/run.sh 10`, or by hand: `rebalance?rebalance_disk=true&destination_broker_ids=2&dryrun=true&verbose=true` | only broker 2's log dirs change; summary `... of brokers [2]`, `numAliveDisks` 4 (Int 1->3) |
| A9 | #1 broker by broker — EXECUTES | `rebalance?rebalance_disk=true&rebalance_disk_broker_by_broker=true&dryrun=false` | executor moves one broker's disks at a time (`/state?substates=executor&verbose=true`, log lines per broker); then `./topics.sh --no-prefill` to reset |
| A10 | #16 I/O goal | `./experiment-all/sA.sh a`, or by hand: overlay with `IntraBrokerDiskIORateDistributionGoal` in `intra.broker.goals` (`pr16/overlays/overlay-pr.properties`), disk dry run | goal stats disk-level only with `DISK IO RATE:{unbalanced: n maxRatio: x% (broker b logdir) ...}`; second summary line `Disk I/O balance (before -> after)`; JSON `diskStatistics.ioRate` (Int 16->3) |
| A11 | #16 scoped (Int 16->1) | `./experiment-all/sA.sh a`, or by hand: A10 + `destination_broker_ids=2` | only broker 2 changes; both summary lines say `of brokers [2]` |
| A12 | #16 threshold (Int 16->7) | `./experiment-all/sA.sh b`, or by hand: A10 with `intra.broker.disk.balance.threshold=1.05` vs `3.0`, `intra.broker.disk.io.balance.threshold` unset | the I/O unbalanced count follows the intra threshold |
| A13 | #1 bug 1: offline log dir — EXECUTES (refused) | `./experiment-all/run.sh 56` (fails broker 3's d4, restores it) | `rebalance_disk` with `dryrun=false` touching broker 3: HTTP 500 "Cannot move replicas between the disks of brokers [3]: they have offline logdirs {3=[/var/lib/kafka/d4]}", executor stays `NO_TASK_IN_PROGRESS`, no future replica; `destination_broker_ids=1,2` runs |

## Phase B — request scoping and placement

| # | feature | what to do | what to see |
|---|---|---|---|
| B1 | #4 swaps honor destination_broker_ids | `./experiment-all/run.sh 12`, or by hand: `./pr4/run.sh` (tilted capacities, load frozen) | swap proposals only between allowed brokers |
| B2 | #6 included_topics | `./experiment-all/run.sh 14`, or by hand: `rebalance?included_topics=hot&dryrun=true` vs `excluded_topics=^(?!(hot)$).*` | identical plans; only `hot` moves |
| B3 | #34 topic pinning | `./pr4/run.sh 11..16` tier layout, `BrokerSetAwareGoal` + `TopicPatternBrokerSetMappingPolicy` (`hot` -> 10G set), two plain rebalances | `hot` stays on the 10G set, other topics move freely; `included_topics=<excluded-topic>` with Hash policy fails "not brokerSet-aware" (Int 34->6 doc) |
| B4 | #12 / Int 12->7 docs | Configurations.md `disk.balance.threshold` / `intra.broker.disk.balance.threshold` rows | intra goals' fallback described |
| B5 | #37 min-leaders topics held (pattern `.*`, min 0) | `./experiment-all/run.sh 62` (excluded_topics), `63` (RF change), dry runs | 200 instead of "cannot be excluded" / "Cannot make broker N have at least M leaders from topic ..."; the held topic gets no proposal, the goal reports VIOLATED |
| B6 | Int 37->34 pinned min-leaders topic | `./experiment-all/run.sh 64` (dry run, pin cell) | under `.*`, the pinned `lab-pr37-z` moves onto brokers 2,3 only, both goals FIXED, no "mapped to a broker set but are excluded" WARN (before: z left on broker 1) |

## Phase C — inter-broker throttling and scheduling

| # | feature | what to do | what to see |
|---|---|---|---|
| C1 | #25 batched RPCs — EXECUTES | any throttled inter-broker rebalance, `./bench.sh` + the RPC counter (HARNESS "Counting a build's AdminClient RPCs") | one describe/alter per batch, not per broker/topic |
| C2 | #30 leftovers — EXECUTES | `./experiment-all/run.sh 17`, or by hand: throttled rebalance, then stop it or make a broker unreachable during the clear (`./pr30/run.sh`) | `Retaining the replication throttles of brokers [...]` WARN, then the sweeper removes them; nothing left (`./throttle.sh` status) |
| C3 | #30 on #25 (port) — EXECUTES | `./experiment-all/run.sh 16`, or by hand: cluster-wide default throttle set (`kafka-configs --entity-default`), then a throttled rebalance | CC's broker-level rates removed, the cluster default stays, verification converges |
| C4 | #5 RF decrease — EXECUTES | `./pr5/run.sh` (offline replica / lagging follower) | RF decrease allowed; removal-only moves set no throttle |
| C5 | #13 adjuster — EXECUTES | `./experiment-all/run.sh 18`, or by hand: `concurrency.adjuster.replication.throttle.enabled=true`, no `replication_throttle`, `./pr13/run.sh` | per-broker rates move with headroom; `/state` shows them; they survive every new task batch (Int, #13 on #25) |
| C6 | #9 + #13 — EXECUTES | `./pr13x9/phases*.sh` arm "mixed" | moves admitted against headroom, ~4% over capacity, all finish |
| C7 | #11 + #9 + #13 — EXECUTES | `replica_movement_strategies=OneReplicaPerPartitionMovementStrategy,ThrottleAwareReplicaMovementStrategy`, RF3 moves | one replica per step; steps admitted within the budget; no "made no progress ... raised" log on step 2+ (Int 11->13) |
| C8 | #38 one movement per logdir — EXECUTES | `./experiment-all/run.sh 57` (off) then `58` (limit 1) | off: up to 5 movements on one logdir; on: at most 1 on every logdir of every broker, new replicas 4/4/4/4 over d1..d4, "waits for a logdir" INFO lines |

## Phase D — intra-broker execution

| # | feature | what to do | what to see |
|---|---|---|---|
| D1 | #2 rollback — EXECUTES | `./experiment-all/run.sh 19`, or by hand: throttled disk rebalance, `stop_proposal_execution` mid-copy (`./pr2/run.sh`) | in-progress intra moves rolled back (futures gone), tasks DEAD |
| D2 | #26 detection + D6 — EXECUTES | `./experiment-all/sD6.sh`: START layout, a `rebalance_disk` scoped to broker 3 evens out broker 3 only, then pr26's selfheal cell | anomaly `Brokers to heal: [1, 2]`; the healing execution moves log dirs on brokers 1 and 2 only, broker 3's replica -> log dir map unchanged |
| D3 | #26 log-dir throttle — EXECUTES | `./experiment-all/run.sh 21`, or by hand: `rebalance_disk=true&log_dir_throttle=1048576` | `replica.alter.log.dirs.io.max.bytes.per.second` set during, original restored after |
| D4 | #17 dynamic throttles — EXECUTES | `./experiment-all/run.sh 23`, or by hand: during an execution `admin?replication_throttle=X`, `admin?log_dir_throttle=Y`, `replication_throttle=null` (adjuster off) | rates change live; `ongoingReplicationThrottle` in `/state`; null removes it |
| D4b | the request from 2026-10-30 — EXECUTES | `rebalance?rebalance_disk=true&verbose=true&log_dir_throttle=2000&destination_broker_ids=1&dryrun=false`, then `state?substates=executor&verbose=true` | `INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS`, `ongoingLogDirThrottleByBroker {1: 2000}`, only broker 1's log dirs move (#1). 2000 is bytes/s, so the copies crawl: `stop_proposal_execution` ends it and #2 rolls the in-flight copies back. With #35 in the branch it was refused in ~35 ms (`user_tasks`: CompletedWithError) |
| D5 | D2 (Int 17->13) — EXECUTES | `./experiment-all/sD2.sh` (~8 min), or by hand: adjuster on: `admin?replication_throttle=X` (X on every broker, the adjuster may move it), then `replication_throttle_adjustment=false` (X back, holds to the end); `replication_throttle=null` while on | 400 "turn replication_throttle_adjustment off first" |
| D6 | Int 17->9 — EXECUTES | ThrottleAware strategy without the adjuster, low `replication_throttle`, then raise it via `admin` | more movements admitted right after the raise |
| D9 | #17 /state lock fix (#17's 5th commit) — EXECUTES | during any throttled inter-broker execution (C1, C5, D4) poll `state?substates=executor&json=true` every 2 s | always 200 with `ExecutorState`, never 202 "in progress" while the throttles are being set, verified or adjusted (`grep '" 202 ' logs/kafkacruisecontrol-request.log`) |


## Phase E — observability

| # | feature | what to do | what to see |
|---|---|---|---|
| E1 | #24 execution-progress gauges — EXECUTES | `./experiment-all/run.sh 25` (throttled inter-broker rebalance), or by hand with JMX on 9099 (`./pr24/cc.sh pr` serves experiment-all via run.sh): `java -cp pr24/jmx Pr24Jmx watch 2000` | `ongoing-execution-{inter,intra}-broker-data-movement-{total,finished,completed,in-execution,remaining}-MB` and `ongoing-execution-duration-ms` move with the execution and read 0 once it ends |
| E2 | #24 per-anomaly-type self-healing sensors + Int 24->26 | `./experiment-all/sE.sh` part 1, or `java -cp pr24/jmx Pr24Jmx dump` | `num-of-self-healing-{started,ended}-for-<type>` and `ongoing-self-healing-duration-ms-for-<type>` for all 7 types incl. `intra_broker_goal_violation`; every live Executor/AnomalyDetector sensor is in Sensors.md |
| E3 | #29 in-flight progress — EXECUTES | `./experiment-all/run.sh 28` (throttled disk rebalance), or by hand: `rebalance?rebalance_disk=true&log_dir_throttle=2097152&dryrun=false`, then `state?substates=executor&json=true` every few s | `inProgressMovedData`, `inProgressDataMovementRate`, `estimatedRemainingTimeMs` (inter) / `estimatedIntraBrokerRemainingTimeMs` (intra) grow / count down while copies run |
| E4 | #29 stuck-movement alert — EXECUTES | `./experiment-all/run.sh 29` | a stalled movement alerts in seconds (LAB-EXECUTOR-ALERT / "Slow tasks are detected") instead of after task.execution.alerting.threshold.ms |
| E5 | Int 29->2 rolled-back moves are not moved data — EXECUTES | `./experiment-all/sE.sh` part 2 (pr2's stop mid-copy under JMX) | after the stop and #2's rollback, `partition-data-movement-rate-MB` grew by about what was copied (98 MB on 2026-10-30), not by the 2238 MB of rolled-back moves; `...-intra-broker-data-movement-completed-MB` stays 0 |
| E6 | Int 29->24 / 29->13 docs | Sensors.md (remaining-time note) and Configurations.md `partition.movement.progress.tracking.enabled` | the remaining time points at `estimatedRemainingTimeMs`; the growth-based rate's gap (a partition written at its throttle grows but never catches up) is documented, and the adjuster is named as what acts on it (D10) |

## Phase F — recovery (PR #15 and its integrations)

Config for the resume scenarios: `resume.interrupted.execution.on.startup=true` (the pr15v2 `vr` cell). The state file is
`<repo>/fileStore/executionState.json`; the retained throttles are next to it in `executionState.json.throttles` (D3).

| # | feature | what to do | what to see |
|---|---|---|---|
| F1 | #15 control | `./experiment-all/run.sh 32` | the state file appears during a throttled execution and is gone after it |
| F2 | #15 kill -9, resume off — EXECUTES | `./experiment-all/run.sh 33`, or by hand: a throttled execution, `kill -9` the CC JVM mid-move, start it again | `/state` shows `RECOVERING_INTERRUPTED_EXECUTION` + a `recovery` block, a new execution is refused until the cleanup ends, then nothing dangles |
| F3 | #15 kill -9, resume on — EXECUTES | `./experiment-all/run.sh 34` | the execution is resumed with the same UUID, the in-flight move adopted and finished |
| F4 | #15 guards | `./experiment-all/run.sh 36` (diverged), `41` (2 h old) | no resume, cleanup only, with the reason in `recovery.reasonNotResumed` |
| F5 | D3 (Int 15->30) retained throttles survive restarts — EXECUTES, KAFKA3 | `./experiment-all/run.sh 43` (pr15v2 12: kafka3 down at the restart), or `52` / `53` / `54` (pr15x30 9-11 with experiment-all as the wired cell) | a broker that is down during the cleanup keeps its rate in `executionState.json.throttles` ("retained" in `recovery.keptThrottles`), and it is removed once the broker is back, also across another restart |
| F6 | #15 value-matched cleanup (+ the 15->26 fix) — EXECUTES | `./experiment-all/run.sh 37` | an operator's rate set while CC was down is kept and listed in `keptThrottles`, and stays kept afterwards (it was removed by a later sweep before the fix in 218dc09f) |
| F7 | Int 15->26 log dir throttle across a crash — EXECUTES | `./experiment-all/sF.sh 1` | the `.throttles` file carries `logDirThrottles` after the kill; after the restart no broker keeps the execution's `replica.alter.log.dirs.io.max.bytes.per.second`, and the file is gone |
| F8 | Int 15->13 adjuster-only throttle across a crash — EXECUTES | `./experiment-all/sF.sh 2` | an execution without `replication_throttle` (adjuster on) is throttled; after the kill and the restart no broker rate and no throttled replica is left |
| F9 | Int 15->17 + D2 across a crash — EXECUTES | by hand, resume on and the adjuster on: start a throttled rebalance, `admin?replication_throttle=X`, then `admin?replication_throttle_adjustment=false`, then kill -9 and start CC again | the resumed execution runs at X on every broker, and `state?substates=executor` / `admin` shows the adjustment switched off again (log: "Replication throttle adjustment was disabled during the execution -- disabling it again") |
| F10 | Int 15->1 broker by broker across a crash — EXECUTES | by hand, resume on: `rebalance?rebalance_disk=true&rebalance_disk_broker_by_broker=true&dryrun=false`, kill -9 while broker 1's moves run, start CC again | the resumed execution still moves one broker's log dirs at a time (log lines per broker), not all at once |
| F11 | Int 15->5 | unit test only (ReplicationThrottleHelperTest#testClearThrottlesForProposalsLeavesRemovalOnlyMovementsAlone) | a recovered execution with a replication factor decrease leaves an operator's rate on the broker it shrinks |

## Phase G — queued disk rebalance (PR #39 and its integrations)

| id | feature | do | see |
|---|---|---|---|
| G1 | #39 queue_rebalance_disk — EXECUTES | `./experiment-all/run.sh 59` | one user task: inter-broker moves (`queuedExecution: REBALANCE_DISK` in `/state`), then `(queued REBALANCE_DISK)` and the disk moves planned after the rebalance; a disk dry run afterwards plans nothing |
| G2 | #39 dropped on stop — EXECUTES | `./experiment-all/run.sh 60` | stop during the rebalance: no disk move, user task CompletedWithError, operation log "queued REBALANCE_DISK is dropped" |
| G3 | #39 nothing between brokers — EXECUTES | `./experiment-all/run.sh 61` | `goals=RackAwareGoal`: the disk rebalance starts right away |
| G4 | Int 39->1 broker by broker — EXECUTES | `./experiment-all/run.sh 65` | the disk phase moves one broker's log dirs at a time, throttled (log lines per broker) |
| G5 | Int 39->15 restart — EXECUTES | by hand, resume on: a throttled `rebalance?queue_rebalance_disk=true&dryrun=false`, kill -9 mid-move, start CC | `recovery.queuedExecutionNotResumed: REBALANCE_DISK` and an alert; the resumed rebalance finishes, no disk phase follows |
