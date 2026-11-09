# BUGS-TO-FIX: verification, design, effort, placement

2026-11-03. Covers the 3 bugs and the 4 features in BUGS-TO-FIX.md; the UI items are not covered. Nothing is implemented.
Verified against experiment-all **8d4dc8e7** (fork tip, worktree `builds/cc-ea-next`). Code references are relative to
`cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/` at that commit.

Effort scale, in changed main-code lines (tests are listed separately): XS < 50, S 50-150, M 150-400, L > 400.

## Status (2026-11-03, after the maintainer's decisions)

| Item | Decision | Done |
|---|---|---|
| Bug 1 | in PR #1, fail (no quiet skip) | fork #1 commit `3fa43697` (= upstream #2440); folded into (PR#1); lab `pr1/run.sh 11` |
| Bug 2, bug 3, feature 1 | OK for now, ignored | -- |
| Feature 2 | OK | fork #39 / upstream #2483 (issue #2482); experiment-all phase G: (PR#39), (Integration PR#39 -> PR#15), (Integration PR#39 -> PR#1); lab `pr39/` |
| Feature 3 | dedicated PR | fork #37 / upstream #2480 (issue #2479); experiment-all after #34: (PR#37), (Integration PR#37 -> PR#34) |
| Feature 4 | after #11, separate PR, same issue as #9 | fork #38 / upstream #2481 (relates to #2382); experiment-all after #11: (PR#38), resolved against #9/#11/#13/#1; lab `pr38/` |

Corrections to the analysis below, found while implementing:
- Feature 3 (c) was wrong. On main and on #34, BrokerSetAwareGoal **skips** every topic matching
  `topics.with.min.leaders.per.broker` (accepts any action on it; #34 only logs a WARN when the policy pins one), so nothing
  fails: with `.*`, no topic is pinned at all. The failure appears once the pin is enforced, which
  (Integration PR#37 -> PR#34) now does when BrokerSetAwareGoal comes first, together with MinTopicLeadersPerBrokerGoal
  counting only the pinned broker set (without that: "Cannot make broker 0 have at least 1 leaders from topic hot").
- Feature 2 with #15: the queued disk rebalance is not re-queued after a restart; it is reported as not resumed
  (`queuedExecutionNotResumed`, notifier alert). Self-healing never queues one, and the request's `goals` apply to the
  rebalance only (the disk phase uses `intra.broker.goals`); both are possible follow-ups.
- Feature 4: space only ranks the candidate destination logdirs; it never blocks a movement (#35's job), so the limit
  cannot deadlock on a full broker.

## Summary

| Item | Verdict | Fix | Effort | Place in experiment-all |
|---|---|---|---|---|
| Bug 1: rebalance_disk with an offline disk | Confirmed (the error comes from the move itself, not describeLogDirs) | Refuse the execution when the plan moves log dirs on a broker that has an offline log dir | S | New PR in phase A, right after #1 |
| Bug 2: two adjuster fields in the state file | Not redundant. One case is recorded wrong | Replace both fields with one field that has 3 values; record the switch at execution start | XS-S | Fold into (Integration PR#15 -> PR#13) and (Integration PR#15 -> PR#17) |
| Bug 3: set resume to true after the fact | Not possible today, by design | Resume on demand through `admin`, without a restart | M | New PR right after #15 |
| Feature 1: cancel one movement | Feasible. A cancel cannot reuse DEAD (one DEAD task stops the execution) | Queue cancel requests for the execution thread. In-progress moves go ABORTING -> ABORTED (rolled back); pending moves go straight to ABORTED | L | New PR in phase D, after #17 |
| Feature 2: queue rebalance_disk after a rebalance | Feasible. It needs a hand-off with no gap; today nothing reserves the executor between two executions | `rebalance?queue_rebalance_disk=true`. A completed execution goes straight into the disk phase under the same uuid, after waiting for a complete model | M | New PR in a new phase G, after #15 |
| Feature 3: MinTopicLeadersPerBrokerGoal | (a) and (b) confirmed, your `.*` / `0` config triggers them; (c) corrected: the pin is silently dropped, see Status | Topics the request cannot move are held (not fixed, not failed on, not made worse); broker sets are honored | M | New PR in phase B, right after #34 |
| Feature 4: one movement per disk | The 2026-11-01 notes still hold | CC tracks how busy each disk is, picks and pins the destination disk (reusing PR #20's helper), and the planner adds a disk check | M-L | New PR in phase C, after #11 |

---

## Bug 1: rebalance_disk on a broker with an offline log dir

**Verified.** One correction: the failure is not in `describeLogDirs`. Kafka refuses to create a future replica on a broker
while **any** of its log dirs is offline (`LogManager.getOrCreateLog`: `!isNew && offlineLogDirs.nonEmpty` ->
KafkaStorageException). This was established on your real 3.7.2 cluster on 2026-10-31: broker 2195 had a failed disk12,
and all 6 moves between its healthy disks died within ~60 ms. `alterReplicaLogDirs` returns only the error code, so CC
logs the generic "Disk error when trying to access log file on the disk." and marks the task DEAD
(`executor/ExecutorAdminUtils.java:325-328`). `describeLogDirs` only reports the dead dir with an error. The null log dir
it reports for that dir's replicas is already handled (`ExecutorAdminUtils.java:83-91`, so the old NPE is gone).

What CC already knows, and why it still plans these moves:
- The model marks the disk DEAD and the broker BAD_DISKS (`model/Broker.java:533`, `model/ClusterModel.java:338`).
- The intra-broker goals skip the dead disk (`analyzer/goals/IntraBrokerDiskCapacityGoal.java:104,221`) but still plan
  moves between the broker's healthy disks. Kafka refuses exactly those moves.
- Self-healing is not affected. `GoalViolationDetector` skips all goal-violation detection, including #26's intra-broker
  violations, while any broker has a bad disk (`detector/GoalViolationDetector.java:393`).

**Design**
1. Add a check in `Executor.sanityCheckExecuteProposals`. That one place covers `rebalance_disk`, `remove_disks`, a
   resumed execution (#15) and the queued disk rebalance of feature 2. The check:
   - takes the brokers that have a log-dir move in the proposals,
   - sends one `describeLogDirs` to them (live data; the model may be minutes old),
   - refuses the execution if any of their dirs reports an error. The message names the broker and its offline dirs,
     the remedies, and the scope workaround. Example: "Broker 2195 has offline log dir(s) [/data/disk12]. Kafka refuses
     every log-dir move on a broker with an offline log dir. Replace the disk, or remove it from log.dirs and restart
     the broker, then retry. To balance the other brokers now, leave 2195 out with destination_broker_ids."
2. Only brokers that the plan touches are checked. A broker with a bad disk whose healthy disks need no move does not
   block the others.
3. `dryrun=true` is unchanged. The broker stats already print the disk as DEAD (#3's disk details). A one-line warning in
   the dry-run result is optional (XS).

Alternative (not recommended, because you asked for an error): the intra-broker goals skip BAD_DISKS brokers, so no
impossible move is ever planned. This is quieter when all brokers are in scope, but it fails silently.

**Effort.** S: ~40-60 main lines and ~80 test lines. The unit test mocks a `describeLogDirs` that returns one dir with
an error. Lab test: fail a log dir the way the pr2 offline-dir scenario does, then run `rebalance_disk dryrun=false`.

**Place.** The same gap exists on upstream main, so this is a standalone fork PR that can also go upstream. It goes in
phase A right after #1, as `(PR#new) Refuse log-dir moves on brokers with an offline log dir`, followed by
`(Integration PR#new -> PR#1)`. The integration commit adds the `destination_broker_ids` hint, because main has no broker
scope for `rebalance_disk`.

**Kafka 2.7.2.** The same broker rule exists with ZooKeeper and JBOD (since 1.0). The same fix applies.

---

## Bug 2: `replicationThrottleAdjustmentDisabled` and `replicationThrottleAdjusted`

**Verdict: they are not redundant. Each one carries a different bit, and both are read on recovery.**

| Field | Added by | Meaning | Read on recovery |
|---|---|---|---|
| `replicationThrottleAdjusted` | (Integration PR#15 -> PR#13), also updated by the D2 commit | **Sticky**: the adjuster was on at some point during this execution. Set at start from the switch (`executor/Executor.java:2004,2144`); every switch ORs it in (`:1856`) | The adjuster's per-broker rates match no single value. Recovery therefore skips the throttle-value check (`:3013`) and removes leftovers without matching values (`:3067,3344`). An execution throttled only by the adjuster, with no `replication_throttle`, still counts as throttled (`:3232`) |
| `replicationThrottleAdjustmentDisabled` | (Integration PR#15 -> PR#17) | **D2**: the operator switched the adjuster off during this execution. Only the admin switch writes it (`:1855`) | A resumed execution switches the adjuster off again (`:3075`), so the operator's throttle keeps holding |

Your file shows `false` / `true`: the adjuster was on the whole time. That is the normal case.

**Finding: the switch is not recorded at execution start.** Under D2, the switch stays off across executions. Suppose
you switch the adjuster off **before** an execution. The file then says `false` / `false`. After a restart the switch
reverts to the config (on), and the resumed execution runs **with** the adjuster even though it ran without it before.
Your manual throttle stops holding.

**Design: one field with three values.**
```
"replicationThrottleAdjuster": "ON" | "TURNED_OFF" | "OFF"
```
- `ON`: the switch was on at the last checkpoint. Per-broker rates are possible. On resume, the config decides.
- `TURNED_OFF`: the adjuster was on at some point, and the operator switched it off. Per-broker rates may remain; the
  operator's throttle holds. On resume, the adjuster is switched off again.
- `OFF`: the adjuster was never on during this execution. On resume, it is switched off again (this fixes the finding).
  Recovery matches throttles by value, as it does today.

The serde also reads the old pair, because the remote CC (b2db4814) writes it:
- `true` / `false` -> `ON`
- `true` / `true` -> `TURNED_OFF`
- `false` / any -> `OFF`

A smaller alternative keeps both booleans: rename them (for example `replicationThrottleAdjusterUsed` and
`replicationThrottleAdjusterTurnedOff`) and record the switch at start. I recommend the single field: it removes the one
combination that cannot happen and reads as one fact.

**Effort.** XS-S: ~40 main lines and ~60 test lines (an old-format case in PersistedExecutionStateSerdeTest, and an
ExecutorRecoveryTest case for "switched off before the start").

**Place.** No new PR. Fold the field into (Integration PR#15 -> PR#13) and the D2 values plus the start-time record into
(Integration PR#15 -> PR#17). Both are integration-only commits, so no upstream PR changes.

---

## Bug 3: start with `resume.interrupted.execution.on.startup=false`, then set it to true and restart again

**Verdict: no. This is deliberate. Three separate things block it:**
1. The first start re-saves the state with `cleanupOnly=true` before it cleans up (`executor/Executor.java:3141-3144`).
   Every later start refuses: "an earlier start of Cruise Control already decided not to resume it" (`:2927`).
2. The cleanup waits for the in-flight reassignments, for at most `interrupted.execution.cleanup.timeout.ms` (1 h). It
   then cancels whatever is left, removes the leftover throttles, and **deletes the state file** (`:3346`). After that,
   nothing is left to resume.
3. Even with the file intact, `resume.interrupted.execution.max.age.ms` applies: at most 1 h since the last progress.

**Is it good design?** The guard is right. Using a restart as the trigger is not.
- The guard is right: a start that has decided to clean up removes throttles, may cancel in-flight moves, and lets new
  executions run. A later start must not resume an old plan on top of that.
- The trigger is wrong: "change the config and restart" is a slow, blind way to make a one-off decision. And the case you
  want to undo, a config mistake, is the only reason not to resume that has no safety concern behind it.

**Design: resume on demand, with no restart.**
- Add a new parameter, `admin?resume_interrupted_execution=true`. It is valid while the interrupted execution is still
  known:
  - while the cleanup is waiting (`RECOVERING_INTERRUPTED_EXECUTION`), and
  - after the cleanup finished: the cleanup then **keeps** the state file (marked as cleaned up) instead of deleting it.
    The file goes away when a new execution starts (which overwrites it) or when the max age passes.
- It runs the same checks as a start: reconcile, cluster divergences, max age, max count. The config flag is not checked.
- Persist **why** a start did not resume. Only a decision made because the config was off can be overridden. A start that
  refused for a real reason (too old, cluster changed, max count reached, failed to reconcile) stays final.
- If the cleanup is still waiting, it stops waiting **without** cancelling the in-flight reassignments. Today, stopping the
  cleanup cancels them. The resumed execution adopts them (#15's ADOPT).
- The `/state` `recovery` block gets `resumable: true` and the hint.

Cheaper options:
- XS: the message only, for example "...not resumed because the config is off; this is final, re-run the rebalance".
- S: set `cleanupOnly` only for real reasons and keep the file until the max age. Your "restart again" would then work
  within 1 h, but it is still driven by a restart, and the cleanup has already removed throttles.

**Effort.** M: ~150-220 main lines and ~150 test lines. Lab: the pr15v2 kill -9 scenarios with resume off, then resume
through `admin`.

**Place.** A new fork PR right after #15 (end of phase F): `(PR#new) Resume an interrupted execution on demand`. It needs
#15 throughout. Keeping it separate leaves fork #15 and upstream #2464 unchanged while they are under review.

---

## Feature 1: cancel one movement (pending or in progress)

**What the code allows today.** Mapped on 8d4dc8e7; the two decisive points were re-checked by hand.
- **A cancel cannot reuse DEAD.** Any DEAD inter-broker task stops the whole execution when no stop is set
  (`executor/Executor.java:4561-4565`).
- **Cancelling in Kafka by hand does not work.** A reassignment that disappears from `listPartitionReassignments` is
  resubmitted by CC (`executor/ExecutionUtils.java:1391`, via `maybeReexecuteInterBrokerReplicaTasks`). Intra-broker
  moves are resubmitted the same way.
- Allowed state changes (`executor/ExecutionTask.java:83-89`): PENDING -> IN_PROGRESS only; IN_PROGRESS -> ABORTING / DEAD /
  COMPLETED; ABORTING -> ABORTED / DEAD.
  - A pending task cannot be aborted today.
  - `ExecutionTaskTracker.markTaskState` (`:198-200`) removes the task from its old-state set **before** the state change
    is validated. An invalid change therefore throws and also loses the task.
- The pieces that exist:
  - ABORTING -> ABORTED, with a done check of "replicas == old or new" (`ExecutionProposal:138`). This fits a rolled-back
    movement.
  - `submitReplicaReassignmentTasks` sends `Optional.empty()` (a cancel) for ABORTING tasks.
  - PR #2's `ExecutorAdminUtils.cancelIntraBrokerReplicaMovements` (`:347`) cancels log-dir moves: `alterReplicaLogDirs`
    to the current dir.
  - `ExecutionTaskPlanner.removeInterBrokerReplicaMovementTasks(Set<TopicPartition>)` (`:597`) removes **all** #11 steps
    of a partition.
  - #30's per-task throttle cleanup runs for every task that is no longer PENDING or IN_PROGRESS.
- None of these needs a notification: #9's budget and #13's adjuster are rebuilt from in-progress tasks on every pass.
  #26's log-dir throttle is per broker and is restored when the execution ends.

**Design**
- **Unit of cancel.**
  - Inter-broker: a partition. This covers all its #11 steps and its leadership task. If the leadership task stayed
    pending, #15's resume would pick the partition up again.
  - Intra-broker: one replica, i.e. a partition on a broker.
  - Leadership-only tasks: not cancellable (they are instant).
- **API.** A new POST endpoint, `cancel_movements?execution_ids=12,57` or `?partitions=foo-3,bar-0`. The UI's cross button
  has the `executionId` from `/state`. The response gives a status per movement: CANCELLING (rollback sent), CANCELLED
  (was pending), ALREADY_FINISHED, or NOT_FOUND. Wiring: copy `stop_proposal_execution` (endpoint enum, request and
  parameter config, request and result classes, yaml).
- **Thread safety.** The request only adds to a queue. The execution loop drains the queue at the top of each pass, as it
  handles the stop signal. Latency is at most one `execution.progress.check.interval.ms`, the same as a stop.
- **Pending tasks.** Remove them from the planner (all steps, plus the leader task). In the tracker, mark them
  PENDING -> ABORTED; this needs a new allowed state change. Their data size leaves **total and remaining**. It must not
  be credited as moved data (the old DEAD over-crediting issue).
- **In-progress inter-broker tasks.** Mark them IN_PROGRESS -> ABORTING and send `alterPartitionReassignments(tp -> empty)`.
  The existing done check turns the task ABORTED once the replicas are back. If the move finished first, the task is
  reported COMPLETED. ABORTED does not trigger a stop. A resubmit of an ABORTING task is a cancel again, so it does no
  harm (this needs a test).
- **In-progress intra-broker tasks.** Use PR #2's helper, then ABORTING -> ABORTED once the future replica is gone.
  `maybeReexecuteIntraBrokerReplicaTasks` must skip ABORTING tasks. Otherwise it would restart the move.
- **#11 steps.** A rollback undoes only the current step, so the partition stays at the placement after the last step
  that finished. That placement is valid (same RF), and `/state` reports it.
- **Visibility.** ExecutionTask gets a `cancelledByOperator` flag, shown in the `/state` JSON. ExecutorState gets
  cancelled counts and MB. The #29 stuck-movement alert can name the cancel call. No new state value is needed, so the
  #24 gauges, the UI's state names and the serde stay as they are.
- **#15.** ABORTING/ABORTED are already persisted. Recovery rolls back an ABORTING task that is still in flight
  (`ROLLBACK_IN_FLIGHT`) and treats ABORTED as finished. Because cancel covers every task of the partition, nothing is
  left PENDING, so the partition is not resumed. Optional: persist the flag for the recovery summary.
- **Warnings in the response.** Cancelling a move of `remove_broker` or `demote_broker` leaves that broker not drained.
  Cancelling an RF-change move leaves that partition's RF unchanged.

**Effort.** L: ~350-500 main lines (endpoint ~120, queue and handling ~150, planner/tracker changes and accounting ~80,
state and JSON ~40) and ~300-400 test lines. Lab: cancel a running inter-broker move, a pending move, a running log-dir
move, a #11 multi-step partition, and restart after a cancel.

**Place.** Phase D, after #17. It is a runtime control of a running execution, like #17. It uses #2's intra cancel and
comes before #24, #29 and #15, which then adapt to it. The fork PR on main covers inter-broker and pending cancels.
`(Integration PR#new -> PR#2)` adds the in-progress log-dir cancel. `(Integration PR#15 -> PR#new)` and
`(Integration PR#29 -> PR#new)` follow later.

**Kafka 2.7.2.** It works: cancelling a reassignment needs KIP-455 (2.4+), and cancelling a log-dir move needs 1.1+.

---

## Feature 2: queue a disk rebalance after a rebalance

**What exists.** Nothing chains executions today. There are three gaps:
- **No hook when an execution completes.** `notifyFinishedTask` makes fixed calls: the user task, the self-healing state,
  and the notifier (`executor/Executor.java:3763-3797`).
- **Nothing reserves the executor between two executions.** After `clearCompletedExecution` (`:3800-3813`), whoever calls
  `setGeneratingProposalsForExecution` first wins. An anomaly fix, for example, can be ignored only while the state is not
  `NO_TASK_IN_PROGRESS` (`detector/AnomalyDetectorManager.java:440-446`).
- **The state file is deleted at the end of the execution** (`:3617-3621`), which is exactly the hand-off point.

The parts you can reuse:
- `rebalance_disk` always builds a fresh model: `describeLogDirs` on every build, and the proposal cache is never used
  (`KafkaCruiseControl.java:642`).
- `UserTaskManager.markTaskExecutionBegan` already moves a COMPLETED user task back to in-execution
  (`servlet/UserTaskManager.java:390-407`).

A partial answer already exists without code. If self-healing is on for `INTRA_BROKER_GOAL_VIOLATION` (#26), it fixes
disks after a rebalance, but only once they cross the violation thresholds, so it is not deterministic.

**Design**
- **Parameter.** `rebalance?queue_rebalance_disk=true`. It requires `dryrun=false` and is rejected together with
  `rebalance_disk=true`.
  - The disk phase runs exactly like a separate `rebalance_disk` request: the `intra.broker.goals` from config, because
    the request's `goals` are the inter-broker goals.
  - It inherits the request's parameters that apply to it: `destination_broker_ids` (#1 scope), `excluded_topics` /
    `included_topics`, `log_dir_throttle` (#26), `concurrent_intra_broker_partition_movements`,
    `rebalance_disk_broker_by_broker` (#1), the progress interval and the reason.
  - Version 1 supports `rebalance` only. `add_broker`, `remove_broker` and the other goal-based requests share the same
    runnable, so adding them later is easy.
- **Hand-off without a gap.** At the end of `ProposalExecutionRunnable.run`, the queued phase starts only if the execution
  completed: not stopped, no exception, no shutdown.
  - In that case the executor goes straight to `GENERATING_PROPOSALS_FOR_EXECUTION` for the **same uuid**, with reason
    "<reason> (queued disk rebalance)", instead of going to `NO_TASK_IN_PROGRESS`. No anomaly fix and no other request
    can slip in.
  - The disk phase (`RebalanceRunnable` in disk mode, user-triggered, same uuid) is submitted to a worker thread.
    `GoalBasedOperationRunnable` gets a path that accepts the existing reservation of its own uuid.
  - Keeping the uuid makes `user_tasks` show the original request in execution again during the disk phase: one task,
    two phases. An unknown uuid would also NPE in `markTaskExecutionBegan` (`:404`).
- **Fresh data.** During an execution, partition metrics go to a separate store (`ONGOING_EXECUTION` sampling,
  `Executor.java:3651-3666`), so the load model may be incomplete right after a long execution.
  - The queued phase therefore waits until the load monitor meets the request's completeness requirements, up to a new
    `queued.rebalance.disk.max.wait.ms`.
  - It forces a metadata refresh before the build (`METADATA_TTL` is 10 s), so the model does not use replica sets from
    before the moves.
  - Disk placement is re-read anyway. This matches your ask: the proposal is computed after the rebalance, from current
    data.
- **The queued phase is dropped** when the first execution is stopped (by the user, or by CC: the adjuster, a dead task),
  fails, or CC shuts down, and when the model is not ready in time.
  - A drop is reported in a notification, in `/state` and in the operation log.
  - An empty disk plan is reported as "nothing to balance".
  - `stop_proposal_execution` during the wait must cancel the queued phase. Today, a stop that arrives during GENERATING
    is lost, because `startExecution` resets the signal, so this needs its own flag.
- **`/state`.** Add a field to the JSON and the plaintext, and to `executorState.yaml` (ResponseTest compares them):
  ```
  queuedExecution: {type: REBALANCE_DISK, brokers: [...]}
  ```
  The plaintext line reads "A disk rebalance is queued after this execution." While waiting, the reason says "waiting for
  the load model".
- **Restart (#15).** The queued request is persisted in the execution state, and a resumed inter-broker execution queues
  it again. A restart during the short hand-off gap loses it; that is logged.
- **Bug 1.** The executor's offline-dir check also covers this phase: a broker with an offline dir drops the disk phase,
  with that message.
- **Trade-off against #20.** A new replica can land on a disk the plan does not want (Kafka picks the dir), and the disk
  phase then moves it again, so that data moves twice. #20 avoided that by placing replicas directly. Feature 4's
  destination pinning (emptiest dir under the limit) reduces how often it happens.

**Effort.** M: ~200-300 main lines and ~200 test lines. The main-code lines split as:
- parameter and validation: ~40
- hand-off and reservation: ~80
- waiting for the model: ~40
- state and yaml: ~40
- persistence (in the integration commit): ~30

Lab: a queued rebalance on the JBOD lab; a stop during the inter-broker phase; a stop during the wait; a restart with
resume on.

**Place.** A new phase G, after #15. The PR adapts to everything below it:
- `(Integration PR#new -> PR#1)`: scope and broker-by-broker
- `(Integration PR#new -> PR#26)`: log-dir throttle
- `(Integration PR#new -> PR#15)`: persist and queue again

**Kafka 2.7.2.** No new Kafka calls. It works wherever `rebalance_disk` works.

---

## Feature 3: MinTopicLeadersPerBrokerGoal

**Verified. A production config makes it bite:** `topics.with.min.leaders.per.broker=.*` and
`min.topic.leaders.per.broker=0`. With these, **every topic** is subject to this hard
goal, and its minimum is floor(leaders / eligible brokers). On N brokers, every topic with >= N partitions needs at
least one leader on every broker.

There are three ways this goal fails a request:

**(a) Excluded or included topics: the request fails right away.** `validateTopicsWithMinLeaderIsNotExcluded`
(`analyzer/goals/MinTopicLeadersPerBrokerGoal.java:198-214`) fails the whole optimization if any excluded topic matches
the pattern ("...cannot be excluded. This error implies a config error."). With `.*`, that means:
- every request with `excluded_topics` fails;
- every request with `included_topics` fails, because #6 turns all other topics into excluded ones
  (`servlet/handler/async/runnable/RunnableUtils.java:343-346`);
- every request fails once `topics.excluded.from.partition.movement` is set. It is commented out on the remote today.

**(b) Requests that may move only new replicas: they fail on an untouched topic.** `topic_configuration` (RF change)
optimizes with `onlyMoveImmigrantReplicas=true` (`UpdateTopicConfigurationRunnable.java:195-214`). The goal still walks
every must-have topic on every broker. For a topic Y that the request does not touch, it finds no replica it may move
(only immigrants can be selected) and throws "Cannot make broker N have at least M leaders from topic Y" (`:405`). So an
RF change of X fails because Y was already short on some broker. The message you saw was either (a), if the request
carried included or excluded topics, or (b).

**(c) BrokerSetAwareGoal: yes, it fails as you suspected.**
- The goal treats every alive broker that is not excluded as eligible (`:431-440`). It knows nothing about broker sets.
- A pinned topic whose minimum is >= 1 cannot get leaders outside its set, so the request hits a hard failure. If
  BrokerSetAwareGoal runs first, it vetoes this goal's moves and this goal throws. If this goal runs first,
  BrokerSetAwareGoal fails instead.
- The `0` split also divides by all brokers instead of the size of the set.

**Design.** The change stays inside the goal, with no new config.
1. **Topics the request cannot move are held.** These are topics excluded by the request, by `included_topics` or by the
   config, and, in an immigrant-only request, topics with no immigrant replica. For held topics:
   - the request does not fail early;
   - the goal does not enforce them at the end;
   - `actionAcceptance` still refuses any move that would push a broker below the minimum, so they cannot get worse.

   Topics the request can move keep the hard guarantee. A full rebalance with no exclusions behaves exactly as today.
2. **Eligible brokers are computed per topic.** They are the eligible brokers that are also in the topic's broker set,
   whenever BrokerSetAwareGoal was optimized before this goal. The goal receives it in `optimizedGoals`
   (`AbstractGoal.optimize:82`); keep a reference to it, because `initGoalState` does not receive it. BrokerSetAwareGoal
   exposes `allowedBrokers(topic)`, where null means unconstrained, as in #34. The per-topic set is used both for the `0`
   split and for enforcement. The docs say to put BrokerSetAwareGoal first; your UI item 2 already selects it first.

Workaround available today, without code: narrow the pattern (for example `^(?!pinned-topic$|__).*`, or list the topics
that really need it), and do not send included or excluded topics with an RF change. This does not help with (b).

**Effort.** M: ~100-150 main lines and ~200 test lines (MinTopicLeadersPerBrokerGoalTest cases: excluded topic, included
topic, immigrant-only run with a short Y, pinned topic, the `0` split over a set).

**Place.** Phase B, right after #34: `(PR#new) MinTopicLeadersPerBrokerGoal: do not fail on topics the request cannot
move`. Part 1 matches main, so it can go upstream. Then `(Integration PR#new -> PR#34) Honor broker sets`.

---

## Feature 4: at most one movement per disk

**Verified. The 2026-11-01 notes still hold on 8d4dc8e7.**
- A movement is gated only by per-broker slots (`executor/ExecutionTaskPlanner.java:664-672`: the leader and each
  destination), plus #9's budget and fix 3's hold-back.
- CC sends only broker ids, so Kafka picks the destination dir (the dir with the fewest partitions).

**Design.** This refines the notes.
- **Config.** `num.concurrent.partition.movements.per.logdir`. The default 0 means off: no extra RPC and no pinning, so
  behavior is identical to today. Set it to 1 for your ask.
- **Tracking how busy each disk is.** Keep a count of in-flight movements per (broker, log dir):
  - inter-broker: the source is the leader's replica dir (the read side); the destinations are the dirs where the new
    replicas are created;
  - intra-broker: the source dir and the target dir, both already in the plan.

  The count comes from one `describeLogDirs` per planning pass. The progress update already sends one per involved
  broker; extend it to candidate leaders and destinations. Because it is re-read on every pass, a leadership change is
  picked up.
- **Destination dir.** For each destination broker, CC picks an online dir that is under the limit and has room for the
  replica, preferring the emptiest. Room means `usableBytes` from `describeLogDirs` (KIP-827, Kafka 3.3+); on older
  brokers it falls back to the capacity config minus the replica size. CC pins the dir before it submits the
  reassignment, with PR #20's `setLogdirsOfReplicasToAdd` (`builds/cc-pr20-v2`, ExecutorAdminUtils:136). That helper
  already guards against an existing replica and was exercised on the 3.7.2 lab. If pinning fails, Kafka picks the dir,
  and the next pass reads where the replica really is and counts it there.
- **Planner.** A task starts only if its source dir and destination dirs are under the limit. This is one more filter
  next to per-broker slots, #9's budget and fix 3's hold-back. A task whose leader disk is busy waits; it does not block
  other tasks.
- **Restart (#15).** The counts are rebuilt from Kafka: the new replicas of adopted tasks already exist and show their
  dirs. Nothing new is persisted.
- **Limits (from the notes).** The throttle is per broker, not per disk, so one movement can still saturate an HDD. On
  a large production run the hot spot was the read side (one broker led 11 movements). The per-broker limit already counts
  that side, and the per-disk limit adds the disk under it. JBOD in Kafka 3.7 is early access: test pinning and stuck
  futures in the lab first.

**Effort.** M-L: ~250-350 main lines and ~250 test lines, plus a JBOD-lab run. This is above the 11-01 estimate of
150-250 lines because of the destination-dir picker (with its space check) and rebuilding the counts after a restart.

**Place.** Phase C, after #11. It belongs with the other execution concurrency constraints, which all sit in the same
planner loop (#9's budget, #11's steps, fix 3's hold-back). The commits:
- `(PR#new)`
- `(Integration PR#new -> PR#9)`: the filter inside the budgeted two-pass loop
- `(Integration PR#new -> PR#11)`: the steps
- later commits that adapt to it: `(Integration PR#15 -> PR#new)` (counts rebuilt for adopted tasks), and
  `(Integration PR#17 -> PR#new)` if the limit should be changeable at runtime

Putting it last instead would avoid replaying phases D-F over it, but it would break your order-by-meaning rule.

**Kafka 2.7.2.** Pinning works (preferred dir since 1.1). `describeLogDirs` has no total or usable bytes before 3.3, so
the capacity config is used instead.

---

## Proposed experiment-all order

```
A  #3 #8 #10 #7 #1 [B1] #16
B  #4 #6 #12 #34 [F3]
C  #25 #30 #5 #13 #9 #11 [F4]
D  #2 #26 #17 [F1]
E  #24 #29
F  #15 [B3]                        (B2 folded into (Int #15 -> #13) and (Int #15 -> #17))
G  [F2]
```
Suggested order of implementation, cheapest and most contained first: B2, B1, F3, B3, F2, F1, F4. F4 goes last because
of its lab risk (3.7 JBOD pinning).
