# PR #15 -- integration notes, open gaps and agreed design (for the wrap-up)

[imans777/cruise-control#15](https://github.com/imans777/cruise-control/pull/15) head `cbd09850` (base `b2bea48e`).
Written 2026-10-27/28 from the maintainer's questions 1-9. Sources and how much to trust each:

| marked | means |
|---|---|
| **lab** | measured on the JBOD lab -- `README.md` here (s1-s11) or `../pr15x30/README.md` (stack with #30) |
| **bench** | measured by `./bench.sh` (the checkpoint code of the PR build, synthetic plans) |
| **read** | from reading the code of the fork PR heads (`git fetch origin 'refs/pull/*/head:refs/remotes/pr/*'` in cruise-control-main). NOT run |

## Decisions so far (2026-10-28)

* No Kafka cluster-id check on the state file -- too much.
* YES: a maximum age for resuming; refuse to resume when tasks reconcile as DROPPED.
* YES to the other stale-file items (throttle ledger, bounded/visible cleanup, tombstone, fsync) -- section 3.
* **The recovery must never hang, and a resume must behave like a normal execution.** Checklist in section 3b.
* **If the cluster diverged from what CC left -- even a couple of replicas -- do not resume** (section 7).
* Integration with #11 is wanted *after* #11 is merged, with #15 rebased on it (section 2b).

---

## 1. Intra-broker moves and leader elections

Both use the same write-ahead -> reconcile -> adopt/resume/clean path as inter-broker moves.

* **Intra-broker -- works (lab s4):** `remove_disks` killed mid-copy; resume adopted the future replica and submitted only
  the pending move. Reconcile reads `describeReplicaLogDirs`: future on target = ADOPT, on target = COMPLETED; a replica on
  an offline disk answers all-null and becomes PENDING (no NPE at startup), and the planner then skips it.
  Gaps (read):
  * resume off: the cleanup waits only for inter-broker reassignments; in-flight log-dir copies run on unsupervised and the
    rest of the disk plan is dropped;
  * once ANY intra move is adopted, `sanityCheckOngoingMovement(.., true)` tolerates EVERY ongoing log-dir move -- no
    per-replica "foreign move" check as for inter-broker;
  * a parked future (Kafka 3.7.2 bug) is adopted and waited on forever -- no timeout on the intra wait path, and the
    cancel trick (alterReplicaLogDirs to the current dir) is not used at recovery;
  * `rebalance_disk` was not lab-tested on its own (same code path as `remove_disks`).
* **Leader elections -- work (lab s2, s3):** leader tasks are written IN_PROGRESS before `electLeaders`; reconcile:
  leader == planned -> COMPLETED, else PENDING (PLE is idempotent). A reorder (same set, other order) is PENDING, so the
  resumed plan redoes the reorder before the election. Gaps: resume off -> nothing finishes the elections except Kafka's
  `auto.leader.rebalance` (s3); resume off -> `recentlyDemotedBrokers`/`recentlyRemovedBrokers` are not restored, so the
  next rebalance/self-healing may put leaders/replicas back on a half-drained broker.

## 2. The other open fork PRs

Neither the PR body nor `README.md` covered any PR but #30 (`../pr15x30/`: 3 gaps, closed by local wiring `27ffe712` on
`lab/pr15x30-wired`, not pushed). All below is **read**.

| PR | with #15 | detail |
|---|---|---|
| **#11** one replica per partition | **breaks** | see 2b |
| **#13** throttle adjuster | **throttles dangle** (only when no throttle is configured anywhere) | see 2a |
| **#17** change throttles mid-run | **dangle / decision reversed** | throttle ADDED to an unthrottled run: #15 saved null -> cleanup skipped. Throttle REMOVED mid-run: resume re-applies the saved original |
| **#26** (+#17) log-dir throttle | **stays forever** | `replica.alter.log.dirs.io.max.bytes.per.second` + the value it replaced live only in memory (`LogDirThrottleHelper.AppliedThrottles`). After a crash, #26's own javadoc: a later execution reads the leftover as the operator's value and restores it. #15's resume has no `logDirThrottle` to pass |
| **#14** time window | **resume ignores the window** | `ExecutionTimeWindow` is an in-memory execute param; #15's resume calls the overload without it -> moves may start outside the window |
| **#1** broker by broker | **resume loses the mode** | `intraBrokerMovementsBrokerByBroker` not persisted -> a resumed disk rebalance runs on all brokers at once |
| **#20** brokers + disks in one plan | **fits** | the serde persists each replica's `logdir`, so the resumed plan keeps the disk half; `setLogdirsOfReplicasToAdd` runs in the normal submit path after #15's write-ahead; adopted moves were already pinned (pin precedes submit). Resume off: the disk half is dropped. Trivial adjacent-line merge |
| #2 intra rollback on stop | fits | a deploy now cancels in-flight log-dir copies -> restart sees PENDING and re-copies from zero instead of adopting |
| #5 RF decrease | fits, 1 note | #15's recovery calls `clearThrottlesForProposals` directly, bypassing #5's `hasDataMovement` filter in `clearThrottles` -> deletes rates on brokers #5 never throttled, unless the merge moves the filter down |
| #9 throttle-aware strategy | fits | rebuilt by name (must be in `replica.movement.strategies`); its budget counts adopted moves; inherits #13's gap |
| #19 reassign_partitions, #31 create_topic | fit | both go through `executeProposals` -> persisted/resumed like a rebalance |
| #24, #29 metrics | cosmetic | counters restart; an adopted task's start time = adoption time (persisted `startTimeMs` is not restored) |
| #25 | merge conflict only | `ReplicationThrottleHelper` |
| #32 | fits | |
| #3 #4 #6 #7 #8 #10 #12 #16 #18 #23 | none | planning / goals / docs only |

### 2a. #13 and `default.replication.throttle`

The idea: "if #15 saved `default.replication.throttle`, the cleanup would work". It already does: the default is
resolved BEFORE the executor (`ParameterUtils` line 433 for requests; Rebalance/AddBrokers/RemoveBrokers/Demote/
FixOfflineReplicas/UpdateTopicConfiguration/RemoveDisks runnables read it directly), so `executeProposals` receives it and
#15 persists it. And with a non-null throttle #13 does not take its headroom path at all
(`if (_replicationThrottle == null && _replicationThrottleAdjusterEnabled)`); it starts at that value and adjusts.

The gap is only: request without `replication_throttle` AND `default.replication.throttle` unset (upstream default:
null) AND `concurrency.adjuster.replication.throttle.enabled=true` (default false). Then #13 throttles via
`throttleHelperStartingAtHeadroom` (base rate `concurrency.adjuster.max.replication.throttle`), while #15 persisted null
and its cleanup (`if (_replicationThrottle != null ...)`, unchanged in the #30 wiring) skips everything.

* Operator workaround today: set `default.replication.throttle` (then #13 starts there instead of at headroom).
* Fix when stacking: persist what the execution APPLIED, not what was requested -- #13's headroom branch must update the
  persisted state (its base rate, or a `throttled=true` flag), and #17's runtime changes must too. The throttle ledger
  (3, item 1) makes the gate unnecessary.

### 2b. #11 on top: yes, #15 can persist the split moves -- and must

Why it breaks today: `checkpointExecutionState` keeps ONE proposal per partition
(`proposals.putIfAbsent(task.proposal().topicPartition(), ..)`, iterated from HashSets -> an arbitrary step), and
`PersistedTask` carries no proposal of its own. #11 makes several tasks per partition, each with its own step proposal.
Example `[0,1,2] -> [3,4,5]` = steps `[0,1,2]->[0,1,3]`, `[0,1,3]->[0,3,4]`, `[0,3,4]->[3,4,5]`:

* crash between step 1 and 2, saved proposal = step 1: every step reconciles against step 1 -> all COMPLETED -> the
  partition stays on `[0,1,3]` forever, reported done;
* crash during step 2: no task matches the ongoing target -> all DROPPED + "unexpected reassignment" -> no resume; cleanup
  clears only step 1's brokers -> broker 4's rate and `p:4` entries dangle;
* RF-changing moves leave an intermediate RF (`[0,1]->[2,3,4,5]` stuck at `[0,2,3]`).

What #15 needs after #11 is merged:
1. Persist the ORIGINAL (final-target) proposal per partition, plus each task's own step `old -> new` and order.
   The original covers the throttle cleanup by itself: every step uses only brokers of `old U new`.
2. Reconcile per partition along the chain: current == final -> all COMPLETED; a reassignment towards step k's target ->
   steps < k COMPLETED, k ADOPT, > k PENDING; current == step k's start -> < k COMPLETED, >= k PENDING; anything else ->
   diverged (no resume, section 7).
3. On resume, hand #11 a REBASED proposal: old = the current replica list (or the adopted step's target), new = final.
   **Passing the original proposal would make #11 re-split from the original old replicas, and its "step 1" would move a
   replica BACK** (e.g. `[0,3,4]` -> `[0,1,3]`). Today's declarative-reassignment safety does not hold for #11's steps.
   The adopted step keeps the partition in `inProgressPartitions`, so the remaining steps wait for it naturally.

## 3. Making a stale state file harmless

Hazards today: deletes broker rates an operator set later (s8); deletes a foreign move's 0-rate freeze (s8c); wedges the
executor (s9, fixed by #30); false "interrupted" alarm (s5); with resume=true, runs an OLD plan on every partition that
did not change.

Agreed fixes:
1. **Throttle ledger, write-ahead, persisted.** Before every throttle write, record entity, key, the value CC writes and
   the value it replaced; remove the entry after the read-back confirms removal. Cleanup deletes a key only if it still
   holds CC's value ("changed since" -> leave it, log). Fixes s8, s8c, the #13/#17 null gate, #26's log-dir throttle and
   #11's later steps, because it records actual config writes instead of deriving them from proposals. Generalises the
   #30 wiring `27ffe712`, which persists only at sweeps.
2. **Resume guards:** max age (e.g. 1 h; older -> clean up, never resume) and the divergence rule of section 7
   (supersedes "refuse on DROPPED").
3. **Bounded, cancellable, visible startup cleanup** -- 3b and section 8.
4. **Tombstone + fsync:** a failed final delete must alert (today WARN) and the next start must treat an all-done file as
   finished (delete, touch nothing); fsync the temp file and the directory -- without it a power loss can leave an empty
   file -> `.corrupt` -> recovery silently lost.

Workaround today: delete `fileStore/executionState.json` before starting CC after a long outage. The Noop store does not
help -- it leaves the file for the next normal start (s5).

### 3b. Never hang -- every place the recovery can stall today

| where | today | fix |
|---|---|---|
| cleanup waits for an in-flight move (frozen / very slow) | forever, on the executor thread, invisible (s10) | bounded wait; then hand the move's throttles to the ledger sweeper and finish; with resume on, adopt it instead of waiting |
| cluster-wide default rate at recovery | wedged forever (s9) | #30's lower-precedence rule (pr15x30 s8) |
| a writer fights a rate | executor held 878 s, retried only by a restart (pr15x30 s12) | #30's attempt budget + ledger retries every interval (wiring) |
| adopted parked log-dir future (3.7.2) | waited on forever | no-progress timeout for adopted intra moves, then the cancel trick + resubmit or DEAD |
| Kafka unreachable at startup | reconcile fails -> cleanup fails -> ALERT; retried only at the next restart | background retry with backoff, not on the executor thread |
| graceful shutdown mid-move | pre-existing monitor deadlock, cut at 30 s (pr15x30 s4/s5) | upstream issue; #15 already survives it (keeps the file) |

"Resume normally": the resumed run IS an ordinary `ProposalExecutionRunnable` (visible in `/state`, refuses new
executions, sends notifications). Not lab-tested yet: `stop_proposal_execution` against a resumed run.

## 4. Throttles -- can any dangle? (assuming #30 + wiring)

| throttle | status |
|---|---|
| execution's broker rates + topic entries, crash mid-run | OK (lab s7, pr15x30 s2-7) |
| #30-retained rates, then restart / dead broker at restart | OK only with the wiring (pr15x30 s9-11) |
| cluster-wide default rate at recovery | OK with #30 (pr15x30 s8) |
| SIGTERM cut at 30 s leaves topic entries | OK at the next start with the same file |
| #13 headroom on an unthrottled request; #17 added mid-run | **DANGLES** (wiring keeps the null gate) |
| #26/#17 log-dir throttle | **DANGLES permanently** |
| #11 later-step brokers / entries | **DANGLE** |
| Kafka unreachable at startup | ALERT, retried only at the next restart |
| operator rate set after the crash / foreign freeze | the opposite: DELETED (s8) |
| Noop store / file on ephemeral storage (k8s) | as base -- recommend an absolute path on a persistent volume |

The ledger (3, item 1) closes every DANGLES row.

## 5. Side effects

* **Same move twice -- no.** Write-ahead (IN_PROGRESS before submit); reconcile vs Kafka; the resumed plan is re-derived
  from the live cluster (planner: inter task only if `!isInterBrokerMovementCompleted`, intra only if current dir !=
  target, leader only if leader != planned); Kafka's APIs are declarative -- resubmitting a finished reassignment moves
  0 bytes, PLE on the preferred leader is a no-op. Exception: #11 (2b).
* **Finished, then crash before the file was updated:** IN_PROGRESS + Kafka on new replicas + nothing in flight ->
  COMPLETED (lab s7, unit test). Written but never sent -> PENDING -> sent once.
* **RF change -- not on #15 alone:** reconcile compares replica SETS with old and new; any third set -> DROPPED, never
  reverted; a cancelled reassignment restores the original set. With #11: yes (2b).
* **Mis-moves:** stale file + resume runs an old plan (3); a COMPLETED partition someone moved back -> PENDING -> moved
  again; a PENDING election whose reorder was DROPPED elects the current preferred replica (benign); a PENDING log-dir
  move cancels a foreign future on another dir.
* **Wasted copying:** a graceful shutdown rolls in-flight moves back -> restart re-copies from zero (pr15x30 s5) --
  with resume on, shutdown should leave them running for adoption; a new request during the cleanup's wait cancels CC's
  own interrupted move via `auto.stop.external.agent` (s11).
* **Bookkeeping:** one state slot -- a new execution overwrites a record whose cleanup has not finished (s9); no max
  resume count; the resumed run is not in `/user_tasks`; the file says `triggeredByUserRequest true` while `/state`
  shows the uuid as a self-healing id.

## 6. Overhead (bench + read)

When it writes (read): once at start (in the request's thread), a write-ahead before every submitted batch, at the end of
every progress tick in which a task changed (`execution.progress.check.interval.ms`, default 10 s), on phase changes and
on stop. An unchanged tick costs one counter compare. Each write rebuilds and rewrites the WHOLE file -- all proposals
and all tasks -- synchronously on the executor thread (no fsync). REST is blocked only while the task list is copied.

`./bench.sh` (a laptop SSD; plan: RF 3, one replica moved, JBOD logdirs, half with a leader move; medians):

| partitions (tasks) | file | build | save (JSON+write+rename) | load at startup | garbage per write | + fsync |
|---|---|---|---|---|---|---|
| 1,000 (1,500) | 0.6 MB | 0.6 ms | 4-6 ms | 4-10 ms | 7-8 MB | 3 ms |
| 10,000 (15,000) | 6.1 MB | 3 ms | 25-35 ms | 35-50 ms | ~70 MB | 4-12 ms |
| 50,000 (75,000) | 31 MB | 40-60 ms | 160-310 ms | 0.26-0.41 s | ~330 MB | 16-33 ms |
| 100,000 (150,000) | 62 MB | 0.1-0.14 s | 0.56-0.63 s | 0.73-0.86 s | ~670 MB | 13-32 ms |

* Up to ~10k partitions: <1% of a 10 s tick (<= 2 writes per tick), +~30 ms before each batch is submitted -- not
  measurable; the lab's small plans showed no difference (s6 control identical on base and PR).
* 50k-100k partitions in ONE execution: up to ~1.5 s of every 10 s tick (~15% slower loop cadence, i.e. later detection
  of finished moves and later submission of the next) and 0.3-0.7 GB of garbage per write -- a GC concern.
* Execution speed is otherwise bound by the moves themselves (MB/s, concurrency), not by the loop.
* Cheap fixes, if large plans matter: proposals never change after the start -- write the plan ONCE and checkpoint only
  task states (or an append-only journal of state changes, compacted at the end); stream the JSON instead of building a
  Gson tree.

## 7. Divergence: does it notice that the cluster changed while CC was down? (read)

**Only partly, and it resumes anyway.** Today:
* plan partitions whose replica set is neither old nor new -> DROPPED -- but DROPPED does NOT block the resume;
* a COMPLETED partition moved back to its old set -> PENDING -> silently moved again;
* partitions OUTSIDE the plan are never looked at; no capacity / free-space re-check;
* unrelated ongoing reassignments block the resume; unrelated log-dir moves do not, once any intra move is adopted.

The scenario (P planned `{2,3,4}->{1,3,4}`, operator fills broker 1 with other replicas while CC is down): P is still
on its old set -> PENDING -> **resumed onto the full broker.** (The same can happen to a normal run if an operator moves
replicas mid-execution -- the executor never re-checks capacity -- but a restart is the natural point to check.)

Agreed rule: **any divergence -> no resume** (cleanup only; alert and `/state` list what diverged; re-plan with a fresh
rebalance). Divergence =
1. any plan task whose saved state does not match Kafka in a way the execution itself explains: PENDING must still be on
   its old replicas; COMPLETED on its new; IN_PROGRESS on old / new / an ongoing reassignment towards new; any DROPPED;
2. any change to the replica sets of partitions OUTSIDE the plan since the last checkpoint: persist a fingerprint (hash of
   `tp -> replicas` for every non-plan partition) plus per-broker replica counts (so the alert can say "broker 1: 812 ->
   905 replicas"); recompute at startup. Cost: one pass over the metadata cache per checkpoint (cheap next to the JSON).
   Strict version counts new topics too -- in clusters that auto-create topics, that makes resumes after long outages
   rare, which the max age does anyway;
3. any unrelated ongoing reassignment or log-dir move; any plan broker missing or dead; file older than the max age;
4. for log-dir plans: the other replicas' dirs on the plan's brokers (one `describeLogDirs` at execution start and at
   recovery, hashed) -- disk-level moves are invisible in metadata.

Safety net independent of detection (also covers producers filling disks during a long outage): before resuming, sum
the remaining moves' sizes per destination broker/logdir and compare with `LogDirDescription.usableBytes()`; refuse if it
does not fit with a margin.

## 8. Is a resume visible in `/state`? (lab s2, s10)

* **Resume: yes, but disguised.** REST starts only after `startUp()`, which has already launched the resumed run, so the
  first `/state` shows it as an ongoing execution: `state: LEADER_MOVEMENT_TASK_IN_PROGRESS`,
  `triggeredTaskReason: "Resumed after Cruise Control restart: <original reason>"`, `triggeredSelfHealingTaskId: <uuid>`,
  `triggeredUserTaskId: ""`. A new POST is refused (500 "Cannot start a new execution while there is an ongoing
  execution") -- unless it carries `stop_ongoing_execution=true`, which stops the resumed run.
* **Cleanup (resume off or refused): invisible.** `/state` says `NO_TASK_IN_PROGRESS` while it waits (possibly long); a
  new POST is accepted and queued behind it (s9: INITIALIZING for 5+ min) or cancels the interrupted move (s11). Why
  resume was refused is only in the log / alert.
* Proposed: an explicit `recovery` block in the executor substate -- `{uuid, originalReason, interruptedAtMs,
  resumeCount, action: RESUMING | CLEANING_UP | WAITING_FOR_IN_FLIGHT | NOT_RESUMED, reason, divergence[], tasksByAction}`
  -- kept until the next execution starts; a distinct executor state while the cleanup runs, refusing new executions with
  a message that names it (bounded, so it never hangs); and the 500 message for a resumed run should say "resumed".

---

## Wrap-up checklist

Status 2026-10-28: the "changes to #15 itself" were implemented on `builds/cc-pr15-v2` (branch `pr15-fixes` = 5 rebased
commits + `c5ad7193`, on main `09c8f928`); lab-proven in `../pr15v2/` (README: 12 scenarios + pr15 #2/#4 reruns, all
clean except the known broker-down limit). Pushed:
- fork: `claude/clever-keller-4u8vtv-rebased` (the force-push onto the PR branch `claude/clever-keller-4u8vtv` was
  refused by the agent's permission guard -- left for the maintainer to run). Fork PR #15's body is
  drafted in `../pr15v2/fork-pr15-body.md`, not yet applied.
- upstream: https://github.com/cruise-control-for-kafka/cruise-control/pull/2464 -- one signed-off squash `b01a2e44` on
  branch `upstream-pr15-execution-recovery`, tree identical to `pr15-fixes` (`f4337dcd`).

What was done, and how it differs from the plan above:

Changes to #15 itself:
- [x] value-matched removal on the recovery path (`ReplicationThrottleHelper.forInterruptedExecution`): a broker rate is
      deleted only if it is still set on the broker to the interrupted execution's throttle; anything else is kept and
      reported (`keptThrottles` in `/state`). The full throttle LEDGER is NOT in #15: on #15 alone the persisted throttle is
      the only value it ever writes; the ledger is needed only with #13/#17/#26/#11 -- see below.
- [x] a deleted per-broker/per-topic key that reads back as inherited (cluster default, stale DEFAULT_CONFIG) counts as
      removed (`configsEqual`) -- the s9 wedge, for every execution. #30 has the same rule; expect a trivial conflict.
- [x] resume guards: `resume.interrupted.execution.max.age.ms` (1 h), `resume.interrupted.execution.max.count` (3), and
      the divergence rule of section 7 -- strict per-task check, outside-plan fingerprint (`ReplicaPlacementFingerprint`,
      persisted at every checkpoint), dead destination brokers, foreign log-dir moves, a logdir fingerprint of the
      plan's brokers for intra-broker plans, throttled rates changed on the plan's brokers, free space (x1.1 margin).
      Cluster id: dropped.
- [x] once a start decides not to resume, the file is marked `cleanupOnly` -- later starts never resume it.
- [x] the cleanup is an ongoing execution in the new `RECOVERING_INTERRUPTED_EXECUTION` state: new executions and
      self-healing wait for it (500 names it), `stop_proposal_execution` / `stop_ongoing_execution=true` cancel its
      in-flight reassignments at once, `interrupted.execution.cleanup.timeout.ms` (1 h) bounds it, Kafka unreachable ->
      retries with backoff until the timeout; config read-backs use 5 attempts, not 30. A shutdown exits it at once and
      keeps the file. It is NOT moved off the executor thread: a new execution must not set throttles the cleanup is
      about to remove, so it holds the executor like an execution and is made stoppable instead.
- [x] `/state` `recovery` block (status, reasonNotResumed, divergences, tasksByRecoveryAction, inFlightPartitionMovements,
      cleanupDeadline, keptThrottles, error) until the next execution starts; the 500 for a new execution says
      "cleaning up the execution X interrupted by a restart" / "resumed after a restart".
- [x] ALERT on a failed final delete; an all-done file is reported as a notification, not an alert; fsync of the temp
      file and the directory (save + delete); JSON streamed instead of built as a tree.
- [x] demotion/removal history restored when not resuming (time-based, not permanent).
- [x] throttles of brokers that are DOWN at cleanup are reported (ALERT + `keptThrottles`), no longer dropped silently --
      but still not removed later: that needs a persisted record (the #30 wiring / the ledger).
- [ ] NOT done, needs #2: a no-progress timeout + the cancel trick for adopted parked log-dir futures (a resumed run is
      stoppable, but an intra-broker stop without #2 waits on a parked future forever).
- [ ] NOT done, needs #30: shutdown leaving in-flight moves running for adoption when resume is on (it touches the
      shutdown deadlock #30 fixes).
- [ ] NOT done: write the plan once / journal (only for 50k+ partition plans).

When stacking / merging (whichever lands second carries it) -- also in the fork PR body's "Integration notes":
- [ ] #30: one cleanup mechanism -- the interrupted execution's throttles go into `AppliedThrottles`, persisted
      (wiring `27ffe712`, and the design in the PR #15 comment of the #30 review); merge `configsEqual` (same rule twice)
- [ ] #13 / #17: persist the throttle actually applied and every runtime change (the `!= null` gate)
- [ ] #26 / #17: persist the log-dir throttle and its original value
- [ ] #14: persist the time window; #1: persist the broker-by-broker flag
- [ ] #11: per-step persistence + chain reconcile + rebased proposal on resume (2b); the outside fingerprint already
      excludes all of a split partition, but the divergence check would flag an intermediate step -> no resume
- [ ] #5: keep the `hasDataMovement` filter on #15's recovery path
- [ ] #2: adopted parked futures (above)
