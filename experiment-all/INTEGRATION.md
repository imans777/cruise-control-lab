# experiment-all — PR order and integration catalog

Written 2026-10-29 for the implementation session, revised 2026-10-30 and 2026-11-03. It started as the plan
(nothing built yet). Since 2026-11-03 it describes the branch as built (see that revision below). `PLAN.md`
(same folder) is the procedure; this file is the input it needs: the order, the commits between PRs, what is
deliberately deferred, and the decisions taken.

**Revision 2026-10-30 (the maintainer's answers):** #20 is dropped (behaviour not trusted yet, tricky). #34 is in (its CI
passed). #35 is added (step 20, where #20 was). D2 and D6 are decided the maintainer's way, D12 is settled, D4 is gone
with #20. The heads are refreshed after the 2026-10-30 rebase sweep: every PR except #25 now sits on main
`f63d19c3`.

**Revision 2026-10-30 afternoon (maintainer):** #35 is taken out of the branch for now ("it has some bugs that I need to
fix first"): its step 20 and (Integration PR#35 -> PR#1) were dropped from experiment-all, and (Integration PR#15 ->
PR#35) waits for it too. **The maintainer then removed #35 from the plan** (same afternoon): its step, notes, deferred rows
and scenarios are moved, unchanged, into the appendix at the end, for when it comes back after #17.

**Revision 2026-11-03: the file now describes the branch as built, at `df2570c3`.** The plan above was carried
out on 2026-10-30. `PROGRESS.md` is the log of how, and has the tests and lab runs. Since then, the branch was
rewritten ten times (force-with-lease, each old tip kept as a local backup branch). Each change went into the
commit of the PR it belongs to:

| date | tip | what changed | where in this file |
|---|---|---|---|
| 10-31 | 218dc09f -> f5fcf889 | #13: per-broker throttles in `/state` (`ongoingReplicationThrottleByBroker`) | step 14 |
| 11-01 | -> c699a94f | #13 + #9 wiring: adjuster v3 | steps 14, 15 |
| 11-03 | -> b2db4814 | #30: fix 1 + bug 3; #13: fix 2; (Int 13->30) renamed | steps 12, 14 |
| 11-03 | -> 8d4dc8e7 | #13: fix 3 (hold back the brokers that are behind) | step 14 |
| 11-03 | -> df2570c3 | BUGS-TO-FIX: bug 1 folded into (PR#1); new PRs #37, #38, #39 | steps 5, 10a, 16a, phase G |
| 11-04 | -> 0f3cd2de | #37 (fork c5c3bc90): brokers outside `destination_broker_ids` held too; nothing held makes the goal VIOLATED; (Int 37->34) re-resolved | step 10a |
| 11-04 | -> 0f8bfdd8 | new PR #40 (remove_disks placed by the intra-broker goals) right after (Int 26->16), + (Int 40->16); 20 later commits replayed unchanged | phase D |
| 11-04 | -> 9aa7e46d | new PR #18 (demote_broker: excluded_topics, leadership only to in-sync replicas) right after (PR#6), + (Int 18->6); 45 later commits replayed unchanged (range-diff all `=`) | step 8a |
| 11-06 | -> 9c54f088 | new PR #41 (topic_configuration reports the load before the RF change) right after (PR#5); 36 later commits replayed unchanged (see PROGRESS.md) | phase C |
| 11-07 | -> 0b0b6b84 | #15 gaps 1, 2, 3, 4, 5, 6, 7, 9, 12 (maintainer, 2026-11-04; fork #15 9797f696, #2464 re-squashed as 83969888): (PR#15) + 5 integration commits grown, 4 replayed unchanged | step 23, phase G |

The maintainer's decisions of 2026-11-03 are D13-D16 in section 6. The branch is now 28 PR commits plus 33 integration
commits (at 0b0b6b84). Fork CI is green on df2570c3: unit tests and the integration-test job. On 0f3cd2de (2026-11-04) it was started at push time; see PROGRESS.md.

Sources reused, not recomputed: the "Integration notes" sections of fork PR bodies #1 #3 #7 #8 #15 #16 #17 #25 #26 #35; PR comments (#1 issuecomment-6137245138, #8 -6158277260, #9 -6387578707 / -6399462813, #15
-6349475566, #26 -6350561283, #30 -6347625758); `../pr15/INTEGRATION.md`; `../pr17/integration-notes.md`;
`../pr26/README.md` Q3-Q6; `../pr13x9/README.md`; `../pr15x30/README.md`; the PR #20 Q&A session of
2026-10-29 (only its notes about the other PRs still matter). New: a shallow pass over the pairs no note covered
(section 5), #35 against the whole set (2026-10-30), and a textual merge simulation of the whole chain
(`git merge-tree`, no worktree), rerun on the post-sweep heads.

---

## 0. The PR set and its state (checked 2026-10-30, after the rebase sweep; heads refreshed 2026-11-03)

**2026-11-03:** the table now shows the current fork heads. The heads that moved since 2026-10-30 are in
**bold**, and #37, #38 and #39 are new. The branch is the fork PR **#36** (`experiment-all -> main`).

The 21 fork PRs labelled SUBMITTED, plus #34 (22 PRs), plus #37, #38 and #39 since 2026-11-03 (25 PRs). #20 is out; #35 was added and then removed again (2026-10-30, see the appendix). Every fork head is the latest
version: each one has the SAME TREE as its upstream PR, except #9, which differs from upstream #2460 by
exactly #13 plus the wiring (by design; rechecked on the new heads: 6 files +91 -10). #25, #34 and #35 are
fork-only. #25 is fork-only on purpose, because it merges upstream #2367 + #2385. #35 resolves upstream
issue #2475 but has no upstream PR. (Later: #34 went upstream as #2477, issue #2476. #37, #38 and #39 went
upstream on the day they were opened. Each has the same head commit on both sides, and #1 is the same.)

| fork | upstream | head | own diff base | commits | own diff | lab dir |
|---|---|---|---|---|---|---|
| #1 | 2440 | **3fa43697** (+ bug 1, 2026-11-03) | f63d19c3 | 6 | 25 files +691 -27 | pr1 |
| #2 | 2453 | bb47dc91 | f63d19c3 | 3 | 4 files +285 -15 | pr2 |
| #3 | 2439 | 8ac3a7d6 | f63d19c3 | 18 | 55 files +3161 -177 | pr3 |
| #4 | 2467 | f19262b3 | f63d19c3 | 2 | 5 files +133 -13 | pr4 |
| #5 | 2471 | 2dc9d31b | f63d19c3 | 1 | 9 files +341 -19 | pr5 |
| #6 | 2468 | 427f8168 | f63d19c3 | 1 | 30 files +248 -22 | pr6 |
| #7 | 2456 | 1bb154a9 | f63d19c3 | 2 | 8 files +169 -18 | pr7 |
| #8 | 2455 | 4ba28247 | f63d19c3 | 4 | 12 files +498 -24 | pr8 |
| #9 | 2460 | **025b609c** | #13 head **4214a6b2** (stacked) | 10 | 15 files +1250 -7 | pr13x9, pr9 |
| #10 | 2438 | 18ad0bc1 | f63d19c3 | 3 | 4 files +263 -28 | pr10 |
| #11 | 2469 | 881ff2ec | f63d19c3 | 2 | 9 files +336 -21 | pr11 |
| #12 | 2445 | babe44dd | f63d19c3 | 4 | 5 files +329 -29 | — (docs + one test) |
| #13 | 2459 | **4214a6b2** (adjuster v3, fixes 2 and 3) | f63d19c3 | 19 | 25 files +3233 -30 | pr13, pr13x9 |
| #15 | 2464 | **9797f696** | f63d19c3 | 8 | 39 files +6448 -84 | pr15, pr15v2, pr15x30, pr15gaps |
| #16 | 2441 | 69dd15a5 | #10 head 18ad0bc1 (stacked) | 4 | 19 files +1384 -33 | pr16 |
| #17 | 2458 | **fb0cffa3** | #26 head 4f924120 (stacked) | 5 | 18 files +1233 -112 | pr17 |
| #24 | 2470 | d5d41092 | f63d19c3 | 4 | 8 files +593 -71 | pr24 |
| #25 | — | **f82550c7** (rebased in the sweep after all) | f63d19c3 | 8 | 2 files +736 -232 | pr25 |
| #26 | 2457 | 4f924120 | f63d19c3 | 3 | 45 files +2347 -173 | pr26 |
| #29 | 2444 | 27d7f861 | f63d19c3 | 5 | 16 files +1273 -24 | pr29 |
| #30 | 2465 | **061fdbc2** (fix 1 + bug 3) | f63d19c3 | 6 | 6 files +1043 -41 | pr30, fix1 |
| #34 | 2477 | 59b970b6 | f63d19c3 | 1 | 13 files +1004 -20 | **none** (reuse `../pr4` tiers 11-16) |
| **#37** | 2480 (issue 2479) | c5c3bc90 (11-04; was d3ff99fc) | f63d19c3 | 1 | 6 files +279 -30 | pr37 |
| **#38** | 2481 (relates 2382, as #9) | db4c8412 | f63d19c3 | 1 | 9 files +795 -6 | pr38 |
| **#39** | 2483 (issue 2482) | e753e553 | f63d19c3 | 1 | 11 files +640 -7 | pr39 |
| **#40** | 2486 (issue 2485) | f10a1f2d | **#3** 8ac3a7d6 | 1 | 8 files +259 -22 | pr40 |
| **#18** | 2489 (issue 2424) | d224ce5f | f63d19c3 | 2 | 8 files +564 -21 | pr18, prdemote |

Caveats:

- **CI of the post-sweep heads.** The sweep force-pushed every head except #25 at about 00:08Z on 2026-10-30,
  and its hand ports were never compiled locally. When this was checked, the fork CI for those heads was still
  queued or running. The pre-sweep heads were green, including #34 `4ac11812` (run 2026-10-29) and #35
  `7c53c547`. Before applying a PR, confirm that its current head is green:
  `gh pr view N --json headRefOid,statusCheckRollup`.
- ~~**#25 is the only PR not rebased.**~~ Resolved before step 11: #25 was rebased onto f63d19c3 after all
  (`f82550c7`, the `Admin` rename already done), and the branch applied that head (`PROGRESS.md`, heads table).
- **`AdminClient` -> `Admin` (upstream #2446) now matters only for #25** (15 mentions in its added lines). The
  `AdminClient` mentions left in #3, #8 and #26 are EasyMock mocks of `AdminClient`, which is a subtype of
  `Admin`, so they compile.
- **#34 has no lab directory.** `../pr4/run.sh 11..16` (the tiered 1G/10G scenario, `pr4/tiers.py`)
  is exactly #34's use case.
- Re-check the heads with `gh pr view N --json headRefOid` before applying each PR. Any later push makes the
  SHAs above stale.

---

## 1. Conventions for the branch

- Base: upstream `main` f63d19c3 (= fork `main`). Branch `experiment-all`, pushed to the fork after each step.
- **One squash commit per PR**, `(PR#N) <PR title>`, content = `git diff <own diff base> <head>` from the table
  above (for stacked PRs only the PR's own commits). **Textual conflicts are resolved inside that commit**,
  with the smallest "keep both sides" resolution that compiles and keeps the PR's tests green. Each commit must
  build, or the "tests pass after every PR" rule cannot hold.
- **Semantic notes become `(Integration PR#A -> PR#B) ...` commits right after PR#A**, where A is the PR just
  added and B an earlier one. One commit per (A, B) pair, MUST/SHOULD items only. Where a note *is* the
  conflict resolution (for example #17 on #25's rewritten helper), it lives in the PR commit and the commit
  message body says so.
- `AbstractKafkaSampleStoreTest` (the PowerMock removal) is in 15 of the 23 PRs, in 7 different blobs. Keep
  whichever version is already on the branch, and resolve every later conflict there to "ours".
- Never stage `gradle/wrapper/gradle-wrapper.properties` or `.gitignore`; stage explicit paths only.
- Author and commit messages: no DCO needed (fork-only branch). End messages with the Co-Authored-By trailer.

---

## 2. The order

Textual conflict volume barely depends on the order. Eight variants were simulated with `git merge-tree` over
the whole chain, and each one gave **76-79 conflicting files** (not counting `AbstractKafkaSampleStoreTest`). So
the order is chosen on semantics: where the notes point, stacks, rewrites, and conceptual groups. Rerun on
2026-10-30 with the post-sweep heads, without #20 and with #35, the order below gives **65 conflicting files**.
The per-step conflict lists in section 3 come from that run.

| # | PR | group | why here |
|---|---|---|---|
| 1 | #3 disk-level details (rebalance_disk / remove_disks stats) | A disk planning | the notes of #1, #7, #8 and #16 were all written assuming #3 is already in |
| 2 | #8 capacity-config disks not in Kafka logdirs | A | its #3 note is written as "#8 on top of #3" |
| 3 | #10 intra usage goal busy loop + two-way swaps | A | small bug fix, parent of #16 |
| 4 | #7 intra.broker.disk.balance.threshold | A | #16's threshold falls back to it |
| 5 | #1 disk rebalance broker by broker | A | #16 must honor its broker scope |
| 6 | #16 intra disk I/O goal (stacked on #10) | A | needs #7, #1 and #3 to discharge its notes in one go |
| 7 | #4 destination_broker_ids in swaps | B request scoping / placement | small, independent |
| 8 | #6 included_topics | B | param threaded through many runnables; later PRs (#26) adapt to it |
| 8a | #18 demote_broker: excluded_topics, and leadership only to in-sync replicas (2026-11-04) | B | request scoping like #6, whose included_topics demote_broker must then accept too: (Integration PR#18 -> PR#6) |
| 9 | #12 docs: capacity-proportional goals for heterogeneous clusters | B | docs; sits next to #34 (same heterogeneous-cluster story) |
| 10 | #34 topic pinning (BrokerSetAwareGoal) | B | newest of its group, so last, which also makes it the easiest to drop |
| 10a | #37 MinTopicLeadersPerBrokerGoal holds the topics a request cannot move (2026-11-03) | B | a placement constraint like #34, whose pins it must respect: (Integration PR#37 -> PR#34) |
| 11 | #25 batched config RPCs in ReplicationThrottleHelper | C inter-broker throttle | rewrite of the class: the smaller diffs of #30/#5/#13/#17/#15 are adapted onto it, and #17's note assumes "#25 underneath" |
| 12 | #30 throttles hanging / left behind | C | overlaps #25 (see 5.A), base for #15's cleanup |
| 13 | #5 RF decrease with offline / lagging replicas | C | its `hasDataMovement` filter sits in `clearThrottles` |
| 14 | #13 throttle adjuster | C | |
| 15 | #9 throttle-aware strategy (stacked on #13) | C | right after its parent |
| 16 | #11 one replica per partition | C | composes with #9 (same planner loop) |
| 16a | #38 one movement per logdir (2026-11-03) | C | maintainer: after #11, same upstream issue as #9 (#2382). Its start check goes into the same planner loop as #9's budget, #11's steps and #13's held-back brokers |
| 17 | #2 intra-broker rollback on stop | D execution: intra-broker and disk safety | |
| 18 | #26 intra-broker anomaly + log-dir throttle | D | needs #1/#7/#16 for its notes |
| 19 | #17 dynamic throttles (stacked on #26) | D | after #25/#30/#13/#9, so all of its notes are discharged right here |
| 20 | ~~#35~~ | D | **removed 2026-10-30** (maintainer: bugs to fix first); its analysis is in the appendix. The numbering of steps 21-23 is kept |
| 21 | #24 execution progress + per-anomaly self-healing metrics | E observability | applies cleanly on main; observes the executor, so after everything that changes it |
| 22 | #29 in-flight progress / stuck alerts | E | its squash takes all the #24 x #29 work |
| 23 | #15 persist + recover executions | F recovery | its notes are "persist X of PR Y" for #1/#5/#11/#13/#17/#26/#30, so it goes last and integrates once, with the complete picture |
| 24 | #39 queue a disk rebalance after a rebalance (2026-11-03) | G queued disk rebalance | it passes on parameters of #1, #6 and #26 to the disk phase, and adds to the executor state of #13/#15/#17 and to #15's recovery, so it goes after all of them |

After the shallow pass, the only change to the first draft is swapping #24 before #29. The steps added on
2026-11-03 are numbered 10a, 16a and 24, so the existing numbers stay valid. All three agents
confirmed the rest: #25 -> #30 -> #5 -> #13 -> #9, #4/#6/#34 after the disk group with #34 last of them, and #24/#29 after #2/#26/#17.

### The branch at a glance (oldest first, as on the fork at df2570c3: 25 PR commits + 31 integration commits; (Integration PR#17 -> PR#30) folded into (PR#17))

`[...]` = a port or conflict resolution done inside the PR commit itself (its message body says what). `[11-03]` etc. =
changed or added after the 2026-10-30 build (see the revision table at the top).

```text
main f63d19c3
A (PR#3)  Show disk-level details in rebalance_disk and remove_disks results
  (PR#8)  Ignore capacity-config disks that are not among Kafka logdirs       [3-way IntraBrokerDiskCapacityGoal]
  (PR#10) Fix IntraBrokerDiskUsageDistributionGoal busy loop ... and one-way intra-broker swaps
  (PR#7)  Add intra.broker.disk.balance.threshold config for intra-broker disk goals
    (Integration PR#7 -> PR#3)   count unbalanced disks with the intra-broker threshold
  (PR#1)  Support rebalancing disks broker by broker                          [3-way IntraBrokerDiskCapacityGoal; 11-03: + bug 1]
    (Integration PR#1 -> PR#3)   disk balance stats over the requested brokers only
  (PR#16) Add IntraBrokerDiskIORateDistributionGoal to balance disk I/O within brokers
    (Integration PR#16 -> PR#7)  I/O threshold falls back to intra.broker.disk.balance.threshold
    (Integration PR#16 -> PR#1)  I/O goal honors the broker scope
    (Integration PR#16 -> PR#3)  I/O goal reports itself as intra-broker; ioRate block in the disk stats (L)
B (PR#4)  Honor destination_broker_ids in replica swaps
  (PR#6)  Add included_topics parameter as an alternative to excluded_topics
  (PR#18) Honor excluded_topics in demote_broker requests, and demote leadership only to in-sync replicas   [new 11-04]
    (Integration PR#18 -> PR#6)  demote_broker accepts included_topics too                                [new 11-04]
  (PR#12) Document capacity-proportional usage distribution goals for heterogeneous clusters
    (Integration PR#12 -> PR#7)  disk.balance.threshold docs also cover the intra-broker goals
  (PR#34) Pin selected topics to a broker set with BrokerSetAwareGoal
    (Integration PR#34 -> PR#6)  docs: included_topics overrides the config exclusion
  (PR#37) MinTopicLeadersPerBrokerGoal: hold topics and brokers a request cannot fix ...        [new 11-03, 11-04]
    (Integration PR#37 -> PR#34) keep pinned min-leaders topics in their broker set               [new 11-03]
C (PR#25) Batch AdminClient config RPCs in ReplicationThrottleHelper
  (PR#30) Fix replication throttles hanging the executor, lingering or blocking kept followers
                                                         [L port onto #25's batched helper; 11-03: fix 1 + bug 3]
  (PR#5)  Allow decreasing topic replication factor with offline replicas or lagging followers
  (PR#13) Adjust replication throttle dynamically based on broker network headroom
                                     [M: per-broker rates on #25+#30; 10-31 per-broker /state; 11-01 v3; 11-03 fixes 2, 3]
    (Integration PR#13 -> PR#30) close the adjuster vs end-of-execution sweep race; count kept followers on the leader only
  (PR#9)  Add ThrottleAwareReplicaMovementStrategy to start replica movements within the replication throttle  [= #2460, D7]
    (Integration PR#9 -> PR#13)  budget against the adjuster's live throttles
  (PR#11) Add OneReplicaPerPartitionMovementStrategy to move one replica per partition at a time
    (Integration PR#11 -> PR#9)  step tasks inside the throttle budget
    (Integration PR#11 -> PR#13) reset movement progress per step (spurious escalation)
  (PR#38) Limit concurrent partition movements per logdir      [new 11-03; resolved into #9's budgeted loop, after #13's hold-back]
D (PR#2)  Rollback in-progress intra-broker replica movements upon stopping execution
  (PR#26) Add intra-broker goal violation detection and log dir throttling   [+ SELF_HEALING_INCLUDED_TOPICS for #6]
    (Integration PR#26 -> PR#1)  self-healing heals only the violating brokers (D6); broker-by-broker plumbing
    (Integration PR#26 -> PR#7)  violation thresholds from intra.broker.disk.balance.threshold
    (Integration PR#26 -> PR#3)  disk balance stats use the goal's band
    (Integration PR#26 -> PR#16) I/O goal: violation multiplier + detection docs
  (PR#40) Place the replicas of removed disks with the intra-broker goals   [new 11-04; after every disk-goal PR; resolved vs #1/#7/#10/#16/#26]
    (Integration PR#40 -> PR#16) I/O goal places the replicas of removed disks too
  (PR#17) Support dynamically changing replication and log dir throttles of an ongoing execution
                                                         [M: concurrency fix redone on #25; (Int 17->30) folded in]
    (Integration PR#17 -> PR#5)  removeThrottleRate only on data-movement proposals
    (Integration PR#17 -> PR#9)  budget from the live per-broker rates
    (Integration PR#17 -> PR#13) the adjuster may override a manual throttle; turning it off pins it (D2)
E (PR#24) Add metrics for ongoing execution progress and per-anomaly-type self-healing
    (Integration PR#24 -> PR#26) Sensors.md rows for intra_broker_goal_violation
  (PR#29) Report in-flight progress, rate and remaining time of partition movements, and alert on stuck movements
                                                         [#17 compile break]
    (Integration PR#29 -> PR#24) remaining-time note points at estimatedRemainingTimeMs
    (Integration PR#29 -> PR#2)  rolled-back movements are not moved data
    (Integration PR#29 -> PR#13) document the growth-based progress rate (D10)
F (PR#15) Persist execution state and recover interrupted executions after restart [one configsEqual rule]
    (Integration PR#15 -> PR#30) one persisted throttle record (D3, L); a graceful shutdown leaves in-flight movements to Kafka  [11-07]
    (Integration PR#15 -> PR#5)  keep the data-movement filter on the recovery paths
    (Integration PR#15 -> PR#13) persist that the adjuster throttled the execution, and resume from what it set  [11-07]
    (Integration PR#15 -> PR#17) persist runtime throttle changes and the adjuster switch as one field (D2)  [11-07]
    (Integration PR#15 -> PR#26) persist the log dir throttle and the values it replaced; the cleanup waits for log dir moves  [11-07]
    (Integration PR#15 -> PR#1)  persist the broker-by-broker flag
G (PR#39) Queue a disk rebalance after a rebalance            [new 11-03; inherits #1/#6/#26 flags, #13/#15/#17 state overlays]
    (Integration PR#39 -> PR#15) a restart queues the disk rebalance again, or starts it          [new 11-03, grown 11-07]
    (Integration PR#39 -> PR#1)  queued disk rebalance runs broker by broker; offline logdirs name the broker  [new 11-03]
```

Size of the integration work: 2 L (the ioRate block of (Integration PR#16 -> PR#3), and D3), about 9 M or S-M, the rest S. The two big conflict
ports (#30 on #25, #13 on #25+#30) are inside PR commits and unavoidable whatever the order.

---

## 3. Step by step: the commits

Size: S < 30 lines, M 30-150, L > 150 or design work. Importance: MUST = compile, tests, correctness or a
dangling cluster state; SHOULD = visible inconsistency or doc; OPTIONAL = enhancement (deferred, section 4).
"in PR commit" = resolved while applying the PR, no separate commit.

### Phase A — disk planning

**1. (PR#3)**. Applies cleanly (rebased onto f63d19c3 in the sweep).

**2. (PR#8)**. Conflicts with #3 in `IntraBrokerDiskCapacityGoal`, `Broker`, `Host`, `Rack`, `ClusterModel`,
`MonitorUtils`, `LoadMonitorTest`, `MonitorUtilsTest`. In PR commit: keep #8's failed-log-dir branch in `MonitorUtils#getReplicaPlacementInfo` (it
already contains #3's `addDeadDisk`), keep #3's `brokersToBalance(clusterModel)` loop in
`IntraBrokerDiskCapacityGoal#initGoalState` with #8's alive-disk sums inside, keep both PRs' model methods
(`removeDisk` / `markDiskForRemoval` in Broker/Host/Rack/ClusterModel), and keep both PRs' tests.
- No integration commit. #8's note "`markDiskForRemoval` subtracts `capacityCountedInBroker`" is effectively
  done: #3's current `markDiskForRemoval` subtracts `isAlive && !isMarkedForRemoval ? capacity : 0`, which
  is the same thing. Switching to the helper and adding the test "markDiskDead after markDiskForRemoval drops
  the capacity once" are OPTIONAL (section 4).

**3. (PR#10)**. Applies cleanly.

**4. (PR#7)**. Conflicts in `IntraBrokerDiskUsageDistributionGoal` (+ test).
- **(Integration PR#7 -> PR#3)**, S, MUST: #3's static `IntraBrokerDiskUsageDistributionGoal.balancePercentageWithMargin(BalancingConstraint)`
  (which `DiskBalanceStats.compute` calls) reads `intraBrokerDiskBalancePercentage()`. That one edit
  satisfies both PRs' notes. Fix its javadoc, and the `numUnbalancedDisks` descriptions that name
  `disk.balance.threshold` (`clusterModelStats.yaml` ~line 125, `REST-APIs.md` ~line 389). [#3 body, #7 body]

**5. (PR#1)**. Conflicts in `IntraBrokerDiskCapacityGoal`, `IntraBrokerDiskUsageDistributionGoal`,
`ParameterUtilsTest`, `REST-APIs.md`.
- **(Integration PR#1 -> PR#3)**, S-M, SHOULD: compute `DiskBalanceStats` ("Disk balance (before -> after)") over
  the requested brokers only (`destination_broker_ids`, and `brokerid_and_logdirs` for remove_disks), or label
  it cluster-wide. [#1 body, c1]
- Merge rule (in PR commit) for `IntraBrokerDiskCapacityGoal`, the three-way merge of #3, #8 and #1:
  `initGoalState` sets `_requestedBrokerIds` first (#1), then the `brokersToBalance` loop (#1/#3), whose body
  is #8's alive-disk sums (these agree with #3's `checkCanRemoveDisks`). `brokersToBalance` =
  `aliveBrokersForIntraBrokerGoal(clusterModel, _requestedBrokerIds)`, then #3's `removeIf` in disk-emptying
  mode. Main's switch-to-`yield` drift must be resolved in this file for both #3 and #1. [c1 item 3, shallow pass]
- **Since the plan (2026-11-03, D13): bug 1 is folded into (PR#1)** (fork #1's 6th commit `3fa43697`, = upstream
  #2440's head).
  - Before any execution that moves replicas between disks, `Executor#sanityCheckNoOfflineLogDirs` describes the
    log dirs of the brokers involved (`ExecutorAdminUtils.offlineLogDirsByBroker`). If one has an offline log dir,
    it throws an error naming the broker and its dirs. The reason: Kafka refuses every log-dir move on such a broker.
  - The executor is released, nothing starts, and the brokers stay as they were. It fails; it does not skip the
    broker. To run the other brokers, leave it out with `destination_broker_ids`.
  - Tests: `ExecutorOfflineLogDirTest`. Lab: `../pr1/run.sh 11`, `run.sh 56`.
  - Later steps that touch it: (PR#26) adds the `logDirThrottle` argument to the test's `executeProposals` call;
    (Integration PR#39 -> PR#1) reports the refusal in the queued disk phase.

**6. (PR#16)** (own commits on top of #10). Conflicts: `BalancingConstraint`, `ClusterModelStats`,
`ParameterUtils(+Test)`, `proposals.yaml`, `rebalance.yaml`, `REST-APIs.md`. In PR commit: keep #3's
`ParameterUtils#getGoals`; #16's explicit-goals test must then allow the goals of `intra.broker.goals`. Keep both
`diskIORateStDev()` and `diskBalanceStats()`. In `actionAcceptance`, keep #1's `containsKey` guard above #16's new
early ACCEPT (#16's `selfSatisfied` only runs for brokers in `brokersToBalance`, so it is safe).
- **(Integration PR#16 -> PR#7)**, S, MUST: `intra.broker.disk.io.balance.threshold` falls back to
  `intra.broker.disk.balance.threshold` (`_intraBrokerDiskBalancePercentage` in the `BalancingConstraint`
  constructor); keep both lines added after the loop in `setResourceBalancePercentage`. [#16 body]
- **(Integration PR#16 -> PR#1)**, S, MUST: the I/O goal honors the broker scope:
  `_requestedBrokerIds = optimizationOptions.requestedDestinationBrokerIds()` in `initGoalState`,
  `brokersToBalance` returns `GoalUtils.aliveBrokersForIntraBrokerGoal(...)`. Add an I/O case to
  `IntraBrokerDiskRebalanceScopeTest`. [#16 body]
- **(Integration PR#16 -> PR#3)**, **L (~200-250 main lines + ~150 test lines + yaml/docs), MUST: the maintainer
  decided on 2026-10-30 not to defer the `ioRate` block.** [#3 body, #16 body]
  - **S part.** `IntraBrokerDiskIORateDistributionGoal#isIntraBrokerGoal()` returns true. Otherwise #3 renders
    the goal's stats as those of an inter-broker goal.
  - **Why the block is needed.** #3's `DiskBalanceStats` has only a `usage` block, so a run of the I/O goal shows
    nothing about I/O, either per goal or in the before -> after summary. The class javadoc already anticipates
    more blocks ("grouped by the metric they are about (currently only the disk usage)").
  - **`DiskBalanceStats.DiskIORateStats`** (new, `@JsonResponseClass`, JSON key `ioRate`, next to `usage`). It is
    computed in the same loop of `DiskBalanceStats.compute`, over the same disks: alive, with a positive capacity.
    It therefore follows (Integration PR#1 -> PR#3)'s broker scope for free.
    - The per-disk rate is `GoalUtils.diskIORate(disk, balancingConstraint.diskIOReadWeight())`, the goal's own
      estimate: NW_IN of every replica, plus the read weight times NW_OUT of leaders. Its unit is KB/s, like
      `NW_IN`.
    - `AVG`, `MAX`, `MIN`: the estimated I/O rate of the disks. `MAX` and `MIN` carry the broker and logdir.
    - `STD`: the deviation of each disk from its broker's average disk I/O rate. This is the same number as #16's
      `ClusterModelStats#diskIORateStDev()`; assert that they are equal in a test, and keep both.
    - `maxRatio`: the disk with the highest I/O relative to its broker's average, in percent, with its broker and
      logdir. This is "the most I/O-spread disk". Absolute rates cannot be compared across brokers, but this ratio
      is what the goal's band is defined on.
    - `maxSpreadWithinBroker`: the largest (max - min) / average over the disks of one broker, in percentage
      points of that average, with the broker.
    - `numUnbalancedDisks`: the disks outside the I/O goal's band, avg x (1 +/- (t - 1) x 0.9), where
      t = `intraBrokerDiskIOBalancePercentage()` (#16's threshold, which falls back to #7's through
      (Integration PR#16 -> PR#7)). Add a static `balancePercentageWithMargin(BalancingConstraint)` to the I/O
      goal, as #3 did for the usage goal, so the stats and the goal share one formula.
    - A broker whose disks all estimate 0 I/O has no ratio. Leave it out of `maxRatio` and
      `maxSpreadWithinBroker`, and count its disks as balanced, because the goal's band is [0, 0] there.
  - **Rendering.**
    - The plaintext `DISKS:` block gets `DISK IO RATE:{unbalanced: n maxRatio: x% (broker b logdir)
      maxSpreadWithinBroker: ypp (broker b)}` plus AVG / MAX / MIN / STD lines, in the same style as `DISK USAGE`.
    - JSON: `ioRate` under `diskStatistics` and under the before / after keys of `OptimizerResult`. It is always
      present when the model has disks, because it is a cheap estimate.
    - The `OptimizerResult` summary gets a second line, `Disk I/O balance (before -> after): unbalanced disks a
      of n -> b of m, max ratio x% -> y%, max spread within a broker ...`. It is shown **only if
      `IntraBrokerDiskIORateDistributionGoal` was among the optimized goals**, so plain `rebalance_disk` users
      without the I/O goal see no new line.
  - **Schema and docs.**
    - `clusterModelStats.yaml`: `ioRate` in `DiskBalanceStats` (required), plus new `DiskIORateStats` and
      `DiskIORateValue` schemas (`rateKBps`, optional `broker` / `logdir`; ratios in percent).
    - `optimizationResult.yaml`: its description only.
    - `REST-APIs.md`: the disk statistics paragraph of #3, which says the I/O figures are estimates from network
      load, as per-disk I/O is not observable.
  - **Tests.**
    - `ClusterModelStatsTest`: a hand-built JBOD model with known NW_IN / NW_OUT and a read weight of 0.5. Check
      AVG / MAX / MIN / STD, `maxRatio`, the unbalanced count against the band at two thresholds, and a broker
      with zero I/O.
    - `OptimizationResultTest`: `ioRate` before / after in the JSON; the summary line shown with the I/O goal
      and absent without it.
    - The JSON-schema test that checks `@JsonResponseClass` against the yaml.
  - **Later steps that must keep the block in line.** (Integration PR#26 -> PR#16) changes the I/O goal's band
    (multiplier on goal-violation runs, low-utilization leniency), so `numUnbalancedDisks` must switch to that
    function at that step (it is listed there).

### Phase B — request scoping and placement constraints

All four sit on f63d19c3 and apply to it with zero conflicts. There is no semantic dependency on the disk group
in either direction, and placed after it, their conflicts are mechanical.

**7. (PR#4)**. Conflicts only in `REST-APIs.md`: adjacent rows of the proposals table (#4's
`destination_broker_ids` row, the `rebalance_disk` row rewritten by #3/#16); keep both. Checked, nothing needed: #4 x #1 (intra goals swap through `maybeSwapReplicaBetweenDisks`, not `eligibleReplicasForSwap`), #4 x #16.

**8. (PR#6)**. Conflicts only in `ParameterUtilsTest` (imports + appended tests from #1/#3; keep both). Checked,
nothing needed: #6 x #1 (`included_topics` reaches `rebalance_disk` through `ProposalsRunnable` and the intra goals
honor `excludedTopics`), #6 x #16, #6 x #4 (#4 is what makes #6's flagship `included_topics=...&destination_broker_ids=5,6`
example hold for swaps). #6 x #3: `remove_disks` accepts neither `excluded_topics` nor `included_topics` (400), so #6's `_includedTopics` in `RemoveDisksRunnable` is always null. There is no interaction, and topic filters on
remove_disks are not wanted (a removed disk must be emptied fully).

**8a. (PR#18)** (added 2026-11-04; maintainer: "PR#18 is a good place for it"). Fork #18 = upstream #2489 (issue #2424),
2 commits on f63d19c3: e8147de7 `excluded_topics` on `demote_broker`, d224ce5f the in-sync replicas.
- **What it does.** `demote_broker` honors `excluded_topics` (the matching partitions keep their leader and
  order). A demotion moves the leadership only to a replica Kafka can elect: in sync, online, not demoted, on an
  alive broker not excluded for leadership. That replica is swapped to the front (`[1,2,3]` ISR `[1,3]` ->
  `[3,2,1]`), and a partition without one is left alone. Before, `skip_urp_demotion=false` elected whatever came
  next, often a lagging replica (Kafka: `PreferredLeaderNotAvailableException`), and two demoted brokers could
  hand leadership to each other. The default `skip_urp_demotion=true` still skips every under-replicated partition.
- **Conflict**, one line: `DemoteBrokerRunnable`'s user-request `super(...)`, where #6 added the `includedTopics`
  argument after the excluded topics. Resolved in (PR#18) as `parameters.excludedTopics(), null`.
- **(Integration PR#18 -> PR#6)**, S, MUST. #6 offers `included_topics` wherever `excluded_topics` is accepted.
  `demote_broker` now takes it: `DemoteBrokerParameters` (via `ParameterUtils#includedTopics`: mutually exclusive,
  not empty), the runnable passes it on and honors the topic filter when either parameter is set, plus the
  spec, the wiki row and the Python client. #6's `RunnableUtils#computeOptimizationOptions` already turns it into
  the excluded set (the model's topics that do not match, which overrides the config exclusion), so the goal
  needs nothing. `DemoteBrokerRunnableTest#testDemoteWithIncludedTopics`.
- Checked, nothing needed: no later commit touches #18's files except other sections of `REST-APIs.md`; the 45
  later commits replay with no conflict (range-diff all `=`). Self-healing demotion passes no topics (null,
  null) and now also gets the in-sync rule.
- Tests: at (PR#18) `DemoteBrokerRunnableTest` 3/3; at (Int 18->6) and at the tip: checkstyle,
  `PreferredLeaderElectionGoalTest` 16/16, `DemoteBrokerRunnableTest` 4/4, `RequestParameterTest` 1/1,
  `ParameterUtilsTest` (23 at the step, 35 at the tip).
- Lab: `../prdemote/run.sh` with `CELL=ea18` (b1:d3 with 2 / 1 / 0 in-sync followers): items 3, 4 and 12. All are dry runs.
- UI: the glass branch (cruise-control-ui fork #3, `a814c56`) has a Partitions block on Demote Brokers / Disks
  for all four parameters.

**9. (PR#12)**. Conflicts in `Configurations.md`: #7 inserts its row right after the `disk.balance.threshold` row #12 rewrites; keep both.
- **(Integration PR#12 -> PR#7)**, S, SHOULD (docs): #12's new `DISK_BALANCE_THRESHOLD_DOC` and its
  Configurations.md row describe only broker-level utilization. But `disk.balance.threshold` also drives
  `IntraBrokerDiskUsageDistributionGoal`, and #7's and #16's thresholds fall back to it. Add one sentence to
  both. Optionally restate #7's / #16's "1.10 means ..." examples in #12's "within 0.90x-1.10x" style.

**10. (PR#34)**. Applies cleanly. Checked, nothing needed: #34 x #4 (the goal never swaps; its eviction goes
through `maybeApplyBalancingAction` -> `eligibleBrokers`, which honors `destination_broker_ids`), #34 x #12, #34 x #1 / #3 (`isIntraBrokerGoal()=false` is right). If a unit-test job fails with a `LinkageError` in
`AbstractKafkaSampleStoreTest`, that is the forkEvery=25 grouping problem, already fixed on the branch.
- **(Integration PR#34 -> PR#6)**, S, SHOULD (docs): `included_topics` overrides
  `topics.excluded.from.partition.movement`. So with the Hash/Original policies, a topic the operator excluded
  because it cannot fit in one set becomes enforced once it is named in `included_topics`, and the run fails
  with "not brokerSet-aware". Extend #34's Pluggable-Components.md sentence "Topics in `excluded_topics`, ..."
  with "or not matching `included_topics`; `included_topics` overrides the config exclusion".

**10a. (PR#37)** (added 2026-11-03, D14). Applies cleanly after (Integration PR#34 -> PR#6).
- **What it does.** `MinTopicLeadersPerBrokerGoal` no longer fails a request over topics the request cannot move.
  It *holds* them instead.
  - Held topics: the excluded topics, and, when only new replicas may move (e.g. a replication factor change),
    the topics without one.
  - A held topic is not enforced and not made worse: a leadership move that would put a broker below its
    minimum is rejected.
  - [11-04] Brokers outside `destination_broker_ids` are held too: their followers are still promoted (the
    parameter does not restrict leadership), but no replica is moved to them, and what promotion cannot fix no
    longer throws. Found on a production cluster: every `destination_broker_ids` dry run failed with "Cannot make broker
    <id> have at least 5 leaders from topic <topic>" (same on main).
  - [11-04] Nothing held makes the goal VIOLATED any more (`optimize` returns true; one aggregated INFO line lists
    what stays below the minimum), like RackAwareGoal skipping excluded topics. The maintainer: an RF change that
    satisfies its own topic and an excluded topic must not read VIOLATED. Lab: pr37 1 FIXED, 2 NO-ACTION
    (were VIOLATED), 5/6 200 FIXED (were 500). Enforced topics on brokers that may receive replicas still fail
    as before.
  - [11-04] Rewrite: the new (PR#37) = the old one + exactly fork `d3ff99fc..c5c3bc90`; (Int 37->34) conflicted
    in the out-of-reach log only (kept both the broker-set filter and the destination condition).
- **(Integration PR#37 -> PR#34)**, M, MUST. A real bug found while writing #37 (the design doc's feature 3 (c) was
  wrong). On main and on #34, `BrokerSetAwareGoal` skips every topic that matches
  `topics.with.min.leaders.per.broker`, whatever the goal order, so with `.*` no topic is pinned at all and only a
  WARN shows. Now:
  - BrokerSetAwareGoal skips those topics only if MinTopicLeadersPerBrokerGoal was optimized before it (it
    overrides `optimize()` to see the optimized goals). Otherwise it pins them like any other topic. The WARN now
    says to put BrokerSetAwareGoal first.
  - When BrokerSetAwareGoal ran first, MinTopicLeadersPerBrokerGoal takes its bindings (`brokersByBoundTopic`).
    For a bound topic, it counts over that broker set only (`isInBrokerSetOf`): the minimum when `0` means
    floor(leaders / brokers), the "enough leaders" check, the enforcement, the held report and
    `doesLeaderRemoveViolate`. Otherwise it would demand leaders on brokers the topic may not use.
  - Tests: `BrokerSetAwareGoalTest` +3 (a pinned topic is enforced when BrokerSetAwareGoal is first, skipped after
    MinTopicLeaders, and the combined run counts only the set). Red without the change: "Cannot make broker 0
    have at least 1 leaders from topic hot". Docs: Pluggable-Components.md.
- Lab: `run.sh 62` (excluded topics), `63` (RF change), `64` (pinned topic, pin cell). All are dry runs.

### Phase C — inter-broker throttling and movement scheduling

In this phase almost every `ReplicationThrottleHelper` (RTH) resolution is a **port**, not a "keep both": #25 deletes the per-entity methods the others build on. Each port goes in the squash of the PR that lands
second, and its commit message body lists what was ported. Details in 5.A.

**11. (PR#25)**. Conflicts with main in `ReplicationThrottleHelper(+Test)`, nearly all of them from the
`AdminClient` -> `Admin` rename (#25 is based on 4ae60250). Do the rename in this commit (helper + test), and
nothing else.

**12. (PR#30)**: **L (~120-150 lines in RTH + ~80 test lines), MUST, in PR commit.** Port #30 onto #25's
batched class, keeping #25's batching, backoff constants (identical values; drop #30's copies) and its strict
"unreadable resource stays pending" rule:
- `AppliedThrottles` recorded at the top of #25's `setThrottles` + the 5-argument constructor; `clearLeftoverThrottles`;
- `removeThrottles` rebuilt on batches: the broker batch, then the topic batch even if brokers failed. Drop a
  broker/topic from the record only once its removal is verified or it needed no ops (incl. a deleted topic).
  Throw at the end if anything failed. `waitForBatchConfigs` must return or throw the set it could not verify;
- the removal-side lower-precedence check in `buildRemoveThrottleRateOps` (skip the delete for every
  lower-precedence source, not only `STATIC_BROKER_CONFIG`). Capture the deleted values there and in
  `buildRemoveThrottledReplicasOps`, so `waitForBatchConfigs` can call the 3-argument `configsEqual`;
- **one inherited-config rule: keep #30's** (`LOWER_PRECEDENCE_CONFIG_SOURCES` + the guard that a `DEFAULT_CONFIG`
  read still showing the just-deleted value has not converged). Drop #25's `CONFIG_SOURCES_INHERITED_AFTER_DELETE`,
  which lacks the guard;
- #30's per-attempt WARN (expected vs current) inside `waitForBatchConfigs`;
- tests: `testThrottlesThatFailToBeRemovedAreRemovedLater` needs a failure-injection hook on #25's batch alter;
  `testClearThrottleDoesNotRemoveThrottledRateNotSetOnBroker` must expect #25's batched describes.
- Side benefit: an unreadable broker in `clearThrottles` now stays recorded and is retried by the sweeper, which
  fixes pr25 README item 5 (skipped with one WARN while the execution reported success).
- **Since the plan (2026-11-03):** fix 1 and bug 3 are folded in, ported onto #25's batched helper.
  - Fix 1: the follower throttled replicas are only the replicas to add.
  - Bug 3: new config `clear.replication.throttles.before.execution`, default false.
  - (PR#5) gets #30's new fix-1 test: a removal-only movement is not throttled at all. (PR#17) and (Integration
    PR#15 -> PR#30) were adapted. Details: `PROGRESS.md`, "fix 1 + bug 3 (#30) and fix 2 (#13) folded".

**13. (PR#5)**: one RTH hunk at the top of `setThrottles` (take #5's rename, filter and early return; keep #25's
LOG, which now counts the filtered list) + `RunnableUtilsTest` (with #6). On #30 it merges cleanly, and the record
lines land after the filter. S.

**14. (PR#13)**: **M (60-100 lines), MUST, in PR commit.** Conflicts in `Executor` (1 hunk: #13 splits
`interBrokerMoveReplicas`) and RTH (~8 hunks).
- `buildSetThrottleRateOps` must use #13's per-broker `throttledRateOps` instead of `_throttleRate`; otherwise
  every `setThrottles` batch resets adjusted brokers to the base rate (and on the headroom path, to the max).
- Keep `synchronized` on `setThrottles` / `clearThrottles` (with #30's `throws InterruptedException`); add
  `_throttledBrokers.addAll` after a successful broker batch; `_throttledBrokers.remove` only in `removeThrottles`'
  verified-success path; widen `throttlingEnabled()` to package-private; initialise #13's maps in the canonical
  constructor.
- `throttleHelperStartingAtHeadroom` and its else branch must use the constructor that takes `RETRIES` and
  `_appliedReplicationThrottles`; otherwise the headroom path's throttles are never recorded and dangle after
  a stop, failure or shutdown.
- SHOULD: drop #13's own `waitForConfigs(Map)` (it duplicates #25's batching and has uncapped retries).
  `updateThrottleRates` uses `describeConfigsInChunks` + `waitForBatchConfigs` with a small retry budget (new
  parameter, e.g. 5), because the adjuster holds the helper lock while it verifies (decision D9).
- **(Integration PR#13 -> PR#30)**, S, SHOULD: end-of-execution race. The adjuster grabs `_replicationThrottleHelper`
  long before `synchronized (throttleHelper)`, while `run()`'s finally sweep (a new helper, another lock) deletes
  broker X and drops it from the record. The adjuster's update then sets X again, and nothing records it. Fix:
  null `_replicationThrottleHelper` while holding the helper's lock, and re-check
  `_replicationThrottleHelper == throttleHelper` inside the adjuster's lock before `updateThrottleRates`.
- Checked, nothing needed: the record keeps brokers, not values, and the adjuster only updates recorded
  brokers, so #30 captures adjuster-set rates and removes them without value matching.
- **Since the plan**, each folded into (PR#13); details in `PROGRESS.md` and the fork #13 body:
  - 10-31: `ongoingReplicationThrottleByBroker` in `/state`.
  - 11-01: adjuster v3.
  - 11-03: fix 2 (in-sync followers count in need and use).
  - 11-03: fix 3 (the MinISR brake slows only the brokers that are behind, and no new inter-broker move goes to
    or from them until they are back in sync: `ExecutionTaskManager#getInterBrokerReplicaMovementTasks(budget,
    brokersToHoldBack)`).
  - With fix 2, (Integration PR#13 -> PR#30) was renamed "...; count kept followers on the leader only".

**15. (PR#9)**. One extra `Executor` hunk from #30:
`tasksToExecute = stop ? emptyList() : getInterBrokerReplicaMovementTasks(replicationThrottleBudget())`. S.
Recommended split (decision D7): **(PR#9)** = upstream #2460's change (`4a8c997b`, the 2-commit v2: the strategy
alone, round-robin dropped, the idle-exception fix of 2026-10-30 included), applied on #13 (one conflict in
`Executor`), then
**(Integration PR#9 -> PR#13)** = the existing, lab-tested wiring (pre-sweep fork commits `0708fd13` + `efb0099e`, replayed in the sweep; rechecked 2026-10-30 as fork #9 `9c35f996` minus (#13 + #2460): budget
against #13's headroom and need, `neededReplicationThrottleByPartition`, docs; 6 files +91 -10, i.e. exactly
fork #9's head minus the first commit). If not split, (PR#9) = fork #9's own commits and there is no
integration commit.
- **Since the plan:**
  - 11-01: (Integration PR#9 -> PR#13) is now "Budget against the adjuster's live throttles". #9 admits movements
    against the live throttle and books in-flight movements at their needed throttle.
  - 11-03: fix 3's hold-back is threaded through #9's call site.

**16. (PR#11)**. Conflicts in `ExecutorConfig`, `ExecutionTaskPlanner(+Test)`, `Configurations.md`,
`Pluggable-Components.md`.
- **(Integration PR#11 -> PR#9)**, S, MUST: both edit the `getInterBrokerReplicaMovementTasks` loop. #9's
  `fits(task)` sits in the same condition as `isExecutableProposal(...)`, and the budget counts the in-progress
  *step* tasks; a two-replica move is charged `2w` on the leader. Add a planner test with both strategies
  chained (`OneReplicaPerPartitionMovementStrategy,ThrottleAwareReplicaMovementStrategy`). [c9 -6387578707]
- **(Integration PR#11 -> PR#13)**, S (~15 lines), SHOULD, **a real bug**: the adjuster's
  `_movementProgressByPartition` (in `Executor`) is keyed by `TopicPartition` and pruned only at each adjuster
  run (72 s). Step k+1 usually starts within ~10 s of step k finishing, so it inherits step k's
  `_bestLagBytes` (about 0). It then looks like "no progress", gets a spurious need doubling after two runs, and
  `_escalatedNeed` compounds across steps up to the max throttle. Fix: keep the task's `executionId` in
  `MovementProgress` (or key by it), and reset `_bestLagBytes` / `_runsWithoutProgress` when it changes. Keeping
  `_escalatedNeed` across steps of the same partition seems right (decision D11).

**16a. (PR#38)** (added 2026-11-03, D15).
- **What it does.** New config `num.concurrent.partition.movements.per.logdir` (default 0 = off): no logdir of any
  broker takes part in more than N movements at a time.
  - Source logdir: the logdir of the current leader's replica, or of the old leader's if the partition has no
    leader.
  - Destination logdir: picked by CC under the limit, and pinned with `alterReplicaLogDirs` before the
    reassignment starts. The pick prefers a logdir with room for the replica, then the fewest movements, then the
    most usable bytes, then the fewest replicas. Space never blocks a move.
  - An intra-broker movement counts on both of its logdirs.
  - A movement that cannot start takes no per-broker slot.
- Resolved in the PR commit, against #9, #11, #13 and #1:
  - Planner: the start check is a `Predicate<ExecutionTask> canStart` in #9's budgeted two-pass loop (5-arg
    `getInterBrokerReplicaMovementTasks(ready, inProgress, max, budget, canStart)`). It is tested **last**, after
    #11's preceding-step check and #9's budget, so a movement held back by a step or by the budget never reserves
    a logdir. #38's own 4-arg overload is dropped, because it is ambiguous with `null` next to #9's.
  - Manager: `getInterBrokerReplicaMovementTasks(budget, brokersToHoldBack, canStart)`. #13's held-back brokers
    get 0 slots before the predicate runs. The intra getter keeps #1's active-broker filter, then the predicate.
  - Executor: passes `canStartReplicaMovement(INTER_BROKER_REPLICA_ACTION)` after `brokersNotToStartMovementsOn()`.
  - The logdir pinning sits before #17's `synchronized (throttleHelper)` block, inside its try-wrapped loop
    (replayed on #2 and #17). #15's merge needed an inner-class indentation fix (second pass).
- No integration commit.
- Lab: `run.sh 57` (off) and `58` (limit 1).
  - Off: up to 5 movements on one logdir, new replicas spread 8/2/2/4.
  - Limit 1: at most 1 per logdir, new replicas spread 4/4/4/4.
  - Wall clock: 90 s off, 111 s on. On main it is 133 s and 211 s, because of main's throttle helper per wave.

### Phase D — intra-broker execution and disk safety

**17. (PR#2)**. Applies cleanly.

**18. (PR#26)**. Conflicts: `KafkaCruiseControl`, `IntraBrokerDiskUsageDistributionGoal`, `ExecutorConfig`,
`Executor`, `RebalanceRunnable`, `RebalanceParameters`, `LoadMonitorTest`, `Configurations.md`. In PR commit,
keep both: the `Executor` constructor (#13's `scheduleWithFixedDelay` + #26's cleaner block), and #30's
fields, `shutdownNow` and `run()` finally next to #26's. The two leftover sweepers handle different config
keys and both run on the single-threaded `_proposalExecutor`, so they cannot double-remove or race. The order
in the finally does not matter. **Compile break git does not flag (with #6), S, MUST:** #26's new self-healing
constructor `RebalanceRunnable(..., boolean isRebalanceDiskMode)` calls the `GoalBasedOperationRunnable`
constructor by position, and #6 inserted `Pattern includedTopics` after the excluded-topics argument. Insert
`SELF_HEALING_INCLUDED_TOPICS,` after `SELF_HEALING_EXCLUDED_TOPICS` (+ its static import from `RunnableUtils`).

- **(Integration PR#26 -> PR#1)**, M (~50 lines + tests), MUST, **decision D6 (maintainer, 2026-10-30)**:
  - Plumbing (S): pass #1's `intraBrokerMovementsBrokerByBroker` through #26's new `executeProposals` overload
    (the one that fills in `default.log.dir.throttle`). Set `_isRebalanceDiskBrokerByBroker` in #26's reworked
    self-healing constructor of `RebalanceRunnable`. Drop the duplicated `_balanceUpperThresholdByBroker.clear()`
    (#1 `af609ac8` is half of #26 commit 3). [#26 body, pr26 Q3]
  - **D6: self-healing an intra-broker goal violation touches only the violating brokers**, through #1's
    `destination_broker_ids` scope. If the disks of brokers X and Y violate, the healing runs as
    `rebalance_disk=true&destination_broker_ids=X,Y`:
    - In `GoalViolationDetector#optimizeForGoal`, when the violations object is `IntraBrokerGoalViolations` and
      the goal produced a diff, collect the brokers of that diff:
      `AnalyzerUtils.getDiff(initReplicaDistribution, initLeaderDistribution, clusterModel)`, then
      `replicasToMoveBetweenDisksByBroker().keySet()` of each proposal. Record them with a new
      `IntraBrokerGoalViolations#addViolatingBrokers`, as the union over the detection goals. Each goal runs on
      a fresh model after a violation, so each diff belongs to one goal.
    - `IntraBrokerGoalViolations#rebalanceRunnable` passes that set to #26's self-healing constructor, which
      takes a new `Set<Integer> destinationBrokerIds` argument in place of `SELF_HEALING_DESTINATION_BROKER_IDS`.
      #1 then limits every intra-broker goal of `self.healing.intra.broker.goals` to those brokers, and with
      (Integration PR#16 -> PR#1) #16's I/O goal as well. An empty set (which should not happen) means no scope,
      as today.
    - Name the brokers in the anomaly's `toString` / reason, so the notifier and `/state` show them.
    - Tests: `GoalViolationDetectorTest`, where a violation on 2 of 3 brokers records exactly those 2 and the
      runnable gets them as destination brokers.
    - The scoped brokers heal in parallel in one execution, because
      `SELF_HEALING_IS_REBALANCE_DISK_BROKER_BY_BROKER` stays `false`. Healing one broker at a time is still
      deferred (section 4). Unfixable violations record no brokers and still skip healing for everyone, as
      today (per-broker fixability is deferred).
- **(Integration PR#26 -> PR#7)**, S, MUST: `IntraBrokerDiskUsageDistributionGoal#initGoalState` passes
  `intraBrokerDiskBalancePercentage()` into `GoalUtils.computeResourceUtilizationBalanceThreshold` (add an
  overload that takes the percentage), so the goal-violation multiplier and the low-utilization leniency still
  apply. [#26 body]
- **(Integration PR#26 -> PR#3)**, M (~30-40 lines), SHOULD, **a gap no note covered**: after #26 the goal no
  longer calls #3's static `balancePercentageWithMargin`, but `DiskBalanceStats.compute` still does. So the
  unbalanced-disk counts (and the "1 +/- (t-1) x 0.9" text in the yaml / REST-APIs.md) drift from the goal's band
  whenever `disk.low.utilization.threshold` > 0, or the multiplier != 1 on goal-violation runs (the defaults
  hide it). Fix: `DiskBalanceStats` calls the same new overload with `isTriggeredByGoalViolation=false`;
  remove or redefine #3's helper. It piggybacks on the overload of the previous item; drop it to section 4 if
  it grows.
- **(Integration PR#26 -> PR#16)**, S-M, MUST: give the I/O goal the same threshold treatment (multiplier when
  `isTriggeredByGoalViolation()`, low-utilization leniency), otherwise detection fires at the manual band on a
  goal whose status is known to be flaky. Document that adding the I/O goal to `intra.broker.goals` silently
  enables I/O detection + self-healing (decision D5), that goal order matters, and that one hot replica above the
  band makes the violation permanently unfixable. [#26 body, pr26 Q3] Also make the `ioRate` block's
  `numUnbalancedDisks` (from step 6) use the I/O goal's new threshold function with
  `isTriggeredByGoalViolation=false`, in the same way (Integration PR#26 -> PR#3) does for the usage block.
  Otherwise its count drifts from what the goal enforces.

**19. (PR#17)** (own commits on top of #26). Conflicts: `Executor`, `ReplicationThrottleHelper(+Test)`. In PR
commit (this note *is* the resolution, [#17 body, #25 body]): redo #17's concurrency fix on #25's rewritten
class: `synchronized` `setThrottles` / `clearThrottles` / `throttleRate()`, `updateThrottleRate(long, Supplier)`
and `removeThrottleRate(Supplier)` evaluating the supplier under the lock, `_throttleRate` read once per call
(#25's `setThrottles` reads it three times); the executor-side lock around `setThrottles` +
`markTasksInProgress` carries over unchanged. M, MUST.
Also in PR commit (with #5): #17 removes `throttlingEnabled()`, so #5's `setThrottles` uses
`Long throttleRate = _throttleRate; if (throttleRate != null)` and `setThrottledRateIfNecessary(broker, throttleRate)`.
- **(Integration PR#17 -> PR#5)**, S, SHOULD: #17's `removeThrottleRate(Supplier)` does not filter proposals.
  Wrap it in `proposalsWithDataMovement(...)`, or it deletes rates on brokers that only take part in
  removal-only moves (`updateThrottleRate` is already filtered through `setThrottles`).
- **(Integration PR#17 -> PR#30)**, S, MUST: #30 narrows `clearThrottles` to throw only
  `InterruptedException`, so trim #17's `catch` around the update in `Executor`. Nothing else: a dynamic
  throttle installed through `setThrottles` is already captured by #30's `AppliedThrottles`. [#17 body]
- **(Integration PR#17 -> PR#9)**, S-M, MUST: #9's budget (adjuster off) uses the per-execution constant
  `_replicationThrottle`. Budget each broker side at the live helper's per-broker rate instead
  (`leaderThrottleRate(b)` / `followerThrottleRate(b)` from #13, which fall back to #17's updated
  `throttleRate()`), read at every planning call. Otherwise raising the throttle of a crawling rebalance never
  admits more moves. Under D2, this is also what the budget uses after the adjuster is turned off in the middle of
  an execution, when the brokers keep the adjuster's last rates or the operator's. [#17 body]
- **(Integration PR#17 -> PR#13)**, M (~40-60 lines + tests), MUST, **decision D2 (maintainer, 2026-10-30)**: while
  the adjuster is on, it owns the rates and may override a manual throttle. The operator makes a throttle stick
  by turning the adjuster off with `admin?replication_throttle_adjustment=false` (#13's existing switch); the
  throttle then holds for the rest of the execution. [#17 body, PR#13 session]
  - `replication_throttle=X` while the adjuster is on: #17's `updateThrottleRate` also clears #13's per-broker
    `_leaderThrottleRateByBroker` / `_followerThrottleRateByBroker` under the helper lock. Without that, X only
    reaches brokers the adjuster never touched, and the next `setThrottles` batch writes the adjusted rates
    back. The adjuster may then move X at its next run.
  - Turning the adjuster off during an execution: once #13's wait for an in-flight update is over, if the
    operator set a throttle in this execution, re-apply it on every throttled broker through the same
    `updateThrottleRate` path. Otherwise the rates stay at their last values, as #13 does today. So X holds
    for the rest of the execution whichever request comes first, and also when both parameters are in one
    `admin` request.
  - `replication_throttle=null` while the adjuster is on: reject it (400, "turn replication_throttle_adjustment
    off first"). Otherwise every adjuster run fails in `updateThrottleRates` with "throttling is disabled".
  - **The switch stays off until it is turned on manually (maintainer, 2026-10-30).** This is #13's global switch as
    it is: there is no reset at the end of an execution, and later executions run without the adjuster until
    `replication_throttle_adjustment=true`. A restart reverts it to `concurrency.adjuster.replication.throttle.enabled`,
    as every `admin` toggle in Cruise Control does. The exception is an execution resumed by #15, which turns it
    off again ((Integration PR#15 -> PR#17)). To keep it off across restarts as well, set that config to
    `false`. Say all this in `REST-APIs.md` next to both parameters, and say that `ongoingReplicationThrottle`
    is the base rate, which the adjuster may override per broker while it is on.
  - Tests: an update while adjusting clears the maps and applies X; turning the adjuster off after X re-applies
    X; turning it off without X changes nothing; `null` while it is on is rejected.

### Phase E — observability

PR #24 goes first: it applies cleanly, and #29 takes all the #24 x #29 work in one place.

**21. (PR#24)**: applies cleanly (it conflicts with #15 in `ExecutionTaskTracker` later).
- **(Integration PR#24 -> PR#26)**, S, SHOULD: the per-anomaly-type sensors loop over
  `KafkaAnomalyType.cachedValues()`, so `INTRA_BROKER_GOAL_VIOLATION` is registered automatically. But
  `Sensors.md` needs its three rows (`num-of-self-healing-started-for-intra_broker_goal_violation`,
  `...-ended-...`, `ongoing-self-healing-duration-ms-for-intra_broker_goal_violation`), or #24's claim that
  documented == registered breaks.

**22. (PR#29)**: conflicts in `ExecutionTaskTracker`, `Executor`, `ExecutionTaskManagerTest`,
`ExecutorAdminUtilsTest`, `Sensors.md`. (The sweep already rebased it and did the `Admin` rename.) In PR commit, S,
MUST:

- `ExecutorAdminUtilsTest`: #2 and #29 both create it; merge into one class.
- `Executor` with #9/#13: three keep-both hunks (fields, constructor, start of `interBrokerMoveReplicas`:
  `logInterBrokerReplicaMovementSkew(...)` + `_dataMovementProgressCheckScheduler.reset()`).
- **`Executor` with #17, a compile break git does not flag**: after the marked hunks, two auto-merged lines
  still call `updatePartitionMovementMetrics(..., System.currentTimeMillis() - startTime)` (inter and intra
  loop), but #29 removed `startTime`. Replace them with `updatePartitionMovementMetrics(INTER_BROKER_REPLICA_ACTION)` /
  `(INTRA_BROKER_REPLICA_ACTION)`; keep both `_ongoingExecution*ThrottleHelper = ...` and `reset()`.
- `ExecutionTaskManagerTest` (with #1): both append tests; keep both.
- With #24: `ExecutionTaskTracker#markTaskState` finished branch: #29's `markDataMovement(...)` replaces
  `.mark(dataToMove)`, keep #24's `isCompleted` / `_completed*` lines; in `clear()` keep both sets of resets.
  `Sensors.md`: #24 already documents `partition-data-movement-rate-MB`, `partition-movement-count-per-second`
  and `partition-movement-MB-per-second`, so drop #29's three rows and move #29's meaning into #24's text (with
  #29 they include data moved by in-progress movements).
- **(Integration PR#29 -> PR#24)**, S, SHOULD: #24's note computes remaining time as
  `(remaining-MB + in-execution-MB) / partition-movement-MB-per-second`, which double-counts in-progress data
  and uses the phase average. Point it at #29's `/state estimatedRemainingTimeMs`. OPTIONAL: after a stop,
  subtract pending tasks from #29's estimates in `STOPPING_EXECUTION` (#24's `remaining-MB` already reads 0).
- **(Integration PR#29 -> PR#2)**, S, SHOULD: #2 turns stopped intra tasks into DEAD, and #29's
  `markTaskState` marks the unmetered rest of DEAD/ABORTED tasks into `partition-data-movement-rate-MB`. A stopped
  disk rebalance then reports rolled-back moves as moved data. Fix: mark the rest only for COMPLETED (for
  DEAD/ABORTED just remove the metered entry), and in `updatePartitionMovementMetrics` use #24's `_completed*` +
  in-progress moved data instead of `finished*`.
- **(Integration PR#29 -> PR#13)**, S, SHOULD + **decision D10**: #29 measures progress as growth of the new
  replica, #13 as a shrinking lag. A partition written at or above its throttle grows but never catches up, so
  #29 raises no stuck alert and its `estimatedRemainingTimeMs` never comes true. Option: base #29's rate on the
  decrease of (total - moved). This changes what the reported rate means.
- Checked, nothing needed: #29 x #26 / #1 / #11 / #30 (waiting brokers' and held-back tasks stay PENDING, so
  they are not polled or alerted).

### Phase F — recovery

**23. (PR#15)**. Conflicts: `ExecutionTaskTracker`, `Executor`, `ExecutorState`, `ReplicationThrottleHelper(+Test)`,
`executorState.yaml`, `ExecutionTaskManagerTest`. In PR commit: drop #15's `isEntityLevelConfig` branch in
`configsEqual` (redundant with #30's rule, which is already in, and unguarded), and put #15's
`_removeOnlyOwnRates` / `isOwnRate` check after the lower-precedence skip in `buildRemoveThrottleRateOps`. S, MUST.
- **[11-07] #15 gaps 1, 2, 3, 4, 5, 6, 7, 9, 12** (the list chosen on 2026-11-04 after a production restart; design and lab:
  `../pr15gaps/DESIGN.md`, `README.md`). In (PR#15), from fork #15's 8th commit 9797f696: a periodic checkpoint
  (`executor.state.checkpoint.interval.ms`, 5 min; gap 1), the resume count starts over once a resumed execution completes
  a task (2), admin concurrency / max movements / interval changes persisted (5), execution ids, start times, finished
  tasks and the user task kept by a resumed execution (12), and the reassignments listed before the replicas are read at
  recovery. Its experiment-all resolution: #11's step loop keeps the execution ids; `addFinishedTasksToTrace` also counts
  #29's total and completed data. `persistExecutionParameterChange` moved from (Int 15->17) into (PR#15).
  Integration commits grown: 15->30 detaches the execution on a graceful shutdown with resume on (3); 15->13 persists and
  restores the adjuster's per-broker rates and concurrency (4, `PersistedAdjusterState`); 15->17 replaces the two adjuster
  booleans by `replicationThrottleAdjuster` ON / TURNED_OFF / OFF, recorded at the start (6 = BUGS-TO-FIX bug 2); 15->26's
  cleanup waits for and cancels in-flight log dir moves before restoring their throttle (7); 39->15 persists the queued
  disk rebalance with its parameters and queues it again or starts it (9 = BUGS-TO-FIX 2e). Gaps 8 (#11's steps), 10 (bug
  3, resume on demand), 11 (#2's parked futures) and 13 (ledger, journal) stay deferred (section 4).
- **(Integration PR#15 -> PR#30)**, **L (~300 lines), MUST for "nothing dangles after a restart", decision D3**:
  one cleanup mechanism. Persist #30's `AppliedThrottles` (brokers + proposals) next to the execution state and
  route #15's recovery cleanup through it, so throttles #30 retained (a down broker, a move Kafka still runs) and
  throttles of brokers that are down at the restart are retried, including across restarts. A lab-tested draft
  exists: `27ffe712` on `lab/pr15x30-wired` (`builds/cc-pr15x30w`; 11/11 restart scenarios clean), but it was
  written on #15 v1. On v2 it conflicts in `Executor`, `FileExecutionStateStore` and
  `PersistedExecutionStateSerde` (v2 streams the JSON and fsyncs). Without it: `../pr15x30` s9/s10/s11 and
  `../pr15v2` s12 leave a broker rate behind.
- **(Integration PR#15 -> PR#5)**, S, MUST: #15's recovery path calls `clearThrottlesForProposals` directly; keep
  #5's `hasDataMovement` filter on that path (move the filter down into the shared helper). [#15 body]
- **(Integration PR#15 -> PR#13)**, S-M, MUST when the adjuster is enabled: an execution with neither
  `replication_throttle` nor `default.replication.throttle` is throttled by the adjuster, but #15 persists `null`
  and its cleanup then skips the throttles. Persist the rate actually applied (the adjuster's starting rate, or a
  `throttled` flag). Workaround: set `default.replication.throttle`. [#15 body, pr15/INTEGRATION 2a]
- **(Integration PR#15 -> PR#17)**, M, SHOULD:
  - Persist each runtime change (via `throttleRate()`). Otherwise a throttle added to an unthrottled execution
    is the same `null` case, and a recovered execution reverts the operator's correction. [#15 body, #17 body]
  - With D2, also persist whether the adjuster was turned off during the execution, and the operator's
    throttle. A restart brings #13's switch back from the config, so a resumed execution would let the adjuster
    override the throttle the operator pinned. On resume, turn the adjuster off again and re-apply that
    throttle.
- **(Integration PR#15 -> PR#26)**, M, SHOULD: persist `replica.alter.log.dirs.io.max.bytes.per.second` and the
  value it replaced; a crash otherwise turns a temporary log-dir rate into a permanent one that every later
  execution "restores". [#15 body, pr26 Q5]
- **(Integration PR#15 -> PR#1)**, S, MUST: persist `intraBrokerMovementsBrokerByBroker`; a resumed disk
  rebalance otherwise runs on every broker at once. [#15 body]

### Phase G — queued disk rebalance (added 2026-11-03)

**24. (PR#39)** (D16).
- **What it does.** `rebalance?queue_rebalance_disk=true&dryrun=false` reserves a disk rebalance for the same user
  task. Once the rebalance's execution completes:
  - The executor stays reserved (`GENERATING_PROPOSALS_FOR_EXECUTION`).
  - The load monitor gets up to 2 x `partition.metrics.window.ms` to be complete again.
  - A fresh disk plan (`intra.broker.goals`) is executed under the same UUID.
  - A stop, or a failed rebalance, drops it.
  - `/state` shows `queuedExecution: REBALANCE_DISK`.
  - Self-healing never queues one.
- Resolved in the PR commit:
  - The queued runnable passes on #6's `included_topics`, #26's `log_dir_throttle` and #1's
    `rebalance_disk_broker_by_broker`, and uses the branch's `ProposalsRunnable` and `executeProposals`
    signatures. Its goals are `intra.broker.goals` (`rebalanceDiskModeGoals(config)`), as `rebalance_disk=true`
    without `goals`.
  - `ExecutorState`: one copy constructor for #13's per-broker throttles, #15's recovery and the queued type.
    `state()` applies the overlays in this order: throttles (#17), per broker (#13), recovery (#15), queued.
  - `shutdown()` keeps #15's `_shutdownRequested` and also cancels the queued execution. `notifyFinishedTask`
    keeps #15's `_isResumedExecution` branch.
  - The hand-off from the rebalance to the disk phase runs outside the executor lock, because `shutdown()` holds
    that lock while it waits for the execution thread.
- **(Integration PR#39 -> PR#15)**, M, MUST: a queued disk phase must not vanish silently on a restart.
  - `PersistedExecutionState` gets the queued type (builder, serde key `QUEUED_EXECUTION`; null for a resumed
    execution).
  - On recovery, CC raises an alert and logs "Task [uuid] queued REBALANCE_DISK is not resumed after the restart:
    request it again once the interrupted execution is recovered.", and the recovery part of `/state` gets
    `queuedExecutionNotResumed`.
  - [11-07] Re-queuing is done (gap 9 / BUGS-TO-FIX 2e): `queuedExecutionParameters` (every request parameter the disk phase
    inherits), `Executor#setQueuedExecutionFactory` (KafkaCruiseControl rebuilds a REBALANCE_DISK), a resumed rebalance
    queues it again, and a rebalance that completed with its disk phase not started yet keeps its state, so a restart starts
    the disk phase; reported as `queuedExecutionResumed`. The alert above remains for a state without parameters.
  - Tests: serde round trip, `ExecutorRecoveryTest#testQueuedExecutionIsReportedNotResumed`, `#testResumeQueuesTheQueuedExecutionAgain`,
    `#testRestartStartsTheExecutionQueuedAfterACompletedExecution`.
- **(Integration PR#39 -> PR#1)**, S, MUST.
  - `rebalance_disk_broker_by_broker` is accepted with `queue_rebalance_disk`, not only with `rebalance_disk`.
  - When the disk phase fails to start, the user task finishes with `the execution failed to start:
    <message>`. For a refusal by bug 1's offline-logdir check, that message names the broker.
  - Docs, yaml, and a `ParameterUtilsTest` case.
- Checked, nothing needed: #39 x #38. The disk phase's intra-broker movements go through #38's logdir limit too
  (`getIntraBrokerReplicaMovementTasks(canStartReplicaMovement(INTRA_BROKER_REPLICA_ACTION))`).
- **`destination_broker_ids` and the other inherited parameters** mean different things in the two phases. See
  `BUGS-TO-FIX.md` feature 2, items 2a-2e (not implemented).
- Lab: `run.sh 59` (one task, two executions), `60` (stop drops it), `61` (nothing between brokers: the disk
  phase starts at once), `65` (broker by broker with `log_dir_throttle`). G5 (restart) is by hand.

---

## 4. Deferred: noted, NOT implemented in experiment-all

| from | item | size | why deferred / what to live with |
|---|---|---|---|
| #1 x #3 | `remove_disks` runs all `intra.broker.goals` on the brokers in `brokerid_and_logdirs` (c1 -6137245138: capacity goal first, scope to those brokers, combined completeness, usage goal skips 0-capacity disks, docs/tests) | L | a feature, not a fix; remove_disks stays a one-shot drain as documented by #3 |
| #1 x #3 | broker-by-broker option on `remove_disks` | S | optional |
| #26 x #3 | `log_dir_throttle` on `remove_disks` | S-M | optional; `default.log.dir.throttle` applies |
| #16 x #3 | estimated disk I/O column in the per-logdir load rows | M | optional |
| #26 x #1 | self-healing heals one broker at a time (a new config feeding `SELF_HEALING_IS_REBALANCE_DISK_BROKER_BY_BROKER`) | S | optional. Under D6 the healing is scoped to the violating brokers, and they heal in parallel in one execution |
| #26 x #1 | per-broker fixability (one unfixable broker skips healing for all) | L | design work |
| #8 x #3 | `markDiskForRemoval` via `capacityCountedInBroker` + the "markDiskDead after markDiskForRemoval drops once" test | S | cosmetic; behaviour already equal |
| #12 x #34 | cross-link #12's 1G/10G guidance and #34's 10G example | S | docs |
| #4 x #1 | the `destination_broker_ids` rows in REST-APIs.md mention #1's disk scope and #4's swap rule | S | docs |
| #15 x #11 | per-step persistence + chain reconcile + rebased proposal on resume | L | until then #15 refuses to resume a partition left between steps (safe), but its cleanup misses the throttles of later steps' brokers (with D3 the persisted `AppliedThrottles` may cover them: verify in the lab) |
| #15 x #2 | no-progress timeout + the cancel trick for adopted parked log-dir futures | M | Kafka 3.7 bug only; matters only if production runs 3.7.x |
| ~~#15 x #30~~ | ~~graceful shutdown with resume on leaves in-flight moves running for adoption~~ | M | **done 2026-11-07** (step 23, #15 gaps) |
| #15 | full throttle ledger (write-ahead record of every config write) | L | generalises D3 + the #13/#17/#26 persistence items |
| #15 | write the plan once / journal | M | only for 50k+ partition plans |
| #17 x #29 | show the rate in force next to #29's progress | S | optional, rendering only |
| ~~#15 x #24/#29~~ | ~~counters restart; an adopted task's start time = adoption time~~ | S | **done 2026-11-07** (step 23, #15 gaps) |
| #25 (+#30) | bound the strict `setThrottles` verification by a deadline, telling "unreachable" from "not caught up yet": one unreachable broker parks the execution for ~14 min (30 retries, 30 s cap). With #30 it then ends clean and the broker stays recorded | L | design; decision D8 |
| #30 x #26 | merge the two leftover sweepers into one cleaner thread; on a graceful shutdown, queued sweeps (up to ~90 s each with an unresponsive broker) can exceed `KafkaCruiseControl`'s 30 s cap | M | optional |
| #29 x #13 | share the `describeLogDirs` that #13 and #29 each send to the same brokers (#35 would add a third) | M | design, optional |
| #29 x #24 | JMX gauges for in-progress moved MB / remaining time (needs a volatile snapshot set in `ExecutionTaskTracker#markInProgressDataMovement`) | S-M | new metric names: the maintainer's call |
| #29 x #26 | the intra stuck alert compares against `intra.broker.replica.movement.rate.alerting.threshold` (0.2 MB/s) and ignores `log_dir_throttle` | S | matters only when throttle / concurrency < 0.2 MB/s |
| #2 x #17 | `admin?log_dir_throttle=` during a rollback rewrites the rate and answers "updated": make `updateOngoingExecutionLogDirThrottle` return false while `_stopSignal != NO_STOP_EXECUTION` | S | harmless (the finally restores the original) |
| #29 x #11 | `/state` verbose shows progress per step, not per partition | S | doc line |
| #39 x #1/#4 | the disk phase gets its own broker scope (e.g. `queued_rebalance_disk_broker_ids`). Today it inherits `destination_broker_ids`, which means "replicas may land only here" in the rebalance and "balance only these brokers' disks" in the disk phase | S-M | BUGS-TO-FIX feature 2, 2a/2b (2026-11-03, the maintainer's question) |
| #39 | goals for the disk phase (e.g. `queued_rebalance_disk_goals`); today the request's `goals` apply to the rebalance only | S | BUGS-TO-FIX 2c |
| #39 x #26 | self-healing queues a disk rebalance after its own rebalance (config, default off); after a disk failure it must leave out the brokers with offline logdirs, which bug 1 refuses | M | BUGS-TO-FIX 2d |
| ~~#39 x #15~~ | ~~re-queue the disk phase after a restart (persist every request parameter it inherits); today it is reported as not resumed~~ | M | **done 2026-11-07** (step 23, #15 gaps) |

---

## 5. Coverage: what has been analyzed, and how deeply

| source | pairs | depth |
|---|---|---|
| PR bodies / comments, pr15 INTEGRATION, pr17 notes, pr26 README | #15 vs all; #17 vs #25/#30/#15/#9/#13/#29/#1; #26 vs #1/#7/#16/#3/#30/#25/#15; #16 vs #7/#1/#3; #3 vs #7/#16/#1/#8; #8 vs #3; #9 vs #13/#11; #30 vs #15 | code reading; #13x#9 and #15x#30 also lab-tested as wiring commits |
| PR #20 session (2026-10-29) | #20 vs all (#20 dropped 2026-10-30: its items left with it) | code reading + pairwise `merge-tree` |
| #35 pass (2026-10-30) | #35 vs all 22: `DiskCapacityTracker` read in full; the planner / executor / task-manager hunks of the chain at step 20, and at steps 22 and 23 | code reading + chain `merge-tree` hunks |
| this session, throttle-helper pass | #25x#30, #25x#13, #25x#5, #30x#5, #13x#5, #30x#13, #30x#9, #30x#26, #13x#26, #5x#17, the `configsEqual` rule of #25/#30/#15 | code reading + `merge-tree` hunks |
| this session, executor/metrics pass | #24x#29, #29 x #2/#26/#1/#11/#13/#9/#30/#17, #24 x #26/#11/#2, #2 x #26/#1/#17, #11 x #13/#1/#2 | same |
| this session, planning/params pass | #34 x #4/#6/#12/#1/#3, #6 x #1/#3/#5/#16/#26/#4, #4 x #1/#16, #12 x #7/#16; staleness of all disk-goal notes (all still apply; #8x#3 effectively done); three-way merges of `IntraBrokerDiskCapacityGoal` and `IntraBrokerDiskUsageDistributionGoal` | same |
| 2026-11-03, BUGS-TO-FIX pass | bug 1 vs #26/#39; #37 vs #34 (and the goal order), #6, RF change; #38 vs #9/#11/#13/#1/#2/#17/#15; #39 vs #1/#6/#26/#13/#15/#17/#38 | code reading, compile + checkstyle at each changed commit, 467 tests at the tip, lab items 56-65 on df2570c3 |
| this session, whole-chain simulation | the 23 PRs in sequence | textual only: 76-79 conflicting files for any of 8 orders (2026-10-29); 65 for the order of section 2 on the post-sweep heads (2026-10-30) |

Not analyzed semantically: pairs with no file overlap (judged low risk). **Never run together on a cluster** (as of
2026-10-30; section 7's scenarios have run since then, see `PROGRESS.md` and `FINAL-SCENARIOS.md`):
everything except #13+#9 and #15+#30 (v1). In particular #25+#30 (the port), #13 on #25's batched class,
#11+#13, #17 vs the adjuster (D2), D6's scoped self-healing, #35 with anything, and #15 resuming any of
#1/#13/#17/#26/#35.
Section 7 lists these as the new lab scenarios.

---

## 6. Decisions (D1-D12 settled 2026-10-30, D13-D16 on 2026-11-03)

The maintainer decided D2 and D6 (in their words, below) and took the recommended default for D1, D3, D5 and D7-D11. D12
is settled, and D4 left with #20. **The order (D1) is confirmed, so implementation can start.**

| id | question | recommended / **decided** | other option |
|---|---|---|---|
| D1 | the order of section 2 | as written | reorder within a phase; the textual cost hardly changes |
| D2 | #17 manual `replication_throttle` update while #13's adjuster runs | **DECIDED (maintainer): the adjuster may override the operator's value, unless the operator turns it off with `admin?replication_throttle_adjustment=false`. From then on, the operator's throttle holds for the rest of the execution.** Implemented as (Integration PR#17 -> PR#13), in either order of the two requests | (was: pin on every manual update) |
| D3 | #15 x #30: persist `AppliedThrottles` and route recovery through it (port `27ffe712` onto #15 v2, L ~300 lines) | **port it**: it is the only L item that closes a dangling-throttle path, and a lab-tested draft exists | defer: live with a broker rate left behind after a crash once #30 retained throttles, or when a broker is down at the restart (pr15x30 s9-s11, pr15v2 s12) |
| D4 | ~~which test says "intra-broker goal"~~ | **gone with #20**: without #20 nothing checks goals against `intra.broker.goals`, and #3's `Goal#isIntraBrokerGoal()` is the only test (#16's I/O goal returns true, step 6) | -- |
| D5 | the I/O goal in `intra.broker.goals` silently enables I/O detection + self-healing (#26 x #16) | **docs + set `anomaly.detection.intra.broker.goals` / `self.healing.intra.broker.goals` explicitly in the production properties** (capacity + usage) | change the code default |
| D6 | which brokers an intra-broker self-healing touches, and how (#26 x #1) | **DECIDED (maintainer): only the violating brokers.** If the disks of brokers X and Y violate, the healing runs with `destination_broker_ids=X,Y` (#1's scope). Implemented in (Integration PR#26 -> PR#1). The scoped brokers heal in parallel (`SELF_HEALING_IS_REBALANCE_DISK_BROKER_BY_BROKER` stays `false`) | heal them one broker at a time as well (S, deferred) |
| D7 | split #9 into (PR#9) = upstream #2460 + (Integration PR#9 -> PR#13) = the wiring | **split** | one (PR#9) commit = fork #9's own commits |
| D8 | bound #25's strict `setThrottles` verification by a deadline | **defer**; accept that an unreachable broker parks an execution up to ~14 min and then ends clean | design it now (L) |
| D9 | verification of the adjuster's own rate updates (#13 on #25) | **strict** (`waitForBatchConfigs`) **with a small budget (5 retries)**, since the adjuster holds the helper lock | lenient, as #13 does today |
| D10 | #29's movement rate for partitions that grow but never catch up | **keep #29's definition and document the gap** (#13's escalation is what acts on those) | rate = decrease of (total - moved); changes the meaning of the metric |
| D11 | #11 x #13: carry a partition's escalated need over to its next step | **carry it over** (same partition), reset only the progress tracking | reset everything per step |
| D12 | ~~#34 is not CI-green~~ | **settled**: its CI passed (on `4ac11812`, before the sweep), so it is in. Its scenarios reuse `../pr4` tiers (11-16). Like every PR, confirm the post-sweep head is green before applying it | -- |
| D13 | bug 1: a disk rebalance that includes a broker with an offline logdir | **DECIDED (maintainer, 2026-11-03): in PR #1, "Fail it and don't quietly skip"**: refused before anything starts, naming the broker (step 5) | skip the broker with a warning |
| D14 | feature 3: MinTopicLeadersPerBrokerGoal's failing scenarios | **DECIDED (maintainer): a dedicated PR (#37), "working on minTopicLeaders goal failing scenarios rather than brokerSetAware goal, the latter is just a portion of the fix"**: the broker-set part is (Integration PR#37 -> PR#34) (step 10a) | fold it into #34 2026-11-04 (maintainer, after the lab and production runs): held topics must not make the goal VIOLATED, and brokers outside `destination_broker_ids` are held the same way -> fork c5c3bc90 (step 10a). |
| D15 | feature 4: one movement per logdir | **DECIDED (maintainer): its own PR (#38) after #11, linked to the same upstream issue as #9 (#2382)** (step 16a) | fold it into #9 or #11 |
| D16 | feature 2: queue a disk rebalance after a rebalance (the simpler mirror of #20) | **DECIDED (maintainer): OK** -> PR #39, phase G (step 24). Bugs 2 and 3 and feature 1 of BUGS-TO-FIX: "OK for now", not implemented. Follow-ups 2a-2e (section 4) wait for the maintainer | -- |

---

## 7. Tests and lab, per step

**Prerequisites.** Check `df` before starting: the worktree, its builds and the test runs need several GB. The implementation needs one worktree
`builds/cc-experiment-all` on branch `experiment-all` (`git worktree add -b`, never detached) plus its builds,
about 1-4 GB. Build
with Gradle 8.5 **online** (`--offline` fails on current main) and JDK 17, on a branch, never detached. Fork CI runs only on PR events, so pushing the branch alone gets no CI. A fork PR
`experiment-all -> main` would get CI on every push; whether to open one is the maintainer's call.

**Unit tests.** After every PR commit and every integration commit, run compile + checkstyle + the test classes
the commit touches, with `--max-workers=2`, one Gradle run at a time. **Run the tests and the lab in parallel**
(`PLAN.md`, 2026-10-30): while the tests of step N run, the lab can run the scenarios of step N-1's build, from a
separate jar copy so Gradle cannot replace it. Run the full `build` (all tests, checkstyle, SpotBugs) once at the
end of each phase (A-F, 6 runs), and `integrationTest` once at the end. Read the test reports before deleting any
`build/`.

**Lab.** Add one `experiment-all/cc.sh` cell `ea` that serves the worktree's build, and rerun each PR's scenarios
against it after that PR's step. **Do not remove or rewrite the PR-alone scenarios** (`PLAN.md`): each `prN/`
must still test its PR alone. Select `ea` without dropping their existing cells, for example by adding an `ea`
cell or an override, and put new integration scenarios in `experiment-all/`. Scenarios that execute on a shared cluster stay the
maintainer's to run. Say before changing the lab, and put START back at the end.

**Progress and CI.** As `PLAN.md` asks, report after every commit: what landed, test and lab results, timings,
and what comes next. If a PR's head CI is red, another session fixes it. Wait for it, and say so if the wait gets
long.

| phase | rerun | new integration scenarios |
|---|---|---|
| A | pr3, pr8, pr10, pr7, pr1, pr16 (mostly `rebalance_disk` dry runs) | I/O goal scoped by `destination_broker_ids` (16->1); `intra.broker.disk.io.balance.threshold` unset -> follows #7's threshold (16->7); disk balance stats over the requested brokers only (1->3) |
| B | pr4 1-10 + tiers 11-16, pr6 | #34 pinning on the tiered layout (`TopicPatternBrokerSetMappingPolicy`, `hot` -> 10G set): two plain rebalances keep `hot` on 10G, other topics move freely |
| C | pr25 (incl. its cluster-wide default and unreachable-broker scenarios), pr30, pr5, pr13 (v2 rounds), pr13x9 phases, pr11 | #25+#30: broker unreachable during clear -> retained and swept later, nothing left; #13 on the batched helper: per-broker rates survive every `setThrottles` batch; #11+#9 chained strategies; #11+#13: no spurious escalation on step 2 |
| D | pr2, pr26, pr17 | **D2:** with the adjuster on, `admin?replication_throttle=X` puts X on every broker and the next adjuster run may move it; then `replication_throttle_adjustment=false` puts X back and it holds to the end; `replication_throttle=null` while the adjuster is on returns 400. **D6:** make the disks of 2 of the 3 brokers violate, and with intra-broker detection and self-healing on, the healing execution only touches those 2 |
| E | pr24, pr29 | stop a disk rebalance mid-copy: moved-MB and the rate do not count rolled-back moves (29->2) |
| A (11-03) | pr1 11 (= `run.sh 56`, FINAL A13) | bug 1: `rebalance_disk` on a broker with an offline logdir is refused (500, names the broker and its dirs), nothing starts; the other brokers run with `destination_broker_ids` |
| B (11-03) | pr37 (base / pr / pin cells) | #37 held topics on `.*`, min 0 (`run.sh 62`/`63`, FINAL B5); (Int 37->34) pinned topic stays in its set (`run.sh 64`, FINAL B6) |
| B (11-04) | prdemote (cells ea / pr18isr / ea18) | #18: a disk with leaders that have 2 / 1 / 0 in-sync followers; `skip_urp_demotion=false` demotes the 1-follower ones to it, leaves the 0 one; (Int 18->6) `included_topics` / `excluded_topics` (item 12) |
| C (11-03) | pr38 1-2 | #38 off vs limit 1 (`run.sh 57`/`58`, FINAL C8) |
| F | pr15v2 1-12, pr15x30 1-12 (with D3) | kill -9 and resume: a broker-by-broker disk rebalance (15->1), an adjuster-throttled run with no default throttle (15->13), a run with a log-dir throttle (15->26), an execution where the operator turned the adjuster off and set a throttle (15->17, D2) |
| G (11-03) | pr39 1-6 | `run.sh 59` (one user task, two executions), `60` (stop drops the disk phase), `61` (nothing between brokers), `65` (broker by broker + `log_dir_throttle`); restart (Int 39->15) by hand (FINAL G1-G5) |

Then the final manual scenarios and the tar.gz, as `PLAN.md` describes.

---

## Appendix: PR #35, removed from the plan 2026-10-30

The maintainer took #35 out ("it has some bugs that I need to fix first"). Everything this file said about it is kept here,
unchanged, for when it comes back: it would go back after #17 (step 20), with (Integration PR#35 -> PR#1) and
(Integration PR#15 -> PR#35).

### Section 0 row

| fork | upstream | head | own diff base | commits | own diff | lab dir |
|---|---|---|---|---|---|---|
| #35 | — (issue 2475) | 6d8f856c | f63d19c3 | 1 | 11 files +1335 -7 | **none** (see section 7) |

### Order table row

| 20 | #35 defer movements until the destination disk can hold them | D | changes the same planner condition as #9/#11 and the same executor loops as #2/#26/#17/#30, so it goes after all of them and its commit carries every resolution; newest and not SUBMITTED, so last in its group (easiest to drop) |

### Skeleton lines

```text
  (PR#35) Defer replica movements until the destination disk can hold the replica [planner + executor loops with #9/#11/#30/#2/#26/#17]
    (Integration PR#35 -> PR#1)  fresh log-dir snapshot when broker-by-broker moves to the next broker
    (Integration PR#15 -> PR#35) charge adopted in-progress movements to the disk tracker
```

### Step 20 (PR#35) and (Integration PR#35 -> PR#1)

**20. (PR#35)**: defer a replica movement until each log dir it writes to can hold a full copy. Conflicts:
`ExecutionTaskManager` (with #9's budget parameter and #1's broker-by-broker filter), `ExecutionTaskPlanner`
(javadoc, the parameter, and the inter-broker loop condition, with #9 and #11), and `Executor` (with #30's
after-stop loop, #2's `try` in the intra loop, and #9/#13's helper methods). `ExecutorAdminUtils`,
`LoadMonitor` and the tests auto-merge. In PR commit, S-M, MUST:

- **The planner.** The signature becomes `getInterBrokerReplicaMovementTasks(budget, diskCapacityTracker)` in
  `ExecutionTaskManager` and the planner, and both passes of #9's round-robin get the tracker.
  - Condition order: `isExecutableProposal && budget.fits && !inProgress && !partitionsInvolved &&
    !hasRemainingPrecedingStep && tracker.fits`. **The tracker check goes last.** Its refusals drive
    WAIT_FOR_DELETIONS / RETAKE_SNAPSHOT / FAIL, the "Deferring the movement" INFO and the FAIL message. So they
    must only record tasks that are otherwise ready, and never, for example, a #11 step that is waiting for the
    step before it.
  - Call `tracker.reserve(task)` next to `budget.reserve(task)`.
- **The executor's inter-broker loop.**
  - Keep #30's condition, which keeps the loop going after a stop until the in-progress moves have drained.
  - While stopping, skip `locateNewReplicas`, `beginPlanning` and the planner:
    `tasksToExecute = stop ? emptyList() : getInterBrokerReplicaMovementTasks(replicationThrottleBudget(), diskCapacityTracker)`.
  - Keep `handleMovementsBlockedByDiskCapacity` before #17's `synchronized (throttleHelper)` block. Its
    RETAKE_SNAPSHOT sends blocking `describeLogDirs` / `describeConfigs`, and these must not run under the
    helper lock that #17's `admin` path takes.
- **The executor's intra-broker loop.** Keep #2's `try` and #26's `_logDirThrottleHelper.setThrottles`, and add
  #35's lines.
- **`ExecutionTaskManager`.** Keep #1's `retainAll(activeBroker)` before the planner call, which now takes the
  tracker, and keep #35's `brokersInvolvedInRemainingReplicaMovements`.
- Checked, nothing needed:
  - #35 x #13: deferred tasks are pending, so the adjuster never sees them.
  - #35 x #5: removal-only moves need no space, and they free it once the delete delay has passed.
  - #35 x #8: the tracker keys capacities by Kafka's log dirs, so disks that are only in the config are never
    looked up, and KIP-827's total bytes caps the single-log-dir fallback.
  - #35 x #26: the log-dir throttle only slows the copies down.
  - #35 x #2: a stop returns before any disk check, and #2's rollback deletes the future replica.
  - #35 x #9 / #11 beyond the condition: #9's idle-exception pass still runs once nothing fits, and a deferred
    step only delays its later steps.
  - #35 x #3 / #4 / #6 / #7 / #10 / #12 / #16 / #25 / #30 / #34: these are planning, config or throttle-helper
    changes, with no shared state.
- **(Integration PR#35 -> PR#1)**, S-M, SHOULD:
  - With `rebalance_disk_broker_by_broker=true`, the intra-phase snapshot is taken once, at the start of the
    phase. The last brokers are then checked against log-dir usage that may be hours old, because partition
    growth is not tracked between snapshots.
  - Fix: take a new snapshot (`newDiskCapacityTracker(INTRA_BROKER_REPLICA_ACTION)`) when #1's
    `activeBrokerForIntraBrokerMovements()` changes. Nothing is in progress at that point, and the previous
    broker's pending deletions are on another broker.
  - Doc, in #1's broker-by-broker section: with #35, a broker whose remaining moves can never fit fails the
    whole execution with #35's error, instead of holding up the brokers after it. Skipping that broker instead
    is deferred (section 4).
  - Move this item to section 4 if it grows.

### Step 23's #35 parts

- In PR commit (with #35): the inter loop's conflict is mechanical. Keep #35's
  `handleMovementsBlockedByDiskCapacity` block, then #15's mark -> checkpoint -> submit.
- **(Integration PR#15 -> PR#35)**, S, SHOULD: #15 adopts in-progress tasks (`adoptInProgressTasks`) before the
  phase loops. #35's tracker, built at the start of the phase, never charges them. Its snapshot counts only the
  bytes copied so far, so the rest of each adopted copy is invisible, and other moves can be admitted onto the
  same log dir. (#35's own note "a recovered execution needs nothing extra" misses this.)
  - Fix: right after `newDiskCapacityTracker(type)` at the start of a phase, `reserve` every in-progress task of
    that type. This over-charges the bytes already copied, which is safe and is corrected at the next retake,
    and it schedules the release of the replaced replicas.
  - Test: resume with one adopted move, then a second move to the same log dir that only fits without it is
    deferred.

### Deferred rows

| from | item | size | why deferred / what to live with |
|---|---|---|---|
| #35 x #1 | in broker-by-broker mode, skip a broker whose remaining moves can never fit, instead of failing the execution | M | today #35 fails the execution with a clear error. Without #35 that broker held up the rest anyway |
| #35 x #10 | two-way swaps (#10) between two nearly full disks: each copy needs the space that the other one frees, so neither starts and #35 fails the execution. A planner-side guard (swap only if one side fits a full copy on top of the current usage) would avoid it | M | rare: both disks must be close to full. Without #35 one of the disks filled up instead |
| #35 x #26 | an intra-broker self-healing that #35 fails (the case above) is retried with the same plan at every detection interval | S-M | noisy, not harmful |
| #35 x #24/#29 | report deferred movements (count, MB, reason) in `/state` and as a gauge. #29's `estimatedRemainingTimeMs` does not include the time deferred moves wait | S-M | #35 logs them (INFO once per partition) |

### Section 7's #35 scenarios

**#35 scenarios (new lab directory `experiment-all/s35/`, none exists).** The lab disks are large compared with
the data. But #35's tracker caps a log dir at min(KIP-827 total bytes, its capacity in the capacity file), so
lowering one log dir's capacity in the capacity file to just above its usage reproduces a nearly full disk
(as #35's `ExecutorTest` does with 1 MB). The pr20 S13 setup (1729 MB on a 1700 MB disk) is a starting point.

- (a) #35's own example as a `rebalance_disk`: moves both onto and off d2. The incoming move waits until the
  outgoing one has completed and `log.segment.delete.delay.ms` (60 s) has passed.
- (b) The same as an inter-broker rebalance, with
  `OneReplicaPerPartitionMovementStrategy,ThrottleAwareReplicaMovementStrategy` chained: no step is logged as
  deferred while it waits for the step before it.
- (c) A capacity that no order can satisfy: the execution fails with #35's error, and the completed moves stay.
- (d) `rebalance_disk_broker_by_broker=true` across 3 brokers: a fresh snapshot each time the active broker
  changes (35->1).

Changing the capacity file is an intrusive lab change: say so first, and put it back afterwards.
