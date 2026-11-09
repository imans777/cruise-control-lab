# experiment-all — implementation progress

Worktree `builds/cc-experiment-all`, branch `experiment-all`, base main `f63d19c3`. Pushed to fork
`imans777/cruise-control` branch `experiment-all`. Helper: `./ea.sh` (apply / build / test).

Session 2026-10-30: steps 1-20 (through #35), then a checkpoint.

Heads used (checked 2026-10-30 05:50 local; differs from INTEGRATION.md table where marked):

| step | PR | head | own base | CI at apply time |
|---|---|---|---|---|
| 1 | #3 | 8ac3a7d6 | f63d19c3 | green |
| 2 | #8 | 4ba28247 | f63d19c3 | green |
| 3 | #10 | 18ad0bc1 | f63d19c3 | green |
| 4 | #7 | 1bb154a9 | f63d19c3 | green |
| 5 | #1 | **924cefdd** (was fc8d06d7: +LOG field in ExecutionTaskManager) | f63d19c3 | test job queued at 05:50 |
| 6 | #16 | 69dd15a5 | #10 18ad0bc1 | green |
| 7 | #4 | f19262b3 | f63d19c3 | green |
| 8 | #6 | 427f8168 | f63d19c3 | green |
| 9 | #12 | babe44dd | f63d19c3 | green |
| 10 | #34 | 59b970b6 | f63d19c3 | green |
| 11 | #25 | **f82550c7** (rebased in the sweep after all; Admin rename already done) | f63d19c3 | green |
| 12 | #30 | 58f3300c | f63d19c3 | test job queued at 05:50 |
| 13 | #5 | 2dc9d31b | f63d19c3 | green |
| 14 | #13 | 3f886047 | f63d19c3 | green |
| 15 | #9 | 9c35f996 (split per D7) | #13 3f886047 | green |
| 16 | #11 | 881ff2ec | f63d19c3 | green |
| 17 | #2 | bb47dc91 | f63d19c3 | green |
| 18 | #26 | 4f924120 | f63d19c3 | green |
| 19 | #17 | 68533d38 | #26 4f924120 | green |
| 20 | #35 | 6d8f856c | f63d19c3 | green |

## Log

Times are local (+0330). Every commit below is pushed to the fork right after its tests passed.

### Phase A (disk planning) -- code done 06:58

| commit | what | conflicts / notes | tests |
|---|---|---|---|
| 76a30aa0 (PR#3) | clean | -- | 14 classes, 81 tests |
| ae325016 (PR#8) | 9 conflicts as predicted | + compile break git missed: #8's test used Disk#markDiskForRemoval() (package-private since #3) | 6 classes, 33 |
| 277997f8 (PR#10) | clean | AbstractKafkaSampleStoreTest kept as branch's (javadoc-only diff) | 4 classes, 13 |
| 95ade3b7 (PR#7) | goal + test conflicts | PR commit takes #7's inline threshold; overloads moved together (checkstyle) | 5 classes, 22 |
| c3acc418 (Int 7->3) | helper reads intra threshold, goal uses it again | new test fails without the fix (checked) | 9 classes, 36 |
| ede5dcfb (PR#1) | 5 conflicts, 3-way capacity goal per INTEGRATION | head 924cefdd (not fc8d06d7) | 10 classes, 73 |
| 5b5f8544 (Int 1->3) | GoalUtils#diskStatsBrokerIds; remove_disks passes its brokers as requested ids | summary says "of brokers [..]" | analyzer package: 28 classes, 808 |
| 6e5e8461 (PR#16) | 7 conflicts; #3's getGoals kept; #16's explicit-goals test adapted | | 9 classes, 72 |
| 997e720f (Int 16->7) | I/O threshold falls back to intra threshold | | 2 classes, 19 |
| c5296ee7 (Int 16->1) | I/O goal scoped | | 3 classes, 30 |
| 145963fc (Int 16->3) | isIntraBrokerGoal + ioRate block (L) + yaml/docs | SpotBugs JUA in a test fixed | 6 classes, 35 |

Lab (experiment-all/run.sh items; base cells untouched, pr cell -> frozen copy builds/cc-ea-lab):

| item | build | verdict |
|---|---|---|
| 1 #3 capture+verify | 5b5f8544 | 139 ok / 18 FAIL; #3 ALONE (item 9, cc-pr3) on the same verifier: 139 / 20, identical FAIL list but for 2 lab-pr30-slow-0 lines -> the verifier predates #3's later rounds; experiment-all == #3 alone |
| 2 #8 phantom disk | c3acc418 | PASS (d5 ignored + WARN, broker 1 at 40000 MB) |
| 3 #8 failed log dir not in config | c3acc418 | PASS (base 500 NPE, ea 200 d4 DEAD); b3/d4 restored |
| 4 #10 busy loop | 5b5f8544 | PASS (base 6002 ms, ea 1 ms, same plan) |
| 5 #10 one-way swap | 5b5f8544 | PASS (two-way swap moves b3/d3<->d4 129 MB, c1 cannot) |
| 6-8 #7 bands | c3acc418 | PASS (intra 1.4/disk 1.1 FIXED loose plan; intra 1.1/disk 1.4 VIOLATED strict; inter goal follows disk.balance.threshold) -- "PLANS DIFFER" vs old captures = cluster drift (lab-pr30-* scratch topics exist now) |
| 10 #1 scope | 5b5f8544 | INVALID run: pr1's dry run used whatever served (cc-pr3 from item 9); driver fixed, rerun in batch A3 |

Driver fixes: pr10/measure.py and pr3/run.sh accept cc-ea-lab as the PR side; start-cc.sh EA_REPO/EA_REPLACES override.

- 05:56 step 1 (PR#3) 76a30aa0: clean. 14 test classes, 81 tests green (1m01s). Pushed.
- 06:10 step 2 (PR#8) ae325016: 9 conflicts as predicted + 1 compile break git missed (#8's test called
  Disk#markDiskForRemoval(), package-private since #3 -> ClusterModel#markDiskForRemoval). 6 classes, 33 tests green. Pushed.

Phase A lab batch A3 (145963fc): sA a scoped half PASS (8/8: only broker 2 changes, "of brokers [2]" usage + I/O
lines, numAliveDisks 4, ioRate in JSON, I/O goal stats disk-level only), unscoped half refused (servlet capacity 5,
overlay fixed to max.active.user.tasks=30, rerun pending); sA b PASS (I/O band follows intra threshold); item 10
#1 scope PASS (4/4 scopes exact); item 11 #1 validation PASS.
Phase A full build (145963fc, 34m41s): 1221 tests, 1 failure = TestContainers could not start apache/kafka:4.3.2
(ExecutorTest); ExecutorTest rerun alone 14/14 green. Checkstyle + SpotBugs green.

### Phases B-D (resolved in a scratch staging worktree while the phase A build ran, then moved over)

Staged commits compiled together, 7 fixes folded into their commits by one autosquash rebase (nothing was pushed
before): #26's Executor overload lost logDirThrottle; #30's/#26's test calls; ParameterNumber 18 in
Executor#executeProposals (suppressed for executor/Executor.java only); a getter between constructors (D6);
parameter assignment (26->7); duplicate import (#6).

| phase | commits | tests |
|---|---|---|
| B (#4 #6 #12 #34 + 12->7, 34->6) | ae77b8a2..71edfee7 | 8 classes, 109 tests green; pushed |
| C (#25 #30[L port] #5 #13[M port] 13->30 #9 9->13 #11 11->9 11->13) | 084bd606..477876bf | 11 classes, 134 tests green (7m39s); pushed |
| D1 (#2 #26 26->1[D6] 26->7 26->3 26->16 #17[M port, 17->30 folded in] 17->5 17->9 17->13[D2]) | ..c33cffbd | 17 classes, 183 tests: 1 timing flake (ExecutorTest slow-movement test at its 150 s deadline under load); ExecutorTest rerun as a class 19/19 green; pushed |
| D2 (#35 + 35->1) | e13ba29d, eb3b0d55 | 2 test-merge fixes folded in (duplicate readyBrokers helper, logDirThrottle arg); 6 classes, 59 tests green; pushed |

Deviations from INTEGRATION.md (to tell the maintainer):
- (Integration PR#17 -> PR#30) folded into (PR#17): the port of removeThrottleRate onto #30's removeThrottles is
  what narrows the exceptions, so the catch had to change in the same commit to compile.
- (Integration PR#26 -> PR#16): goal-violation multiplier only, no low-utilization leniency for the I/O goal (an
  absolute KB/s estimate has no utilization to compare with disk.low.utilization.threshold); #26's body asks for
  the multiplier only.
- Planner tests: one `null` budget argument cast after #35 added a same-arity overload.

CHECKPOINT (steps 1-20) pushed: fork experiment-all = eb3b0d55, 39 commits (20 PR + 19 integration) on main f63d19c3.
Lab copies: builds/cc-ea-lab = eb3b0d55 (tip), builds/cc-ea-lab-pre35 = c33cffbd (before #35: #35's disk check refuses
every move on the JBOD lab, see ../pr35/README.md). Checkpoint lab batch: experiment-all/runs/batch-CKPT.log
(items 12-24 + sA a); full build of the tip: logs/ckpt-full-build-eb3b0d55.log.


### Checkpoint lab results (batch-CKPT.log 07:55-09:00, batch-CKPT2.log from 09:00)

| item | build | verdict |
|---|---|---|
| sA a (16->1, 1->3, 16->3) | eb3b0d55 | PASS 11/11: scoped half (only broker 2, "of brokers [2]" usage + I/O lines, numAliveDisks 4) and the unscoped half (numAliveDisks 12, both summary lines, ioRate, I/O goal stats disk-level only) |
| 12 #4 /proposals dest=3 | c33cffbd | PASS: base swaps lab-pr4-a/b onto 1 and 2 (2 strays, 779 MB) x3; experiment-all tries no swap, 0 proposals x3 |
| 13 #4 CONTROL rebalance_disk + dest=3 | c33cffbd | 0 replica moves on both sides (control holds). Proposals differ, by design: base 7 log-dir moves on brokers 1-3 (base ignores destination_broker_ids for disks), experiment-all 0 (#1 scopes the disk plan to broker 3, which has nothing to gain) |
| 18 #13 adjuster OFF mid-execution | c33cffbd | PASS: first adjuster change at 32 s (b1 L 500K->10.5M, b3 F 500K->10.5M), switch-off, next round re-applied the frozen per-broker rates (b2 kept 500K), no adjuster line after the switch-off, nothing left behind |
| 19 #2 stop mid-copy | c33cffbd | PASS: stop at 33.6 s, idle 7.1 s later, 6 in-flight copies cancelled, futures left 0, placement delta 0 |
| 24 #35 defer-until-deleted (mini) | eb3b0d55 | PASS: m1-0 deferred ("needs 60 MB on d1 of broker 3, which has 43 MB free"), started once B-0's old replica was deleted; d1 peak 207 of 250 MB; execution succeeded in 30 s |
| 20 #26 detection | c33cffbd | PASS: one INTRA_BROKER_GOAL_VIOLATION (IntraBrokerDiskUsageDistributionGoal fixable), IGNORED with self-healing off, nothing executed |
| 21 #26 self-healing | c33cffbd | PASS: detected, FIX_STARTED, 8 log-dir moves at default.log.dir.throttle 5 MB/s (79/79 samples), executor idle at 493 s, throttle removed afterwards (the driver's "after" sample is taken before the removal; ./throttle.sh shows none). "Brokers to heal: [1, 2, 3]": pr26's layout skews all three, so D6's narrowing needs sD6.sh |
| 22 #17 raise replication throttle | c33cffbd | INVALID: pr17/watch.py crashed (KeyError ExecutorState) at 25 s, before the raise: /state answered 202 "in progress" -> found the lock bug below; rerun in batch 3 |

#### /state blocked behind the throttle helpers (found by item 22, fixed as e3ab6367)

`/state?substates=executor` answered 202 after 10 s (webserver.request.maxBlockTimeMs) 5 times today, all on experiment-all
(4 in item 18, 1 in item 22), 0 times since 2026-10-25 on the PRs alone (request log). Cause: #17's `Executor#state()` reads
`ReplicationThrottleHelper#throttleRate()` and `LogDirThrottleHelper#appliedThrottleByBroker()`, both synchronized, while
setThrottles / clearThrottles / updateThrottleRates hold the same lock through describe + alter + verify (#25's batched
verify retries at 5 s, 10 s, ...; #13's update budget is 5 retries, ~2 min). Fix: the two getters no longer lock (volatile
rate, concurrent map); writes stay under the lock. New tests hold the helper's monitor from another thread and read:
TimeoutException without the fix (checked), green with it; ReplicationThrottleHelperTest + LogDirThrottleHelperTest 40/40,
checkstyle + SpotBugs green (10m11s). Commit `(Integration PR#17 -> PR#25) ...` e3ab6367 at the tip, pushed (fork
experiment-all = e3ab6367). Also moved clearAllThrottles' javadoc back onto it (#17 had left it above another method).
Same bug exists in PR #17 alone (fork branch): to tell the maintainer.
Lab copy for the remaining executions: builds/cc-ea-lab-pre35fix = c33cffbd + this fix (local branch lab/ea-pre35fix,
not pushed), selected with EA_PRE35=... in run.sh / sD6.sh.

Lab hygiene notes: reruns write the PR drivers' "pr" result files, so the PR-alone results of #2 (pr2/runs/s1-...-pr.json),
#7, #8, #10 were overwritten by experiment-all runs; #6/#17/#26/#30 saved first to experiment-all/pr-alone-results-2026-10-30/.
An accidental `./topics.sh --list` (no such flag: it ran the default create + pin + pre-fill) was killed during the pre-fill
of `big` at ~09:22; no other effect.
| 23 #17 raise log-dir throttle | c33cffbd | raise PASS (2 -> 20 MB/s on all three brokers, HTTP 200 at 51 s, request blocked 1.1 s). The execution then hung at 5/6 for 28 min: big-1's move on broker 1 parked as a future replica (Kafka 3.7.2 JBOD, known), not CC. The next CC restart (sD2) shut down cleanly: stopped the execution, the parked future cleared (#2's rollback), log-dir throttle restored (#26) -- nothing left |
| sD2 D2 (Int 17->13) | c33cffbd | PASS 6/6: X=1 MB/s on every broker over the adjuster's rates; null with the adjuster on -> 400 "turn ... off first"; the adjuster moved X after 71 s (allowed); switch-off put X back and it held 150 s with no adjuster change; still off after the stop (turned back on at the end) |
| 22 rerun #17 raise replication throttle | ba36fe64 (pre35fix) | PASS: 6 -> 32 MB/s on all brokers at 46 s (the admin request waited 18.6 s for the batch in flight: expected, it takes the lock), nothing left after; the watcher polled /state every 5 s and got no 202 (request log: 0 new; the 6th 202 of the day was sD2's on c33cffbd) |
| 16 #30 on #25: operator's cluster DEFAULT during the clear | ba36fe64 | PASS on substance: experiment-all's clear began 10:31:31 and the execution succeeded 20 s later, CC's 16 MB/s per-broker rates removed, the operator's 2 MB/s default and their 99:2 replica entry kept; base hung 160 s+ in waitForConfigs until the default was removed. The driver's race marker timed out on experiment-all only: #25 logs "from 3 brokers in the cluster", the driver waited for "from brokers in the cluster" -- pr30/run.sh patterns widened (4 places), rerun queued |
| 17 #30 on #25: kafka3 down mid-clear | ba36fe64 | PASS: experiment-all failed the clear at broker 3 only, WARN "Retaining the replication throttles of brokers [3]", brokers 1-2 clean, operator's 99:2 kept, sweeper polled (12 listPartitionReassignments / 60 s), "Removing leftover ... from brokers [3]" on return, end clean. Base leaked b3=1 MB/s + lab-pr30-slow replicas (cleaned by pr6 cleanup's reset_lab) |
| 14 #6 included_topics regex | ba36fe64 | PASS 11/11: each included_topics=P gives the same excluded set and moves as excluded_topics=^(?!(P)$).* (full match, case-sensitive, (?i), alternation, classes, `.*` -> 0 excluded incl. the `__.*` default), same as base's workaround |
| 15 #6 rebalance_disk + included_topics | ba36fe64 | PASS: unrestricted 6 log-dir moves (3350 MB); hot -> 0; big -> the same 6; __consumer_offsets -> 2 = a two-way swap of __consumer_offsets-0/-1 between d3 and d4 on broker 1 (#10's swap; base's workaround 0, and 5.0 s vs 0.0 s: #10's busy-loop fix). Only included topics move |
| sD6 D6 (Int 26->1) | ba36fe64 | PASS 4/4 (2nd run; the 1st ran the prep fine but my script read plans without verbose=true and died on errexit): START, rebalance_disk dest=3 evened out broker 3 (b3 d1 1667 -> 548 MB); unscoped plan touches brokers 1 2 only; selfheal cell detected after 160 s "Brokers to heal: [1, 2]"; the healing ran 4 log-dir moves (b1=2, b2=2, none on b3) at 5 MB/s, 254 s, log-dir throttle removed after |
| 16 rerun (widened patterns) | ba36fe64 | PASS: race marked at the clear's start (11:33:47), executor idle 10 s later, CC's rates gone, operator's 2 MB/s default and 99:2 kept |
| 18 rerun (/state fix under the adjuster) | ba36fe64 | PASS as before (frozen per-broker rates re-applied after the switch-off, nothing left) and 0 KeyError / 0 new 202 (c33cffbd: 4 in the same scenario) |

ExecutorTest alone on the tip e3ab6367 with the lab quiet: 20/20 green (4m58s) -- the earlier failure was the timing flake
under lab load, as suspected.

Lab left at START (./pr30/run.sh reset + ./pr4/run.sh cleanup: only big/hot/idle + internal topics, no throttles of any
kind, no futures, designed placement and leaders; load containers running), mini cluster down, :9090 = builds/cc-ea-lab
@ e3ab6367 (tip) with pr16's overlay (I/O goal in intra.broker.goals), model warm and agreeing with the cluster. The tip
refuses every move on this lab (#35): executions use EA_PRE35=builds/cc-ea-lab-pre35fix.

## Rewrite 2026-10-30 afternoon (maintainer: #35 out, #30's new head, #17's /state bug into #17)

Why it was needed: The maintainer's `rebalance?rebalance_disk=true&verbose=true&log_dir_throttle=2000&destination_broker_ids=1&dryrun=false`
on :9090 (old tip e3ab6367, with #35) answered 200 with the plan, then `/state` showed NO_TASK_IN_PROGRESS. CC's log:
the execution started and failed 35 ms later in #35's `handleMovementsBlockedByDiskCapacity` -- all 7 moves deferred,
"needs 63 MB on log dir /var/lib/kafka/d4 of broker 1, which has 0 MB free of 10000 MB" (the shared-volume problem
of ../pr35/README.md: used = max(replicas, total - usable) vs capacity = min(total, 10000 MB)); `user_tasks`
shows both executions (15:58:58, 16:16:10) CompletedWithError. The rebalance response is sent once the plan is
computed, so the failure is visible only in user_tasks and the log. Unit tests could not see it (they mock capacities).

What changed (backup of the old tip: local branch `backup/experiment-all-2026-10-30-e3ab6367`):
- (PR#35) and (Integration PR#35 -> PR#1) dropped (maintainer: #35 has bugs to fix first; it comes back in its slot).
- (PR#30) = fork #30 head **7c7cfb3b** (4th commit: the leftover-throttle ExecutorTest raises the slow movement's rate,
  Kafka 4.3.2 copies nothing at 1 B/s); test-only, applied as a fixup; delta == 58f3300c..7c7cfb3b exactly.
- The /state lock bug is #17's own (#17 added the synchronized getters and their call from Executor#state(); #26 alone
  has neither): fixed on fork PR #17 as its 5th commit **fb0cffa3** (red: both new tests TimeoutException without the
  fix; green: ReplicationThrottleHelperTest + LogDirThrottleHelperTest + ExecutorTest 46/46, checkstyle + SpotBugs,
  12.5 min; pushed ff; PR body updated: What, evidence item 6, the #25 integration note). In experiment-all the old tip
  commit e3ab6367 folded into (PR#17) (same main-code delta), messages of (PR#30) and (PR#17) record the new heads.
- 37 commits (17 PR + 20 integration). The 18 commits before (PR#30) keep their SHAs; every later commit differs from
  its old twin only by #30's test delta (and from (PR#17) on, the fix). New tip **ba69feed** == builds/cc-ea-lab-pre35fix
  (ba36fe64, where the checkpoint executions ran) + #30's 4th commit, byte for byte.
- Lab drivers: run.sh / sD2.sh / sD6.sh default to the tip copy again (EA_PRE35 still overrides); run.sh names logs
  after the copy that served (no more overwrites across builds); item 24 refuses to run on a copy without #35 (EA_35).

Tests after the rewrite (logs/rewrite-*.log; one Gradle at a time, lab batch alongside):

| commit | what ran | result |
|---|---|---|
| 86c17544 (PR#30) alone | ReplicationThrottleHelperTest + ExecutorTest (incl. #30's updated leftover-throttle test, 48 s) + checkstyle | 32/32 green, 6m |
| 28ea4ae2 (PR#17) alone | ReplicationThrottleHelperTest + LogDirThrottleHelperTest + ExecutorTest + checkstyle + SpotBugs | 57/57 green, 13.5m |
| ba69feed tip | full `gradle build`: all 3 modules' tests + checkstyle + SpotBugs | BUILD SUCCESSFUL 24m42s; cruise-control 1371 tests, 0 failures, 1 skipped (upstream's @Ignore'd testUserTaskParameters) |

Pushed: fork experiment-all e3ab6367 -> **ba69feed** (forced, lease on e3ab6367) after the two amended commits were green.

Lab on the tip ba69feed (runs/batch-REWRITE.log; builds/cc-ea-lab executes on this lab again):

| item | verdict |
|---|---|
| 23 #17 raise log-dir throttle (the shape of the maintainer's request) | PASS: rebalance_disk + log_dir_throttle=2 MB/s EXECUTED (6 tasks, 3357 MB), /state INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS in all 17 samples, admin raise to 20 MB/s on b1-b3 at 47 s (request blocked 1.2 s), succeeded at 109 s, config restored |
| 22 #17 raise replication throttle | PASS: 6 -> 32 MB/s on b1-b3 (admin request 10.1 s: it waits for the batch in flight), nothing left; 28 /state samples, 0 new 202 |
| 16 #30 operator DEFAULT during the clear | PASS: idle 21 s after the clear began, CC's rates gone, operator's 2 MB/s default + 99:2 kept; base stuck 160 s in clearThrottles |
| 17 #30 kafka3 down mid-clear | PASS: clear failed at broker 3 only, WARN "Retaining the replication throttles of brokers [3]", swept on return ("Removing leftover ... from brokers [3]"), end clean but for the operator's 99:2; base leaked b3=1 MB/s + throttled replicas (gone before item 18 started) |
| 18 #13 adjuster OFF mid-execution | PASS: adjuster moved b1 L / b3 F 500K -> 10.5M, switch-off, every later batch re-applied the frozen per-broker rates, no adjuster change after the disable, nothing left after the stop |
| D4b the maintainer's request as a dry run | HTTP 200, 7 log-dir moves, broker 1 only (the plan those executions had; now it executes) |

/state 202s over the whole batch: 0 new (6 in total, all from the morning, before the fix).

Lab left at START (./pr30/run.sh reset + ./pr4/run.sh cleanup: only big/hot/idle + internal topics, no throttles of any
kind incl. cluster default, no throttled replicas, no futures, designed placement/order/leaders; load containers running).
:9090 = builds/cc-ea-lab @ ba69feed (tip) with pr16's overlay, warm (23/23 valid), model agrees with the cluster. It
executes on this lab. builds/cc-ea-lab-pre35 and -pre35fix are obsolete (kept, nothing uses them by default).

## Steps 21-23 (maintainer, 2026-10-30 evening: "Remove PR#35 from the plan, and continue the work to the end")

#35 removed from the plan: PLAN.md order (22 PR commits + 28 integration commits), INTEGRATION.md (its step, notes,
deferred rows and scenarios moved to an appendix, unchanged), FINAL-SCENARIOS.md (D7/D8 dropped), run.sh (item 24 reused).
Heads checked, CI green: #24 d5d41092, #29 27d7f861, #15 **c58771eb** (newer than the table's cdf5c1ba: the adopted-intra fix).
Steps 22-23 were resolved in a staging worktree (builds/cc-ea-stage, branch stage/ea-e) while Gradle ran on the main one.

| commit | what | tests |
|---|---|---|
| bdfcff62 (PR#24) | clean | step 21: AnomalyDetectorStateTest, AnomalyDetectorManagerTest, ExecutionTaskTrackerTest, AbstractKafkaSampleStoreTest + checkstyle + SpotBugs: 19/19, 58 s; pushed |
| e5326827 (Int 24->26) | Sensors.md rows for intra_broker_goal_violation (registration is automatic, AnomalyDetectorStateTest covers it) | (same run) |
| bf5823b6 (PR#29) | 6 conflict files as predicted + the startTime compile break; ExecutorAdminUtilsTest merged into one class; #29's 3 Sensors.md rows folded into #24's | 6 classes, 31/31 + checkstyle + SpotBugs, 57 s; pushed |
| 9edfa038 (Int 29->24) | remaining-time note -> estimatedRemainingTimeMs | docs |
| fb45c65e (Int 29->2) | only COMPLETED tasks mark their unmetered rest; MB/s from completed + in-progress data | new test red first (expected 3 but was 10), then 15/15 |
| 374a4d1e (Int 29->13) | D10 documented on partition.movement.progress.tracking.enabled | docs |

Phase E full build (374a4d1e): BUILD SUCCESSFUL 26m42s, 1395 tests, 0 failures, 1 skipped. Pushed (fork = 374a4d1e).

Phase E lab (runs/batch-E.log, batch-E2.log; experiment-all/sE.sh new):
- sE 1 (24->26): PASS -- all 21 per-anomaly-type self-healing sensors live and documented, incl. the 3 intra_broker_goal_violation ones;
  Sensors.md vs live: 121 = 121, nothing missing either way.
- sE 2 (29->2): PASS -- pr2's stop at 100 MB copied, 2238 MB execution, 4 moves in flight (~392 MB copied) rolled back:
  partition-data-movement-rate-MB stayed at 98 MB (what the progress check had metered), not +2238; completed-MB 0. (The
  script died on errexit at `wait` for its killed sampler after collecting everything; verdicts computed from its samples; fixed.)
- item 24 (#24 MBean inventory): PASS. item 25 (#24 gauges, throttled rebalance): PASS 4/4 checks, 222 samples (needed pr29's
  hot:3 idle:2 displacement as prep: #24's own hot:3 stays inside ReplicaDistributionGoal's band on this layout).
- item 27 (#24 intra gauges vs -future dirs): ran (see runs/27-*.log).
- items 28-31 (#29) first run: the cell switch exited 1 (pr29/cc.sh ends with a grep that may match nothing) and run.sh's
  errexit killed them before the driver -- run.sh fixed (a cell script's status is not a verdict), rerun in batch E2.
- item 26: INVALID -- my own mistake: testing final.sh with an id ran item 4 (pr10) concurrently, which restarted :9090 on
  pr10's base cell under item 26's watcher. Rerun queued.
- item 28 (#29 in-flight progress, disk rebalance at 2 MB/s x 6): moved 0 -> 747 -> 1590 -> 2414 -> 3238 / 3357 MB, rate ~13 MB/s,
  eta 306 -> 120 -> 77 -> 9 s, per-task moved MB tracks the -future dirs; no spurious slow-task alert. PASS.
- item 29 (#29 stuck alert, stuck overlay): "Slow tasks are detected ... moved_data:0/543 MB data_movement_rate:0.000 MB/s"
  ~10 s after the stalled move started (task.execution.alerting.threshold.ms=10 s). PASS.

### Step 23 (PR #15) -- staging, then fast-forwarded

| commit | what |
|---|---|
| 393f0d02 (PR#15) | c58771eb squashed; 7 conflict files (27 hunks) as predicted: #15's own-rate mode + clearThrottlesForProposals on the batched helper (its per-entity methods and isEntityLevelConfig dropped), state() with #17's throttles + #15's recovery, ExecutorState copy constructor carrying both, #15's adoption / checkpoint / per-type checks inside the branch's loops (#2's stop summary kept over main's quirk). Compile breaks git missed: ExecutionProposal#partitionSize twice (#11 + #15), #15's ExecutorState factory and its tests without #17's / #26's new arguments, #15's test using the deleted waitForConfigs. |
| 55c367e6 (Int 15->30, D3) | 27ffe712 ported onto v2: #30's record persisted as `<state file>.throttles` (v2's fsync + atomic rename shared), loaded at startup; both recovery cleanups record the interrupted execution's throttles in their OWN record, sweep it with #15's own-rate helper (clearLeftoverThrottles: unavailable brokers skipped), and hand what is left to #30's persisted record ("retained" in keptThrottles). Differs from the draft on purpose: value-matched removal kept (v2's rule), unrelated retained throttles never judged by the interrupted execution's rate. |
| b23c06bc (Int 15->5) | hasDataMovement filter moved into clearThrottlesForProposals; the recovery records hold data-movement proposals only |
| de9fb489 (Int 15->13) | persisted replicationThrottleAdjusted; such an execution is cleaned up even without a persisted throttle, without value matching (D2: the adjuster overrides an operator anyway), and its resume does not compare per-broker rates |
| 3778ae31 (Int 15->17, D2) | runtime throttle changes/removals persisted at once (forced checkpoint); the adjuster switch during an execution persisted (replicationThrottleAdjustmentDisabled, sticky adjusted flag); a resume switches the adjustment off again |
| 179a730e (Int 15->26) | logDirThrottle persisted (+ runtime changes) and used by a resume; #26's originals + applied values persisted in the .throttles file (checkpoints, end of execution, sweeps); recovered ones restored only if the broker still carries the applied value; restored before a resumed execution re-throttles |
| 7fe243d8 (Int 15->1) | intraBrokerMovementsBrokerByBroker persisted and passed on by a resume |

(Integration PR#15 -> PR#35) is not applicable (#35 is out of the plan).
Javadoc of the new persisted fields: generated, then wrapped per commit (each of the 7 commits passes checkstyle on its own).
Tests: compile + checkstyle + SpotBugs clean; ExecutorRecoveryTest, ExecutionRecoveryUtilsTest, persistence.*, ReplicationThrottleHelperTest,
LogDirThrottleHelperTest, ExecutionTaskManagerTest, ExecutionTaskTrackerTest, ExecutorTest, KafkaCruiseControlTest, ExecutorAdminUtilsTest:
12 classes, 146/146, 19 min. New tests: testThrottlesRetainedBeforeRestartAreRemoved, testRecoveryRetainsThrottledRateOfUnavailableBroker,
testRetainedThrottlesOutliveTheExecutionState, testRetainedThrottlesRoundTrip, testClearThrottlesForProposalsLeavesRemovalOnlyMovementsAlone,
testRecoveryRemovesThrottlesSetByTheConcurrencyAdjuster, testRuntimeThrottleChangesArePersisted, testResumeDisablesReplicationThrottleAdjustmentAgain,
testLogDirThrottlesRetainedBeforeRestartAreRestored, testRetainedLogDirThrottlesRoundTrip, testResumeKeepsBrokerByBrokerIntraBrokerMovements.
Pushed: fork experiment-all = **7fe243d8** (50 commits: 22 PR + 28 integration).

Final full build + integrationTest (7fe243d8, logs/final-full-build-7fe243d8.log): BUILD SUCCESSFUL 46m51s; cruise-control 1460 tests,
0 failures, 1 skipped (upstream's @Ignore'd testUserTaskParameters); integrationTest 8 tests in 4 classes, 0 failures; checkstyle +
SpotBugs on all three modules.

Release tar (experiment-all/release.sh): dist/cruise-control-3.1.0-experiment-all-20261030.tar.gz, 81 MB, 966 files, from a fresh
worktree (builds/cc-ea-release) at 7fe243d8 built with `jar copyDependantLibs`: every tracked file + the module jars + 91 dependant
libs under cruise-control-3.1.0-experiment-all-20261030/; no .git/logs/fileStore state/lab; cruise-control.jar has #15/#29/#16/#9/#34's
classes and not #35's DiskCapacityTracker.

Phase E reruns (runs/batch-E2.log, 374a4d1e): 25 PASS (4/4 gauge checks, 222 samples); 28 PASS (moved/rate/eta, -future dirs);
29 PASS (stuck alert ~10 s); 30 inter-broker path at 1 MB/s: progress, rate, eta and a slow-task alert -- the `hot` partitions are
written near the throttle, so the first took ~870 s to catch up (the D10 gap now documented), no regression; 31 PASS (both metrics
exported over JMX). Item 26 rerun on 7fe243d8 (batch F): PASS on substance (2nd POST refused, stop_ongoing_execution 202, stop 200;
the sum/start FAIL lines are expected for S4's two executions, per pr24/README).

Phase F lab (runs/batch-F.log, final tip 7fe243d8 in builds/cc-ea-lab-f; experiment-all/sF.sh new):
- sF 1 (15->26) PASS 4/4: disk rebalance at log_dir_throttle 5 MB/s, kill -9 mid-move; the .throttles file held logDirThrottles
  for b1-b3 (applied 5242880, no original); after the restart "Restoring the log dir throttles of brokers [1, 2, 3]" and no broker
  keeps the rate; the file is gone.
- sF 2 (15->13) PASS 3/3: no replication_throttle, adjuster on (per-broker rates ~154/74 MB/s); kill -9 mid-move; recovered in 20 s;
  no broker rate and no throttled replica left (the operator's 99:2 marker stays).
- item 32 (pr15v2 1, control): nothing dangling; the driver read experiment-all's v2 state file mid-execution.
- items 33-36, 38 (pr15v2 2-5, 7) on 7fe243d8: nothing dangling (2: RECOVERING_INTERRUPTED_EXECUTION, cleaned up after 145 s; 3: RESUMED,
  1 completed + 1 adopted -- "Monitoring 1 adopted inter-broker partition movements"; 4: SIGTERM, re-run; 5: diverged -> not resumed,
  CLEANED_UP; 7: an operator's cluster-wide default at recovery, no wedge).
- **item 37 (pr15v2 6) FOUND A BUG in my 15->26 / 15->17 commits:** an operator's 10 MB/s on broker 1, set while CC was down, was kept by
  #15's value-matched cleanup ("Keeping the throttled rate broker 1 ... not the throttle of the interrupted execution") -- and then
  removed anyway. Cause: 15->26 made every checkpoint write the .throttles document, and during an execution #30's shared record also
  holds the throttles that execution is using; after the kill they were loaded back as "retained", and the leftover sweeper (no value
  matching, by #26/#30 design) removed broker 1's rate. 15->17's persist after a runtime removal had the same flaw. Fix (folded into
  those commits): checkpoints refresh only #26's log-dir part; the replication part is a snapshot taken when no execution owns the
  record (after sweeps, at the end of an execution, at a recovery hand-over); the runtime-removal persist is gone. Regression check
  in ExecutorRecoveryTest#testRuntimeThrottleChangesArePersisted: red with the bug put back (1 failure), green with the fix.
  Batch F stopped after item 38; the rest (37 again, 39-55, sF again, 16/17/22/23) runs on the fixed build.
- Fixed tip pushed: fork experiment-all = **218dc09f** (forced, lease on 7fe243d8; old tip kept locally as
  backup/experiment-all-2026-10-30-7fe243d8). Step-23 suite on it: 12 classes, 146/146 + checkstyle + SpotBugs (24 min).
  Both lab copies refreshed to 218dc09f; batch F2 continues phase F on it.
- Batch F2's item 37 is INVALID: :9090 was still the JVM batch F had started (20:37) from the old jar, and pr15v2's `need` does not
  restart a cell that already serves, so the execution ran on the old build (the kill -9's restart then loaded the old process's
  .throttles). Queued again as batch F3, from a freshly stopped CC with no state files.
- Final full build + integrationTest on the fixed tip 218dc09f (logs/final-full-build-218dc09f.log): BUILD SUCCESSFUL 48m25s;
  cruise-control 1460 tests, 0 failures, 1 skipped; integrationTest green; checkstyle + SpotBugs on all modules.
- Release tar rebuilt from 218dc09f: dist/cruise-control-3.1.0-experiment-all-20261030.tar.gz, 80 MB, 966 files,
  sha256 76e4d2111a887423157df71d748e7ef04be81ef7030f70821c004b5403f0dec4 (has the fix's class).
- Batch F2 on 218dc09f so far: sF 1 PASS 4/4 again; sF 2 INVALID (the adjuster at its headroom finished the move in ~1 s, before
  the kill -- the va cell now caps it at 2 MB/s, rerun in batch F3); items 39-42 (pr15v2 8-11) nothing dangling.
- Batches F2-F4 on the fixed tip 218dc09f (runs/batch-F2.log, batch-F3.log, batch-F4.log):
  - item 37 (pr15v2 6) from a fresh CC: PASS -- the operator's 10 MB/s on broker 1 kept by the cleanup and still there afterwards
    (no second sweep): the bug is fixed end to end. sF 2 rerun (adjuster capped at 2 MB/s): PASS 3/3, killed mid-move, recovered in
    80 s, nothing left. sF 1: PASS 4/4.
  - items 39-43 (pr15v2 8-12): nothing dangling; 43 = D3 with kafka3 down at the restart: broker 3 retained ("retained -- removed once
    it is available" in keptThrottles), swept on kafka3's return (#15 alone: "KNOWN LIMIT").
  - items 44-55 (pr15x30 1-12, experiment-all as the wired cell; prkit's cc_start now checks the swapped build): all nothing dangling,
    incl. 52-54 (the s9-s11 cases #15 + #30 as-is left dangling: broker 3's throttles carried in .throttles across kill -9 / a graceful
    restart, swept on return) and 55 (a writer fighting broker 1's rate: the own-rate cleanup kept the writer's 4 MB/s at once instead
    of fighting it for ~14 min).
  - items 16, 17 (#30) and 22, 23 (#17) again on the final tip: PASS, same numbers as at the checkpoint.

Lab left at START (2026-10-31 00:15): only big/hot/idle + internal topics, no throttles (rates, defaults, replicas), no futures, no
reassignments, designed placement and leaders, load containers running; no state files in the lab copies. :9090 = builds/cc-ea-lab @
218dc09f (final tip) with pr16's overlay, warm (23/23), model agrees with the cluster. Both lab copies are on 218dc09f.

New for the UI session: experiment-all/NEW-CONFIGS-AND-APIS.md (every new config with the lab's recommendation; every new request
parameter, response field, state, anomaly type, goal/strategy/policy name).

## 2026-10-31: per-broker replication throttles in /state (#13's `ongoingReplicationThrottleByBroker`)

Why: `/state` only reported #17's `ongoingReplicationThrottle`, the helper's base rate, which the adjuster never moves (an
adjuster-only execution even shows `concurrency.adjuster.max.replication.throttle`, 1 GiB/s). The constraints: data already in
memory, no new Kafka request, one PR (#13).

- Field: `ongoingReplicationThrottleByBroker` = broker id -> `{"leader": B/s, "follower": B/s}` (schema `BrokerReplicationThrottle`
  in executorState.yaml), for the brokers in the helper's `_throttledBrokers`, rates = `leaderThrottleRate(b)` /
  `followerThrottleRate(b)`. Absent when none is throttled; JSON only. Read without the helper's lock: `_throttledBrokers` is a
  concurrent set now (writes stay under the lock); the new test holds the monitor and reads (red with `synchronized`: TimeoutException).
- Fork #13: commit **82789409** on 3f886047 (ff), body updated. Fork #9 rebased onto it: **8f3e0b9f** (9 commits patch-identical,
  force-pushed with lease on 9c35f996). Upstream #2459: one signed-off squash **fd86bcbf** (tree == fork 82789409, parent
  f63d19c3), body updated.
- experiment-all **218dc09f -> f5fcf889** (forced, lease on 218dc09f; old tip kept locally as
  `backup/experiment-all-2026-10-31-218dc09f`). Rewritten by `rebase -i` (edit + resolve), autosquash for two test fixups, `exec`
  amends for messages. Only 4 commits change their own patch (pairs check, every other commit carries the same delta):
  (PR#13) = #13's 9th commit (helper constructor hand-ported onto #25's canonical constructor); (PR#17) = Executor#state() reads
  both throttles from `_ongoingExecutionThrottleHelper`, `withThrottles` keeps the per-broker map, #13's copy constructor carries
  #17's fields, #17's "becomes per broker" comment now says base rate; (Integration PR#17 -> PR#13) = REST-APIs.md and
  executorState.yaml say `ongoingReplicationThrottle` is the base rate and point at the new field; (PR#15) = #13's and #15's copy
  constructors merged into one (per-broker map + recovery). New ExecutorStateTest case: the three `with*` in any order keep all fields.
  Tip delta vs 218dc09f: 8 files +195 -12.
- Tests: fork #13 at 82789409 (checkstyle + SpotBugs, ExecutorStateTest, ResponseTest, ReplicationThrottleHelperTest 13,
  ConcurrencyAdjusterTest 17, ExecutorTest 14: 46/46, 10.6 min); fork #9 at 8f3e0b9f (lint + 6 unit classes, 42/42); experiment-all
  (PR#13) and (PR#17) alone: compile + checkstyle + ExecutorStateTest/ResponseTest green; tip f5fcf889: checkstyle + SpotBugs +
  11 classes (ExecutorStateTest, ResponseTest, ReplicationThrottleHelperTest, LogDirThrottleHelperTest, ConcurrencyAdjusterTest,
  ExecutorTest, ExecutorRecoveryTest, ExecutionRecoveryUtilsTest, PersistedExecutionStateSerdeTest, AnomalyDetectorManagerTest,
  MaintenanceEventTest) 153/153, 25.4 min (logs/state-by-broker-tip-f5fcf889.log). No lab run (the lab copy is not refreshed:
  `./ea.sh lab`, with :9090 stopped first). The release tar.gz is still 218dc09f's.

## 2026-11-01: adjuster v3 (#13 + #9 wiring), folded

Go-ahead for option 1 (push/port). Developed + lab-tested on worktree builds/cc-ea-adjuster (branch adjuster-v3 = experiment-all f5fcf889 + 9
commits, tip ae8acbab). First pushed as a fast-forward (force-push refused by the agent's permission guard); clean history was then asked for
and the force-push allowed, so the 9 commits are FOLDED: experiment-all ae8acbab -> c699a94f (force-with-lease), 50 linear commits,
tree == ae8acbab's (3ecfc827). Changed commits only: (PR#13) 16c5092e (+ fork #13's 1cd3a638..2dedad39 diff), (Integration PR#9 ->
PR#13) f64214c1 "Budget against the adjuster's live throttles" (+ fork #9 581eef57), (Integration PR#11 -> PR#13) 410ac377 (track()
on the new MovementProgress), (Integration PR#17 -> PR#9) 589ebbfc (javadoc), (Integration PR#17 -> PR#13) ab8a0521 (D2 sentence in
the config doc + the REST-APIs "may lower/raise" bullet); the other 45 are identical. 27 and 36 compile; checkstyle clean. Old tip kept
as local branch backup/experiment-all-before-fold (and adjuster-v3).

What changed (details: fork #13 / #2459 bodies, round 5): out-of-sync replicas of every kind count in need and use; MinISR brake brakes
the follower throttle only on brokers with an in-sync replica; log flush limit only on a rise; escalation over a 6-run window, only if
the throttle is at its need and >= 25% used; a throttle rises only while >= 50% used (doubling = slow start), lowered below 25% at 2
checks; new config concurrency.adjuster.replication.throttle.initial.headroom.fraction (0.2); #9 admits against the live throttle and
books in-flight movements at neededReplicationThrottles. NEW-CONFIGS-AND-APIS.md updated (backup .bak-20261101).

Lab (pr13/run.sh 15 and 16 new, 1/5/13/14 regressions) all on ae8acbab's tree except 15 (c5daf855) and 16 (3a3a6a79): see the fork
#13 body. Ports: fork #13 ff 82789409..2dedad39 (worktree builds/cc-pr13-v3, integration-only bits stripped: #11 track(), D2
sentence, wiring); fork #9 REBASED onto it, 8f3e0b9f -> 581eef57 (10 linear commits, tree f96ec54f; backup branch
backup/pr9-before-adjuster-v3); upstream #2459 re-squashed to ONE signed-off commit e2ac39b2 (tree == fork #13 2dedad39). #2460
untouched (no wiring there). Fork CI green: #13 2dedad39 (41289901961), #9 581eef57 (41292596606), experiment-all c699a94f
(41293768398).

## 2026-11-03: fix 1 + bug 3 (#30) and fix 2 (#13) folded -- c699a94f -> b2db4814 (force-with-lease)

- (PR#30): fix 1 (follower throttled replicas = replicas to add) + bug 3 (`clear.replication.throttles.before.execution`,
  default false) ported onto #25's batched helper; config next to `default.replication.throttle`; #25's mixed-topic mock
  read-back updated.
- (PR#5): #30's new fix-1 test -- a removal-only movement is not throttled at all (#5's data-movement filter).
- (PR#13): fix 2 (in-sync followers in need and use), == fork #13 54b99251.
- (Integration PR#13 -> PR#30) renamed "...; count kept followers on the leader only": followerThrottled = replicas to add.
  (Convention A -> B = A adapting to B below it, hence not "PR#30 -> PR#13".)
- (PR#17): 2 tests' follower-list expectations. (Integration PR#15 -> PR#30): persist the record after the clearing; 1 test.
- Verified: folded tree == tested tree; executor.* 236 tests green (1 testcontainers start flake, passed on rerun).

## 2026-11-03: fix 3 (#13) folded -- b2db4814 -> 8d4dc8e7 (force-with-lease)

- (PR#13): "Slow down the broker that is behind, not the brokers next to it" (== fork #13 4214a6b2): the MinISR brake targets only
  the brokers whose replica is out of sync, both directions, never below the need; no new inter-broker move to or from them until
  they are back in sync (ExecutionTaskManager#getInterBrokerReplicaMovementTasks(Set)).
- Replays: (PR#9) -> getInterBrokerReplicaMovementTasks(budget, brokersToHoldBack) + call site; (PR#17) loop rewrite and (PR#29)
  test placement resolved by hand. Final tree == tested tree except one test method's position in ExecutionTaskManagerTest.
- Verified: executor.* 237 green (1 testcontainers start flake, passed on rerun); fork CI green on 8d4dc8e7.

## 2026-11-03: BUGS-TO-FIX -- bug 1 folded, #37 / #38 / #39 added -- 8d4dc8e7 -> ea-v2 (force-with-lease)

The maintainer's decisions on BUGS-TO-FIX-DESIGN.md: bug 1 in PR #1 (fail, no quiet skip); bugs 2, 3 and feature 1 parked; feature 3 =
new PR #37 (after #34); feature 4 = new PR #38 (after #11, same upstream issue as #9); feature 2 = new PR #39 (new phase G).
Rewritten in worktree builds/cc-ea-v2 (branch ea-v2) by `rebase -i` with exec/break steps; old tip kept as local branch
backup/experiment-all-2026-11-03-8d4dc8e7. 56 commits:

- (PR#1): + fork #1's 6th commit 3fa43697 (offline-logdir check), message updated.
- (PR#37) after (Int 34->6), clean. (Integration PR#37 -> PR#34): BrokerSetAwareGoal skips min-leaders topics only if
  MinTopicLeadersPerBrokerGoal ran first; brokersByBoundTopic; MinTopicLeaders counts only the bound broker set.
- (PR#38) after (Int 11->13), resolved against #9 (predicate last in the two-pass budgeted loop; #38's 4-arg overload dropped),
  #13 (held-back brokers get 0 slots before the predicate), #1 (active-broker filter, then the predicate), #2/#17/#15 replays.
- (PR#39) after (Int 15->1), resolved against #1/#6/#26 (inherited flags), configurable intra goals, #13/#15/#17 ExecutorState
  overlays, #15's shutdown/resumed paths. (Integration PR#39 -> PR#15): queued type persisted, a restart reports it as not
  resumed. (Integration PR#39 -> PR#1): broker-by-broker with queue_rebalance_disk; refusal reason in the notification.
- Fixes moved into their commits by a second pass: (PR#26) updates bug 1's test call (logDirThrottle arg); (PR#15) the inner
  class indentation of the #38 x #15 merge and a duplicate TopicPartitionReplica import.
- Verified: compile + checkstyle at (PR#1), (PR#26), (PR#37), (Int 37->34), (PR#38), (PR#15), (Int 15->1), (PR#39),
  (Int 39->15) and the tip; tip: executor.* + the goal/parameter/response/user-task tests, 34 classes, 467 tests, 0 failures
  (17 min). Pushed: fork experiment-all = **df2570c3** (forced, lease 8d4dc8e7). Lab copy builds/cc-ea-lab = df2570c3.
- Lab on df2570c3 (run.sh items): 56 bug 1 refused + brokers 1,2 ran; 57/58 #38 off 5 per logdir / on 1 per logdir (wall 90 s vs
  111 s: #25/#30's helper, vs 133/211 s on main); 59 #39 queued disk phase after the rebalance, one task Completed -- a Kafka
  3.7.2 parked future (big-1 on b2, 815 MB, complete, never promoted) held the last move until I restarted kafka2; 60 stop drops it,
  CompletedWithError; 61 nothing between brokers -> disk phase at once; 62/63 #37 held (200, VIOLATED) on the pattern `.*`;
  64 pinned z: before (218dc09f) not pinned + WARN, after pinned to 2,3, FIXED, no WARN.
- Lab items 56-64 added to run.sh (pr1 11, pr38 1-2, pr39 1/2/4, pr37 1/2/4).
- 65 (#39 x #1 x #26, pr39 scenario 6): the queued disk phase ran broker by broker (1, 2, 3, ~50 s each), with the inherited
  log_dir_throttle (30 MB/s) set per active broker and restored at the end; one task, Completed.
- Lab left at the designed START (reset_lab all OK), no scratch topics, :9090 = builds/cc-ea-lab @ df2570c3 via ./experiment-all/ui-cc.sh
  (pr29 UI overlay), warm (23/23), model agrees with the cluster.

## 2026-11-03 evening: INTEGRATION.md brought up to date

- On df2570c3 the new features are off or per request: `queue_rebalance_disk` is a request parameter,
  `num.concurrent.partition.movements.per.logdir` defaults to 0 (off), and #37 is on (a `.*` min-leaders pattern
  no longer fails RF changes or excluded topics).
- A build serving a running Cruise Control must not be rebuilt under it (remote.sh bind-mounts the jar): stop it first.
- INTEGRATION.md: revision 2026-11-03 at the top, PR table heads, steps 10a (#37), 16a (#38), phase G (#39), the
  post-plan changes to steps 5/12/14/15, deferred rows for #39's follow-ups, D13-D16, and lab rows.
  BUGS-TO-FIX.md: follow-ups 2a-2e under feature 2 (not implemented). Fork CI on df2570c3: both jobs green.

## 2026-11-04: #37 v2 (destination brokers held, nothing held is VIOLATED); experiment-all -> 0f3cd2de

- Reported: PR#37 looked buggy. Production dry runs on df2570c3 (2026-11-03) with `destination_broker_ids` +
  MinTopicLeadersPerBrokerGoal all failed: "Cannot make broker <id> have at least 5 leaders from topic <topic>". A broker outside the list may get leadership but no replica; #37
  held topics, not brokers; same on main. Lab: `pr37/run.sh 5` / `6` reproduce (`__consumer_offsets` lives on brokers 2,3
  only; new scratch topic `lab-pr37-w` RF1 on broker 1), 7 is the control. The 20:06:17 RF-change 500 was "Missing hard
  goals" (no `skip_hard_goal_check`), not #37.
- Then: scenarios 1 and 2 are wrong too: "They should not be VIOLATED ... an excluded topic should not get VIOLATED."
  In 2 the goal satisfied x (leaders 2, 3, 1); VIOLATED came only from untouched held topics (offsets, w, y, z).
- Fix (folded into the one #37 commit, fork + upstream twin force-pushed d3ff99fc -> **c5c3bc90**, PR bodies/titles
  updated): brokers outside the requested destinations get promotions only, then are held; held topics and brokers no longer
  set `optimize()` false; one INFO line lists what stays below. Tests: MinTopicLeadersPerBrokerGoalTest 5 (2 new; 4 of 5 fail
  on d3ff99fc), + ExcludedTopics/ReplicationFactorChange/ExcludedBrokersFor*/DeterministicCluster/SelfHealingWithOptimizedGoal/
  FixOfflineReplica/RandomGoal: 565 pass, checkstyle clean.
- Lab (pr cell c5c3bc90): 1 FIXED, 2 NO-ACTION, 3 FIXED, 5/6 200 FIXED, 7 FIXED; base f63d19c3: 5/6 500, 7 FIXED.
- experiment-all: new (PR#37) = old + exactly `d3ff99fc..c5c3bc90` (a whole-file checkout first dropped other PRs' AnalyzerConfig
  entries -- zsh did not split `$FILES`, so the "identical" check compared nothing; redone as a patch). 38 commits replayed;
  one conflict in (Int 37->34), the out-of-reach log: kept `isInBrokerSetOf` + the destination condition. Tree vs df2570c3:
  only the 6 #37 files. Tests at the tip: 457 (incl. BrokerSetAwareGoalTest 14), checkstyle clean. Pushed: fork
  experiment-all = **0f3cd2de** (lease df2570c3; local backup `backup/ea-df2570c3-before-pr37v2`).
- Lab left with :9090 on the pr37 `pr` cell (builds/cc-f3 @ c5c3bc90) and lab-pr37-{x,y,z,w} in place.

## 2026-11-04: PR #40 (remove_disks placed by the intra-broker goals), slot after #26 -- LOCAL, not pushed

- Question: "did we fix remove disk using all intra.broker.goals?" -- no PR did (remove_disks hard-codes
  IntraBrokerDiskCapacityGoal(true)). V1 was chosen (only the removed disks' replicas move; the goals choose where), a new
  PR with its own issue and upstream twin, lab first; placement option 1 = right after (Integration PR#26 -> PR#16).
- Fork PR branch `claude/remove-disks-intra-broker-goals` = f10a1f2d (1 commit, signed off) on #3's head 8ac3a7d6,
  worktree builds/cc-pr40. Not pushed; no issue / fork PR / upstream PR yet (fork issues are disabled; next number #40).
- experiment-all: local branch `ea-pr40` in builds/cc-ea-v2 = 6ace3b46 + (PR#40) ac53c205 + (Integration PR#40 -> PR#16)
  57f6ce5e + the 20 later commits replayed (range-diff: all 20 `=`); tip **ad9f60fc**; tree vs 0f3cd2de = exactly the two
  new commits (9 files). Backup of the old tip: local branch backup/ea-0f3cd2de-before-pr40. Push = force-with-lease on
  0f3cd2de, after the maintainer's OK. The "(PR#40)" message says the upstream number is pending -- fix it when the PRs exist.
- (PR#40) resolutions: usage goal keeps #1's broker scope and narrows it to the brokers of removed disks; #1 already had the
  actionAcceptance guard; #10's local thresholds kept in the swap loops; GoalUtils helpers after #16's diskIORate().
- Tests: fork branch 103 (8 classes) green, 2 mutations each caught by its test; tip 114 (8 classes) + 124 (11 classes at
  slot) green; the I/O integration test fails without the integration commit. A stale Executor$QueuedExecution.class
  (from the 0f3cd2de build) failed spotbugs after checking out the older slot -- delete build/classes when moving back.
- Lab (pr40/README.md, ./pr40/run.sh): base piles everything on the roomiest disk; pr spreads hot replicas by I/O (S1) and
  big ones by room (S2); with balanced disks left every goal is met (S3), and the executed removal (S4) matches
  kafka-log-dirs 21/21. Lab reset to START (+ broker 2's internal/lab-pr37 replicas restored), :9090 = pr40 `pr` cell.
- The UI's Remove Disks note ("IntraBrokerDiskCapacityGoal
  alone") is outdated once #40 is in.
- 2026-11-04 ~04:30: upstream issue **#2485**; fork PR **#40** (base = #3's branch, head
  `claude/remove-disks-intra-broker-goals` f10a1f2d); upstream PR **#2486** from the same branch (stacked on #2439's head,
  "review only the last commit"; DCO: authored + signed off by the maintainer). (PR#40) message reworded with those numbers; tree
  == tested ad9f60fc; pushed experiment-all = **0f8bfdd8** (lease 0f3cd2de). INTEGRATION.md: revision row, PR table, order.

- 2026-11-04 ~04:50: builds/cc-ea-lab rebuilt at 0f8bfdd8 (jar identical to cc-ea-lab-pr40's).
  The pr40 lab `base` cell moved to a frozen copy builds/cc-ea-lab-0f3cd2de.

## 2026-11-04 evening: PR #18 (demote_broker: excluded_topics, leadership only to in-sync replicas), slot after #6 -- 0f8bfdd8 -> 9aa7e46d

- Does a disk demotion skip a single-ISR leader? The lab (`../prdemote/`) showed the default skips EVERY
  under-replicated partition and `skip_urp_demotion=false` elects whatever replica comes next, often a lagging one
  (Kafka refuses it: `PreferredLeaderNotAvailableException`, measured by hand). The fix went into fork #18,
  placed as below, with the UI glass branch too.
- Fork #18 = e8147de7 + **d224ce5f** (the in-sync rule; fast-forward push); upstream **#2489** (issue #2424) = one
  signed-off squash 31bbfe19, same tree, branch `upstream-pr18-demote-excluded-topics`. DCO pass; upstream CI awaits approval.
- experiment-all, worktree builds/cc-ea-lab-9aa7e46d (branch ea-pr18): (PR#6) ff9e12a7 + (PR#18) **43b2f3d9** (one-line
  super() conflict with #6: `parameters.excludedTopics(), null`) + (Integration PR#18 -> PR#6) **a8457a91** (demote_broker
  accepts included_topics) + the 45 later commits replayed (range-diff: all 45 `=`); tip **9aa7e46d**; tip delta vs
  0f8bfdd8 = exactly the two new commits (patch-id equal). Backup: local branch backup/experiment-all-2026-11-04-0f8bfdd8.
  Pushed with lease 0f8bfdd8.
- Tests (JDK 17, Gradle 8.5, --max-workers=2): (PR#18) alone DemoteBrokerRunnableTest 3/3; (Int 18->6) and tip: checkstyle,
  PreferredLeaderElectionGoalTest 16/16, DemoteBrokerRunnableTest 4/4, RequestParameterTest 1/1, ParameterUtilsTest 23 / 35.
- Lab: `CELL=ea18 ../prdemote/run.sh 3 / 4 / 12` (dry runs, oracle `pr18/expect.py --isr` PASS): default = p0 only; URP switch
  = p0, p1, p2 to broker 2, p3 left alone; excluded_topics=lab-pr37-.* keeps lab-pr37-y-1; included_topics=lab-prdemote-urp
  = that topic only; both = 400. :9090 = cell ea18 (9aa7e46d) since ~18:30.
- UI glass (cruise-control-ui fork #3): `a814c56` (folded, lease 72c8be3): Demote Partitions block (skip_urp_demotion,
  exclude_follower_demotion, excluded / included topics), panel texts, reset link for demote / PLE. Checks: r31-demote 13/13
  live (dry runs), r26 41/41, r29 15/15, r30 9/10 (check 3 = the Remove Disks note removed in 72c8be3; fails there too).
  Not built into a dist; not packaged.

## 2026-11-06: PR #41 (topic_configuration reports the load before the RF change), slot after #5 -- 9aa7e46d -> 9c54f088

- Bug (reported: "RF decrease shows no load difference"): UpdateTopicConfigurationRunnable called createOrDeleteReplicas before
  optimizations, which took loadBeforeOptimization from the changed model. Upstream main has it too. Issue #2491, fork PR #41
  = upstream #2492 (one branch `claude/rf-change-load-before-optimization`, 41b0149d signed off, on main f63d19c3; labels bug,
  Light, P2, SUBMITTED). On main the PR adds its own `optimizations(..., BrokerStats initBrokerStats)` overload.
- (PR#41) after (PR#5), worktree builds/cc-ea-rf, branch ea-pr41: resolved against (PR#3) = its 7-arg overload; the runnable
  passes both broker stats and cluster model stats (GoalUtils#diskStatsBrokerIds) taken before createOrDeleteReplicas;
  MaintenanceEventTest RF case: config() times(4). 36 commits replayed, range-diff all `=`; old tip + (PR#41) patch == new tip
  tree. Pushed with lease 9aa7e46d (the SSH push reported a disconnect but the ref updated; checked via the API). Backup:
  local branch backup/ea-9aa7e46d-before-pr41.
- Tests (JDK 17, Gradle 8.5, --max-workers=2), tip: checkstyle + spotbugs, UpdateTopicConfigurationRunnableTest 2,
  MaintenanceEventTest 8, AnomalyDetectorManagerTest 8, GoalOptimizerTest 3, ReplicationFactorChangeTest 72,
  CreateOrDeleteReplicasTest 6, RunnableUtilsTest 3, RemoveDisksTest 3: all pass. On the PR branch: 92 (same 5 classes), and the
  new test fails with the runnable passing null.
- Lab (`../pr41/run.sh`, dry runs; README there): base 9aa7e46d FAIL (before == after, already the new RF), main (PR alone) and
  pr 9c54f088 PASS. Proposal counts vary across CC restarts (identity-hash iteration order): with -XX:hashCode=2 base and pr
  give identical proposals. :9090 = cell pr (9c54f088), warm.
- Lab made lighter (so the host stays responsive): VM 4 cpus / 4608 MiB, brokers 0.6 cpu / 1000m / heap 512m, producer only, CC heap 512m in
  pr41/cc.sh. limits.sh fix: its re-cap regex did not remove the previous caps block (first comment line runs past
  "limits.sh."), so a second cap produced duplicate keys and `docker compose up` failed silently.

## 2026-11-07: #15 gaps 1, 2, 3, 4, 5, 6, 7, 9, 12 -- 9c54f088 -> 0b0b6b84

The list of 2026-11-04 (from 13 gaps found after a production restart mid disk phase): tested on the local lab, reported,
verified 2026-11-07. Design, lab and results: `../pr15gaps/` (DESIGN.md, README.md).
- Developed as WIP on `builds/cc-ea-p15g` (ea-p15g, on 0f8bfdd8 then rebased on 9c54f088); lab on that build: every scenario
  clean, old vs new for each gap (pr15gaps README, batches b1-b4). Two fixes found on the way: recovery read the replicas before
  listing the reassignments (a reassignment finishing in between read as a change -> no resume); recording the user task failed
  every user execution in ExecutorTest (strict UserTaskInfo mock) -> best-effort, mock answers its getters.
- Split (worktree `builds/cc-ea-split`): the WIP partitioned by hunk into 6 cumulative stages (A = #15 itself, B = 15->30, C =
  15->13, D = 15->17, E = 15->26, F = 39->15; a throwaway stages.py), every stage compiled + checkstyled; stage F == the tested
  tree. Gap 6 went entirely into (Int 15->17): its field replaces the booleans of both 15->13 and 15->17.
- Fork #15: stage A ported onto c58771eb as an 8th commit **9797f696** (signed off), pushed ff; adapted to #15 alone
  (persistExecutionParameterChange added there, the tracker without #29's counters, the alerting threshold from the config,
  16-argument executeProposals in the tests, imports). Tests on the fork: ExecutorRecoveryTest 16, ExecutorTest 14,
  ExecutionRecoveryUtilsTest 21, PersistedExecutionStateSerdeTest 10, UserTaskManagerTest 7, FileExecutionStateStoreTest 6,
  ExecutionTaskPlannerTest 6, ExecutionTaskManagerTest 2, ReplicaPlacementFingerprintTest 2 -- all green, checkstyle + SpotBugs.
- Upstream #2464: re-squashed to ONE signed-off commit **83969888** on f63d19c3, tree == 9797f696 (was 2 commits, 40dd9ebf;
  force-with-lease). Both PR bodies updated (summary, tests, 4 lab rows, the "runtime changes not persisted" limit gone).
- experiment-all: (PR#15) = old + the fork commit (3-way; 2 conflicts); 15->30 + B, 15->13 + C, 15->17 + D (by construct edits
  for the persistence files), then 15->26 + E, 15->1, PR#39, 39->15 + F, 39->1 built as 3-way merges (base = old tip, theirs =
  stage tree + the fork's comment edits). Checks: tip == tested tree except 4 comment lines; changed lines per commit vs old
  (15->5, 15->1, PR#39, 39->1 identical); compile + checkstyle at all 10 commits (it caught a missing `Collections` import at
  15->13 and 15->17, fixed in their trees). Pushed with lease on 9c54f088 -> **0b0b6b84**; backup branch
  backup/ea-9c54f088-before-p15gaps (in builds/cc-ea-split's repo). Tests at the tip: those of the tested tree (comments only
  differ): ExecutorRecoveryTest 31/31, ExecutorTest 21/21, 8 unit classes.
- Lab end state (2026-11-07 01:35): :9090 = pr15gaps cell `nr` on builds/cc-ea-p15g (e32582ec, the
  tested tree), START layout restored, the prdemote throttles put back. builds/cc-ea-lab not rebuilt.

## 2026-11-07: BUGS-TO-FIX NEW backend 1 (intra-broker movements DEAD when their broker does not respond), into (PR#2) -- 0b0b6b84 -> 8eac0099
The fix went into PR #2, then the push, the PRs and the fold. Analysis: a production run's 50 dead tasks (9c6e2d09) = CC losing
Kafka (tunnel / host asleep); a dead intra movement is never cancelled, Kafka finished it, and the freed slot got a new movement.
- Fork #2 (= upstream #2453, ONE shared branch `claude/amazing-franklin-whf3fj`): 4th commit **f6794cee** (signed off), pushed ff
  from bb47dc91. Lookup reports no-response tasks apart from offline ones (one shared deadline); no reply keeps the task IN_PROGRESS
  and its slot; DEAD only if the broker is not in the metadata or answers without an online logdir; a send without reply keeps the
  task, re-sent only when the broker says it is not moving; a stop waits up to 3 progress checks for a reply. Tests: ExecutorAdminUtilsTest
  +3, new ExecutorIntraBrokerReplicaMovementTest (6, MockAdminClient, no Docker; 4 fail on bb47dc91). Both PR titles + bodies updated.
- Lab: `../pr2/outage.sh 1-4` (fix / head cells, docker pause of broker 2): head = DEAD "destination disk is down" + 2 moves at once
  (limit 1), both finished by Kafka; fix = 0 dead, 1 move per broker. The stop pair (3/4) was inconclusive (the stop's check landed
  after the unpause); unit-tested only.
- experiment-all: the fix applied function by function (a throwaway ea_fix.py) to each of the 28 commits from (PR#2) to the tip,
  rebuilt with commit-tree (original author/date/message; (PR#2) retitled, "head f6794cee, 4 commits"); the loop test takes the
  logDirThrottle argument from (PR#26) on. Checks: every rebuilt commit compiles (main + test); outside the 4 fix files each commit's
  patch-id equals the old one; (PR#2) delta == f6794cee's (+651 -24); tip tree == the tested tree. Tests at the tip: 148 in 20 executor
  unit classes + checkstyle green (ExecutorTest, ExecutorRecoveryTest, LogDirThrottleHelperTest, ReplicationThrottleHelperTest need
  Docker: fork CI). Pushed with lease on 0b0b6b84 -> **8eac0099**; backup branch backup/ea-0b0b6b84-before-pr2dead.
- Lab end state: :9090 = PR #2 + fix (builds/cc-pr2-dead), START layout, no futures, throttle off. builds/cc-ea-lab not rebuilt.
