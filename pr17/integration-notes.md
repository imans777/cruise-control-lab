# PR #17 — integration notes, and what the rebase made stale

Ready to paste into the PR body. Written 2026-10-24, updated 2026-10-25 against head
`03fe95d8` (three own commits on top of PR #26's `94fb65a5`, which sits on `main`
`3cb54bb0`). Notes 6 and 7 cover two PRs the current body does not mention at all.

## 1. Corrections to the current body

| the body says | now |
|---|---|
| "Rebased onto `main` (`fc85868`) and onto #26's latest commit (`b891261`)" | rebased onto **#26's `94fb65a5`**, which is itself on `main` **`3cb54bb0`**; this PR's head is **`03fe95d8`** |
| "`b891261` touches none of this PR's files" | **no longer true.** #26's `6910a17b` rewrote `LogDirThrottleHelper`, and the rebase needed a real resolution — see note 2 |
| "73 tests / 55 tests, 0 failures" | **102 tests, 0 failures, 0 skipped** across `LogDirThrottleHelperTest`, `ReplicationThrottleHelperTest`, `ExecutorTest`, `ParameterUtilsTest`, `RequestParameterTest`, `ResponseTest`, `GoalViolationDetectorTest`, `AnomalyDetectorManagerTest`, `SelfHealingNotifierTest`, `IntraBrokerGoalConfigTest`, plus `checkstyleMain/Test` and `spotbugsMain/Test` |

## 2. With #26 (the base): its `removeThrottles` signature had to change

#26 moved the record of throttled brokers into a caller-owned `AppliedThrottles` and
turned `clearAllThrottles()` into a delegation to a static

```java
static void removeThrottles(Admin adminClient, Map<Integer, String> originalThrottleByBroker,
                            String appliedThrottleRate, int retries)
```

A single `appliedThrottleRate` cannot serve this PR: after a partially failed dynamic
update the brokers legitimately carry **different** rates, which is what
`_appliedThrottleByBroker` exists to track. The rebase therefore changes that
parameter to a nullable per-broker map:

```java
static void removeThrottles(Admin adminClient, Map<Integer, String> originalThrottleByBroker,
                            Map<Integer, String> appliedThrottleByBroker, int retries)
```

`null` keeps #26's "do not check the current value" behaviour, which is what
`Executor#removeLeftoverLogDirThrottles()` passes. `alterAndVerifyConfigs` takes the
same map as a nullable out-parameter so it still records what it applied, and
`clearAllThrottles()` keeps the applied values of only those brokers #26's sweep left
in the record. Reviewers of #26 should know its API moved here.

## 3. With #25 — it is this PR's performance fix, not just a conflict

The existing note (redo the concurrency fix on the rewritten class: `synchronized`
`setThrottles`/`clearThrottles`/`throttleRate()`, add `updateThrottleRate(long,
Supplier)` evaluated under the lock, read `_throttleRate` once per call, keep the
executor-side lock) still stands. Add the reason the order matters:

**measured on a three-broker cluster with one topic in flight, a
`replication_throttle` update blocked the HTTP request for 30-40 s** (35.6 s, 30.3 s,
40.3 s in three runs). `admin` is an `AbstractSyncRequest`, and the unbatched
`ReplicationThrottleHelper` pays a describe + alter + verify per broker and per topic
where each verification can cost a ~10 s backoff. #25 measured the same path at
**496 s for 31 topics**. So on current `main` this PR hands operators a knob whose
request can hang for minutes; with #25 underneath it is one batched round. The log dir
side, batched by #26, answered in **1.1 s** for three brokers in the same lab.

## 4. With #30 — nothing to redo beyond the same mechanical merge, and it covers the new state

#30 adds a `ReplicationThrottleHelper.AppliedThrottles` record and
`Executor#removeLeftoverReplicationThrottles()`, and narrows `clearThrottles` to throw
only `InterruptedException`. Three things to know:

* the `synchronized` additions and the executor-side lock carry over unchanged; the
  narrowed `throws` clause means this PR's `catch (ExecutionException | ... )` around
  the update in `Executor` needs trimming;
* **a throttle installed by a dynamic update is captured by #30's record**, because
  `updateThrottleRate` installs it through `setThrottles` — so #30's sweeper removes
  it on the exit paths the round loop misses. No extra wiring needed;
* that matters because this PR makes a new state reachable: an execution **nobody
  throttled** can end up carrying throttles. Measured here that a `stop_proposal_execution`
  12 s after the update still cleaned up (the round in flight runs its
  `clearThrottles` on the way out), but a crash does not — `HARNESS.md` records that,
  and #30/#15 are what close it.

## 5. With #15 — the dynamic rate is lost on recovery

(This was item 6 of the review notes; it is an integration point, not a defect in #17.)

A dynamic change is scoped to one execution by construction: `_replicationThrottle` is
a `final` field of the per-execution `ProposalExecutionRunnable`, and
`updateThrottleRate` mutates only the live helper. That is the right scope, and the
next execution correctly falls back to its own parameter or to
`default.replication.throttle`.

But #15's recovery builds a fresh helper from *its* runnable's `_replicationThrottle`:

```java
new ReplicationThrottleHelper(_adminClient, _replicationThrottle, deadBrokers)
```

i.e. the rate the original request carried. An execution recovered after a restart
therefore reverts to it and discards the operator's correction.

**This is not a one-line fix in #17** — the field is `final` on a per-execution object
in both PRs, and dropping that is the wrong trade (the immutability is what makes the
scoping obvious). The fix belongs in **#15**: persist the current rate next to the
tasks, reading it through `ReplicationThrottleHelper#throttleRate()`, which #17 adds
and currently only its test uses. Worth one line in #15's description either way, so
whoever merges them knows the interaction exists.

## 6. With #9 — its throttle budget would plan against the OLD rate

[#9](https://github.com/imans777/cruise-control/pull/9) gates each movement on the
replication throttle: `(1 + margin) x (write rates in flight + this partition) <=
throttle`, tracked per broker and per direction by a new `ReplicationThrottleBudget`.
`Executor#replicationThrottleBudget()` builds it like this:

```java
if (_replicationThrottle == null || !_executionTaskManager.isRoundRobinBrokers()) { ... }
return new ReplicationThrottleBudget(..., brokerId -> _replicationThrottle, brokerId -> _replicationThrottle, ...);
```

`_replicationThrottle` is the per-execution **constant**, and #17 changes only the live
helper's rate. So with both PRs present, an operator who raises the throttle of a
crawling rebalance gets the new rate written to the brokers while **#9 keeps refusing to
start movements against the old cap** — precisely the situation the raise was meant to
fix, and silent apart from #9's once-per-partition WARN.

**Fix when combining them:** pass the live rate into the budget rather than the
constant — the supplier shape is already `brokerId -> rate`, so it is a matter of
sourcing it from the ongoing execution's helper (`throttleRate()`, which #17 adds) and
rebuilding or re-reading the budget after an update. Worth doing in whichever of the two
lands second.

Note also that #9's per-broker *usage* is the thing worth surfacing next to the rate in
the state API — see review note 4.

## 7. With #13 — two writers for the same configs, and no stated winner

[#13](https://github.com/imans777/cruise-control/pull/13) moves each broker's follower
(leader) throttle towards its inbound (outbound) network headroom, so after it lands the
rates are **per broker and per direction** rather than one cluster-wide number. #17's
`updateThrottleRate` writes one uniform value to every participating broker, so the two
overwrite each other: a manual update flattens #13's tuning, and #13's next adjustment
pass discards the operator's value.

That needs a product decision, not just a merge: does a manual update **pin** the rate
(suspending the adjuster for the rest of the execution, the way a manual concurrency
change relates to the concurrency adjuster) or is it a nudge the adjuster may override?
I would pin it and say so in `REST-APIs.md` — an operator intervening mid-execution is
usually correcting the automation. Either way the state API should show per-broker,
per-direction rates (review note 4), or the operator cannot see which of the two wrote
what.

## 8. With #29 — the place to expose the rate

#29 adds an in-flight progress report for partition movements. The rate currently in
force is not visible anywhere (`ReplicationThrottleHelper#throttleRate()` is used by
the test only, `LogDirThrottleHelper` has no accessor, `ExecutorState` reports
nothing). If #29 lands, its report is the natural home for both rates — see review
note 4.

## 9. With #1 — checked, nothing needed, and now measured

The existing note ("a live `log_dir_throttle` change also reaches brokers whose disk
moves haven't started yet, because each new batch of intra-broker tasks is throttled
with the current rate") held up in the lab. Scenario 5 shows the converse edge too: a
broker whose moves **finished before** the update landed is never throttled, which is
correct and worth one sentence in the docs — a dynamic throttle reaches only what is
still moving.
