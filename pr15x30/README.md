# PR #15 stacked on PR #30 -- does anything dangle when Cruise Control restarts?

[imans777/cruise-control#15](https://github.com/imans777/cruise-control/pull/15) (persisted execution state, recovery
after a restart, head `cbd09850`) cherry-picked onto
[imans777/cruise-control#30](https://github.com/imans777/cruise-control/pull/30) (replication throttles that hang the
executor or are left behind, head `ba74af5b`). Run 2026-10-27, Kafka 3.7.2, 3 brokers. The PRs alone are in
`pr15/README.md` and `pr30/README.md`.

**Verdict: as stacked, NO.** 8 of the 11 deterministic scenarios end clean; in the other 3 a throttle dangles for good, every
time at the hand-off between the two PRs (scenarios 9, 10, 11). A local wiring commit closes all three; with it
all 11 end clean. Scenario 12 (an external writer) depends on a Kafka read-back race: it shows a fourth, milder
gap on the stack, and its wired runs are inconclusive.

## The builds

| cell | worktree / branch | what |
|---|---|---|
| `x` / `xr` | `builds/cc-pr15x30`, `lab/pr15x30` `0ba591d0` | **the stack**: `ba74af5b` + #15's 5 commits + `0ba591d0` (#15's `AdminClient` -> `Admin`; upstream #2446 landed between #15's base `b2bea48e` and #30's `fc85868e`). `xr` = `resume.interrupted.execution.on.startup=true` |
| `w` / `wr` | `builds/cc-pr15x30w`, `lab/pr15x30-wired` `27ffe712` | the stack + **the wiring** (below). Local only, never pushed |
| `p30`, `p15`, `p15r` | `builds/cc-pr30`, `builds/cc-pr15` | one PR alone, for reference (`CELLS=p30` etc.) |

The cherry-pick had two real conflicts, both in the throttle-clearing path:
* `ReplicationThrottleHelper`: #15 split `clearThrottles` into a reusable `clearThrottlesForProposals(finished,
  inProgress)` for its startup cleanup; #30 replaced the removal loop with `removeThrottles` (tries every broker and
  topic, then fails, keeping what failed in `AppliedThrottles`). Kept both: #15's split with #30's removal inside.
* `Executor.interBrokerMoveReplicas`: #30 passes the shared `AppliedThrottles` to the helper; #15 re-throttles
  moves ADOPTED after a restart. Kept both, so adopted moves land in #30's record too.

Unit tests: the stack passes all 97 of `executor.*` + `AbstractKafkaSampleStoreTest`; the wired build all 97 of
`executor.*` (93 + 4 new) and checkstyle main/test. One embedded-broker startup failure in
`ReplicationThrottleHelperTest.setUp` on the wired run ("Received a fatal error while waiting for the controller")
passed 15/15 on rerun -- the machine was also running the lab.

## Drive it

```bash
./pr15x30/run.sh                 # the scenarios, numbered
./pr15x30/run.sh 9               # one, on its stack cell (x, or xr for 3/5/7)
CELLS=wired ./pr15x30/run.sh 9   # the same on the wired stack (w / wr);  CELLS=both for both;  CELLS=p30 for #30 alone
./pr15x30/cc.sh                  # which cell serves :9090 + every build's state file and retained-throttles file
./pr15x30/run.sh reset           # delete the pair, back to START
```

The pair is pr30's (`lab-pr30-fast` / `lab-pr30-slow`, with the foreign `99:2` marker on slow). Every scenario
ends on one VERDICT line once things settle: **executor idle, nothing reassigning, no throttle but the marker, and
no state file / retained-throttles file left for the next start to act on** -- else `DANGLING: <what>`.
`pr15x30/recov.py` condenses one start's recovery lines (repeats collapsed, the summary fields cut out).

## Results

| # | scenario | stack `x`/`xr` | wired `w`/`wr` |
|---|---|---|---|
| 1 | CONTROL: ordinary throttled execution | clean; state file v001..v005 (slow IN_PROGRESS written before its reassignment), deleted at the end | clean |
| 2 | kill -9 mid-move, restart, resume off | clean: ALERT, waited 2 min for slow, removed b1-3 + slow's entries, file deleted (166 s) | clean (169 s) |
| 3 | kill -9 mid-move, restart, resume on | clean: `COMPLETED=1, ADOPT=1`, monitored (no re-SET: the rates were still there), finished (157 s) | clean; the record kept the adopted move's throttles (`retaining the throttles of 1 ongoing`) |
| 4 | SIGTERM mid-move, restart, resume off | clean **after the restart**: SIGTERM -> exit **30.5 s, cut off** (no `Executor shutdown completed`); the three broker DELETEs took ~10 s each, so **slow's `0:1,0:2,0:3` was left**; #15's kept file -> the restart removed it at once | clean; exit 25.0 s with the full shutdown, nothing left at exit |
| 5 | SIGTERM mid-move, restart, resume on | clean: exit 30.5 s cut off, slow's entries left; restart `PENDING=1` -> re-run -> RF3 (226 s) | clean; exit 30.5 s cut off, but throttles already clean at exit (205 s) |
| 6 | kill -9, restart, kill -9 again during the cleanup's wait | clean: the second start waited again, removed everything (160 s) | clean (139 s) |
| 7 | kill -9, restart resume (slow adopted), kill -9 again during the resumed run | clean: file `resumeCount 1`, 1 proposal; adopted again, finished (151 s) | clean; the retained file also held the adopted move -- swept at the end (harmless double cover) |
| 8 | operator's cluster-wide DEFAULT 2 MB/s at recovery (#15 alone: wedged forever, `pr15` s9) | clean: `Found DYNAMIC_DEFAULT_BROKER_CONFIG ... skipping comparison`, cleanup done 41 s after it began, default intact | clean (cleanup done 21 s after it began) |
| 9 | kafka3 down mid-move -> #30 retains b3 in memory; kill -9 before kafka3 is back | **DANGLING `b3=1048576`**: #15 deleted the state file when the execution ended; the restart: `There is no interrupted execution to recover.` | clean: `Recovered the replication throttles retained before the restart: brokers [3]`; kafka3 back 04:02:00, removed 04:02:06 |
| 10 | same, graceful restart (SIGTERM, a deploy) | **DANGLING `b3=1048576`** | clean (same lines) |
| 11 | kill -9; Kafka finishes slow; kafka3 DOWN at the restart | **DANGLING `b3=2097152`**: the cleanup removed `[1, 2]` + topics, skipped dead b3 for good, deleted the file | clean: `Retaining the replication throttles of brokers [3]` persisted; removed when it returned |
| 12 | a writer re-adds b1's rate every ~4 s during the recovery cleanup | **DANGLING until the next restart**: b1 fought 30/30 (840 s); the executor thread held **878 s** while REST said `NO_TASK_IN_PROGRESS`; then b2, b3, topics; `Failed to clean up` ALERT; file kept, nothing retried; after the writer stopped b1 + the file stayed; a restart cleaned them | inconclusive, 2 of 2: b1's first read-back answered `source=DEFAULT_CONFIG` with the stale value -> counted as removed, no fight; the writer's later re-add is its own key (CC tracked nothing) |

## What dangles on the stack, and the wiring that fixes it

**Gap 1 (scenarios 9, 10): #30's retained throttles live only in memory, and #15 deletes the file when the
execution ends.** #30 retains a throttle it cannot remove yet (`Retaining the replication throttles of brokers [3]
... until the movements finish and the brokers are available`) and its idle sweeper removes it later -- unless
Cruise Control restarts first, crash or deploy. #15's file is the execution's, deleted in
`ProposalExecutionRunnable.run`'s finally regardless of what #30 retained.

**Gap 2 (scenario 11): #15's startup cleanup removes throttles with a throwaway helper.** It excludes dead brokers
(`deadBrokers` -> `getParticipatingBrokers` drops them), never retries them, and deletes the file anyway.

**Gap 3 (scenario 12, stack run): a failed startup cleanup is retried only by the next restart**, after holding
the single executor thread for the full 30-attempt budget (~14 min) -- invisible in `/state`.

**The wiring** (`27ffe712`: +223/-36 in 5 main files, 4 new tests; `git -C builds/cc-pr15x30w show 27ffe712`): one record for both PRs.
* #30's `AppliedThrottles` is persisted after every sweep -- including the sweep at the end of each execution --
  as `<executor.state.file.path>.throttles`, separately from the execution state (it outlives the execution), via
  two default methods on #15's `ExecutionStateStore` (no-ops for the Noop store) and #15's proposal serde. It is
  loaded at startup; #30's `LeftoverReplicationThrottleCleaner` then removes it once possible.
* #15's recovery cleanup adds the interrupted execution's throttles (and the in-progress/adopted ones, so their
  reassignments keep theirs) to that record and runs the sweep, instead of its own helper: an unavailable broker or
  a rate that will not read back as removed is retained, persisted and retried every progress interval.
* Side effect: the startup cleanup now uses the sweep's budget (5 attempts, ~90 s per resource) rather than 30
  attempts (~14 min) -- the executor thread is freed sooner, and retries follow.

Tests: `ExecutorRecoveryTest.testThrottlesRetainedBeforeRestartAreRemoved` (a persisted record is removed by the
next instance), `testRecoveryRetainsThrottledRateOfUnavailableBroker` (a proposal touching broker 99: brokers 0-2
and the topic cleared, `[99]` persisted), plus the serde round-trip and the file store's separate lifecycle.

Where it belongs is a choice: whichever PR lands second needs it (it touches #15's store and #30's record). Known
limits, by reading: the record is persisted at sweeps, not while an execution runs -- a crash mid-execution relies
on #15's state file for that execution, and a stale record entry only re-deletes a key that is already gone
(#30 skips a rate that is not set at broker level); an old record still deletes a broker rate an operator set since,
the same hazard `pr15` s8 shows for an old state file.

## Also worth raising

* **#30's SIGTERM margin is not just thin -- it is exceeded on 3 brokers.** Mid-move SIGTERM: 30.5 s (cut), 30.5 s
  (cut), 25.0 s, 30.5 s (cut) here, 27.7 s in `pr30` s9. Each broker DELETE pays a ~10 s stale read on 3.7.2, one
  after another. Twice the cut left slow's topic entries. #15's kept file makes the next start finish the job; #30
  alone would leave them. Removing topic entries before broker rates, or the broker DELETEs in parallel, would fit.
* **#30 fixes #15's startup wedge** (scenario 8 vs `pr15` s9), and **#15 closes #30's crash gap** (2, 3, 6, 7 vs
  `pr30` s10): each PR covers the other's documented hole.
* **Lab fact, Kafka 3.7.2:** the first read-back after a BROKER rate DELETE sometimes answers `source=DEFAULT_CONFIG`
  carrying the STALE value (`value=4194304, source=DEFAULT_CONFIG`) instead of the stale `DYNAMIC_BROKER_CONFIG`.
  #30's lower-precedence rule accepts it, which is right (the broker-level key is gone). It makes "a writer fights a
  broker rate" (`pr30/fighter.sh`) a race: the fight happens only when the first read is the DYNAMIC kind.
* **Lab fact:** a pair replica dropped while kafka3 was down comes back as `b3/d1/lab-pr30-slow-0.<uuid>-stray`
  (renamed at kafka3's restart, never deleted by 3.7.2). `run.sh`'s reset removes `lab-pr*-stray` now.
