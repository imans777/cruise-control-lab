# PR #17 — changing a running execution's throttles

[imans777/cruise-control#17](https://github.com/imans777/cruise-control/pull/17),
rebased onto PR #26's head (`94fb65a5`) on 2026-10-24 and tested from the worktree
`builds/cc-pr17` (`lab/pr17-head`). Three commits of its own:

1. **replication throttle** — `ReplicationThrottleHelper` becomes thread safe and
   gains `updateThrottleRate(long, Supplier)`; `Executor` exposes the ongoing
   execution's helper and `updateOngoingExecutionReplicationThrottle(long)`.
2. **log dir throttle** — the same for `LogDirThrottleHelper` /
   `updateOngoingExecutionLogDirThrottle(long)`, plus per-broker tracking of the
   value last applied so a partially failed update still restores correctly.
3. **serialization** — the executor holds the replication helper's lock from setting
   a batch's throttles until the batch is marked in progress.

Both parameters land on the **`admin`** endpoint, so nothing here is reachable by a
dry run: every scenario is a real `dryrun=false` execution whose throttle is changed
by a second request while it runs.

```bash
./pr17/cc.sh pr | prdef | base     # which build and config serves :9090
./pr17/run.sh                      # the scenarios, numbered
./pr17/run.sh 4                    # one of them
./pr17/run.sh reset                # clear every throttle, restore the START layout
./pr17/watch.py --mode logdir --update 20971520 --at 45
                                   # follow an execution and change its throttle at t=45s
```

The cluster is the shared `stacked` profile: 3 brokers x 4 log dirs, d1=1663 d2=388
d3=104 d4=59 MB per broker, which gives `rebalance_disk` a 6-move / 3342 MB plan.

## Rebase

PR #17's branch sat on an older `main` (`fc85868e`) and carried an older copy of
PR #26's three commits, so GitHub showed it **CONFLICTING** against its own base.
Rebasing its three own commits onto `94fb65a5` (`git rebase --onto`) conflicted in
`LogDirThrottleHelper` and its test, because #26 had meanwhile rewritten the class:

* #26 moved the record of throttled brokers into a caller-owned
  `LogDirThrottleHelper.AppliedThrottles` (so a throttle it fails to restore can be
  swept later), turned `clearAllThrottles()` into a delegation to a **static**
  `removeThrottles(Admin, Map, String appliedRate, int retries)`, and made the
  config helpers static.
* #17 needs the opposite of a single `appliedRate`: after a partially failed update
  the brokers legitimately hold **different** rates, which is exactly what its
  `_appliedThrottleByBroker` is for.

Resolved by changing #26's static signature from one `String appliedThrottleRate` to
a nullable `Map<Integer, String> appliedThrottleByBroker` — per-broker where #17's
instance path needs it, `null` on `Executor#removeLeftoverLogDirThrottles()`'s sweep,
which deliberately does not check the current value. `alterAndVerifyConfigs` takes
the same map as a nullable out-parameter so it keeps recording what it applied.
`clearAllThrottles()` then retains the applied values of only the brokers #26's
sweep left in the record. The test conflicts were #26's renames (`clearFailures` ->
`stopFailing`) and the extra `AppliedThrottles` constructor argument.

After the rebase: `:cruise-control:jar` builds, `checkstyleMain`, `checkstyleTest`,
`spotbugsMain`, `spotbugsTest` pass, and **102 tests pass, 0 failures** across
`LogDirThrottleHelperTest`, `ReplicationThrottleHelperTest`, `ExecutorTest`,
`ParameterUtilsTest`, `RequestParameterTest`, `ResponseTest`,
`GoalViolationDetectorTest`, `AnomalyDetectorManagerTest`, `SelfHealingNotifierTest`
and `IntraBrokerGoalConfigTest`. The PR is **MERGEABLE** again.

## What the rig proves, and what it cannot

| # | scenario | result |
|---|---|---|
| 1 | raise the replication throttle of a running inter-broker rebalance | **works** — and the request **blocked 35.6 s** |
| 2 | throttle an inter-broker rebalance started WITHOUT one | **works**, and everything is removed at the end |
| 3 | `replication_throttle=0` on a live execution | **accepted, 200**, written to the brokers as a zero quota |
| 4 | raise the log dir throttle of a running disk rebalance | **works, 2 -> 20 MB/s enforced, 10x, measured** |
| 5 | no `log_dir_throttle` at start, an operator value underneath | **works**, and the borrowed value is restored |
| 6 | the no-op paths (no execution, wrong phase) | as described, with one wording wart |
| 7 | validation, and the A/B against the build without the feature | **as documented**; both parameters rejected on the base build |
| 8 | throttle an unthrottled execution, then STOP it | **nothing left behind** — the exposure I expected did not fire |
| 9 | does a dynamic change survive into the next execution? (`prdef`) | **no** — the next execution comes up at `default.replication.throttle` |
| 10 | `log_dir_throttle=null` mid-move, and what `/state` reports | **removed while moving**, state field appears/disappears, re-throttle works |

Review notes: `pr17/review-comments.md`. Integration notes and the corrections the
rebase forces on the PR body: `pr17/integration-notes.md`.

## Scenario 4 — the log dir throttle, raised mid-move

`rebalance?dryrun=false&rebalance_disk=true&log_dir_throttle=2097152`, raised to
20 MB/s 48 s in, with no `default.log.dir.throttle` set so everything on the brokers
came from the two requests:

```
   7s  INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS  0/6  0/3342 MB  futures (  155.2 MB)  [b1=2MB/s b2=2MB/s b3=2MB/s]
  47s  ...                                             0/6  0/3342 MB  futures (  384.0 MB)  [b1=2MB/s b2=2MB/s b3=2MB/s]
 ---- POST admin?log_dir_throttle=20971520  ->  HTTP 200 in 1.1s
      Log dir throttle of the ongoing execution is set to 20971520 bytes/sec
  53s  ...                                             0/6  0/3342 MB  futures (  973.7 MB)  [b1=20MB/s b2=20MB/s b3=20MB/s]
 102s  ...                                             0/6  0/3342 MB  futures ( 3466.4 MB)  [b1=20MB/s b2=20MB/s b3=20MB/s]
 111s  NO_TASK_IN_PROGRESS                                                                   [none set]
  host growth BEFORE the update: 5.75 MB/s   AFTER: 42.99 MB/s
```

* **Enforced, not merely written.** 5.75 MB/s over three brokers moving in parallel
  is 1.9 MB/s each against a configured 2; after the update the same curve runs at
  ~14-20 MB/s per broker, peaking at 59 MB/s across the three. The whole 3342 MB
  plan finished in **111 s** instead of the ~9 minutes it was tracking to.
* **The update reached movements already in flight**, not just the next batch: all
  six tasks were one batch (`num.concurrent.intra.broker.partition.movements` is per
  broker), so there was no next batch to pick it up.
* The brokers' `DYNAMIC_BROKER_CONFIG` showed the new value **within one 5 s sample**
  of the request, and the request itself blocked for only 1.1 s.
* The log reads exactly as designed, one line per step:
  `Setting log dir throttle of 2097152` -> `Updating log dir throttle to 20971520 on
  brokers [1, 2, 3]` -> `Log dir throttle of the ongoing execution is updated` ->
  `Restoring replica.alter.log.dirs.io.max.bytes.per.second on brokers [1, 2, 3]`.
* Afterwards no broker carries the config: a rate Cruise Control introduced is
  removed rather than left at the value it chose, even though it was changed once.
* Confirms the PR #26 finding again: `numFinishedIntraBrokerPartitionMovements`
  stayed **0/6** and `finishedIntraBrokerDataMovement` **0/3342 MB** for the entire
  execution. During an intra-broker execution the host's future-replica bytes are
  the only honest progress signal.

## Scenario 1 — the replication throttle, raised mid-rebalance

`rebalance?dryrun=false&goals=ReplicaDistributionGoal&excluded_topics=big|idle&replication_throttle=6291456&concurrent_partition_movements_per_broker=1`,
raised to 32 MB/s 61 s in:

```
   2s  INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS   [b1=6MB/s]
  25s  ...                                              [b1=6MB/s b2=6MB/s b3=6MB/s]
 ---- POST admin?replication_throttle=33554432  ->  HTTP 200 in 35.6s
      Replication throttle of the ongoing execution is set to 33554432 bytes/sec
  66s  ...                                              [b2=32MB/s b3=32MB/s]
 ...  (the per-round set/clear churn continues, now at 32 MB/s)
  after the execution: no broker has the config; no topic has throttled replicas
  values seen: b1=6291456->33554432  b2=6291456->33554432  b3=6291456->33554432
```

* **It works**: every participating broker moved from 6 to 32 MB/s, the log reads
  `Setting a rebalance throttle of 6291456` -> `Setting a rebalance throttle of
  33554432` -> `Replication throttle of the ongoing execution is updated`, every
  later round set 32 MB/s, and the cluster ended clean on both brokers and topics.
* **The request blocked for 35.6 s** — the finding, see review note 1. One topic and
  three brokers, each paying a describe + alter + verify in the unbatched helper, on
  a Kafka version where a config write is not visible to the next read.
* The throttle configs **oscillate** `[b1] -> [b1,b2] -> [b1,b2,b3] -> [b2,b3] ->
  [b3] -> [none] -> [b1] ...` on a ~45 s cycle, because with
  `concurrent_partition_movements_per_broker=1` each executor round sets the brokers
  one at a time and `clearThrottles` removes them one at a time. A sample that reads
  "no throttle" mid-execution is this churn, not a failure — and it is why the round
  time here is dominated by throttle RPCs rather than by data movement.
* The host byte curve is **not** a usable rate measurement on the inter-broker path
  here: the `hot` replicas sit at `retention.bytes`, so the destination is trimmed as
  fast as it is filled and the directory size hovers (~85 MB) instead of climbing.
  Enforcement of the inter-broker quota is already measured in `HARNESS.md`; what
  this scenario has to show is that the rate on the brokers changes and the execution
  keeps progressing, which it does.

## Scenario 5 — started with no throttle, with an operator's value underneath

`rebalance?dryrun=false&rebalance_disk=true` — no `log_dir_throttle` at all — with
`replica.alter.log.dirs.io.max.bytes.per.second=3145728` set **by hand** on brokers 1
and 3 beforehand and nothing on broker 2. The update asks for 20 MB/s at t=22 s:

```
   2s  INITIALIZING_PROPOSAL_EXECUTION   tasks 0/0  0/0 MB     futures (  906.2 MB)  [b1=3MB/s b3=3MB/s]
   7s  INTRA_BROKER..._IN_PROGRESS       tasks 2/6  1114/3342  futures ( 1274.6 MB)  [b1=3MB/s b3=3MB/s]
  21s  ...                               tasks 2/6  1114/3342  futures ( 1353.8 MB)  [b1=3MB/s b3=3MB/s]
 ---- POST admin?log_dir_throttle=20971520  ->  HTTP 200 in 1.1s
  27s  ...                               tasks 2/6  1114/3342  futures ( 1750.8 MB)  [b1=20MB/s b3=20MB/s]
  77s  ...                               tasks 2/6  1114/3342  futures ( 3435.7 MB)  [b1=20MB/s b3=20MB/s]
  82s  ...                               tasks 2/6  1114/3342  futures ( 3466.4 MB)  [b1=3MB/s b3=3MB/s]
  87s  NO_TASK_IN_PROGRESS                                                           [b1=3MB/s b3=3MB/s]
  host growth BEFORE: 5.71 MB/s   AFTER: 28.54 MB/s
```

* **The "started without a throttle" path works.** The helper held a null rate and had
  throttled nobody, so `updateThrottleRate` skipped its batch-alter branch entirely and
  installed the rate through `setThrottles` on the brokers of the in-progress tasks —
  one log line, `Setting log dir throttle of 20971520 bytes/sec on brokers [1, 3]`, and
  no `Updating` line at all. Before: 2.9 MB/s per broker against the operator's 3.
  After: ~14 MB/s per broker against the requested 20.
* **Only brokers 1 and 3 were throttled, and that is right.** Broker 2 had no operator
  value, so its two moves ran unthrottled and were already **finished at t=7 s**
  (`tasks 2/6`, 1114 MB) — before the update existed. A dynamic throttle can only
  reach what is still moving; the window is the operator's problem, not the code's.
* **The restore honours the borrowed value after an update.** At t=82 s both brokers
  went back to **3145728**, the operator's own rate, not to the 20 MB/s Cruise Control
  had just set and not to nothing. This is the claim most exposed by the rebase: #26's
  restore compares the current value against a single "applied rate", and #17 replaces
  that with a per-broker record (`_appliedThrottleByBroker`) precisely so a rate that
  changed mid-execution still restores. Broker 2, which Cruise Control never touched,
  ends with no per-broker value.

## Why scenario 1 stays slow after the raise — the round cost, measured

Scenario 1, run by hand, raised the question why the execution still took ~7 minutes when the
throttle had been raised 5x. The raise worked; it is simply not what the duration is
made of. From that run's own timeline (`s1-raise-timeline.txt`, 79 samples, 406 s):

```
pre-raise   20.0 -> 50.6 MB in 5 s                      = 6.12 MB/s   (configured: 6 MB/s)
post-raise  197.7 -> 369.7 MB between adjacent samples  = 43.0 MB/s   (configured: 32 MB/s)
new replica dirs appear at t = 21, 138, 215, 292, 367; execution ends at 406
          -> post-raise rounds of 77, 77, 75, 39 s, each containing ~4 s of copying
throttle configs settled on all three brokers in only 22 of 79 samples;
          41 samples caught them mid-set or mid-clear, 16 with none set
```

So the quota was exactly honoured on both sides of the update — 6.12 against 6, and a
whole 85 MB replica inside one 4 s sample against 32. What costs the 406 s is that
with `concurrent_partition_movements_per_broker=1` there is **one executor round per
move**, and every round pays a full `setThrottles` + `clearThrottles` cycle over three
brokers and the topics **one entity at a time**, each with a verification that waits
for Kafka to make the write readable. Hence ~77 s of config work around ~4 s of data.

Run the same scenario with every move in ONE round and the cost is paid once:

```bash
CONC=5 ./pr17/run.sh 1
```

| | CONC=1 (one round per move) | CONC=5 (one round) |
|---|---|---|
| moves | 5 | 4 |
| executor rounds | 5 | 1 |
| total | **406 s** | **136 s** |
| visible structure | 5 x (set 3 brokers / copy / clear 3 brokers) | set 3 brokers (t=2..29), copy, clear (t=85..127) |

In the CONC=5 run the admin request itself blocked for **51.1 s**, and by the time it
returned all four replicas were already at 286 MB — at 6 MB/s per broker the copies had
finished while the update was still verifying its own configs. That is the honest
summary of this PR on the **inter-broker** path on this rig: the feature does what it
says, but the data path is too fast relative to the unbatched config path for a raise
to show up in the total. Where a dynamic raise genuinely pays is the **intra-broker**
path (scenario 4: 10x, clearly measured), because #26's log dir helper is batched and
answers in 1.1 s — or on a cluster whose moves are large relative to the config
overhead.

This is review note 1 seen from the data side: of the CONC=5 run's 136 s, roughly 70 s
is throttle configuration. [#25](https://github.com/imans777/cruise-control/pull/25)
is the fix for both halves.

**A reporting bug of mine that made this worse to read.** The watcher printed

```
host growth BEFORE the update: 2.64 MB/s   AFTER: 0.65 MB/s
```

which says the raise *slowed it down*. It did not: that line averaged the byte curve
over wall clock that is mostly config churn, and a `hot` destination replica sitting at
`retention.bytes` is trimmed as fast as it is filled, so the directory size hovers
instead of climbing. `watch.py` now reports the **peak over one sampling interval** as
the transfer rate and labels the average as not being one.

## Scenarios 2 and 8 — an execution that was started without a throttle

Both on the `slowtick` variant (30 s progress check), because an unthrottled
inter-broker move on this rig is over in seconds and the first attempt at scenario 8
asked its question after the phase had ended — the admin request correctly answered
"no ongoing inter-broker replica movement" at t=11 s, a true answer to a question the
scenario had failed to ask.

**Scenario 2 — throttling it mid-flight works, and the cleanup still happens.**

```
  11s  INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS   [none set]
 ---- POST admin?replication_throttle=33554432  ->  HTTP 200 in 30.3s
  47s  ...                                              [b2=32MB/s b3=32MB/s]
 ... every later round: Setting a rebalance throttle of 33554432
  after the execution: no broker rate, no topic throttled.replicas
```

The helper started with a null rate, so the update both installed the rate and set
the topic-level `leader/follower.replication.throttled.replicas` for the movements in
flight — and the executor removed all of it at the end even though the execution
itself never asked for a throttle.

**Scenario 8 — and stopping it does not leave the throttle behind.**

The exposure I went looking for: `clearThrottles` is called only inside the executor's
round loop, so I expected a stop to strand throttles that an `admin` request had
installed on an execution nobody had throttled — a state unreachable before this PR.
It did not happen:

```
  the update has landed; throttles on the cluster right now:
        broker 2: follower=6291456  leader=6291456
        broker 3: follower=6291456  leader=6291456
        topic hot: follower=5:1,5:2,5:3  leader=5:1,5:2,5:3
  stopping the execution  ->  Proposal execution stopped.   (executor idle after 24s)
  INFO Removing replica movement throttles from brokers in the cluster: [1, 2, 3]
  THROTTLES AFTER THE STOP: brokers clean, topics clean
```

The stop signal is tested at the **top** of the loop, so the round that was in flight
still ran its `clearThrottles` on the way out. **Caveat on how far this goes:** the
stop arrived ~12 s after the update returned, i.e. the round had moved on. A stop that
lands inside the update's own RPCs, and a `kill -9`, are not covered here — those are
PR #30's and PR #15's territory, and `HARNESS.md` already records that a crash strands
replication throttles on every build that has no persisted record.

## Scenario 7 — validation, and the A/B

On the PR build (`./pr17/cc.sh pr`):

```
log_dir_throttle=0        -> 400  Requested log dir throttle must be positive (Requested: 0).
log_dir_throttle=-1       -> 400  same
log_dir_throttle=abc      -> 400  For input string: "abc"
log_dir_throttle=1        -> 200  Log dir throttle is not updated ... no ongoing intra-broker replica movement
replication_throttle=-1   -> 400  Requested replication throttle must be non-negative (Requested: -1).
replication_throttle=0    -> 200  accepted (see review note 2)
both parameters at once   -> 200  one line each
with concurrent_partition_movements_per_broker -> 200  concurrency applied AND the throttle line
```

On the base build (`./pr17/cc.sh base`, PR #26's head) every one of those requests is

```
400  Unrecognized endpoint parameters in ADMIN POST request: [log_dir_throttle]
400  Unrecognized endpoint parameters in ADMIN POST request: [replication_throttle]
400  Unrecognized endpoint parameters in ADMIN POST request: [log_dir_throttle, replication_throttle]
```

so the capability is genuinely new and nothing was being silently ignored before.
Note the base build rejects the **whole** request, so the mixed
`concurrent_partition_movements_per_broker=1&replication_throttle=...` applies
nothing there, while on the PR build it applies the concurrency change.

## Scenario 3 — `replication_throttle=0` on a live execution

```
  21s  INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS   [b1=32MB/s b2=32MB/s b3=32MB/s]
 ---- POST admin?replication_throttle=0  ->  HTTP 200 in 39.4s
      Replication throttle of the ongoing execution is set to 0 bytes/sec
  65s  INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS   [b2=0 b3=0]
  75s  ...                                              [b3=0]
  values seen: b1=33554432  b2=33554432->0  b3=33554432->0
  INFO Setting a rebalance throttle of 0 bytes/sec
  INFO Replication throttle of the ongoing execution is updated to 0 bytes/sec.
```

**0 is accepted and written to the brokers as a quota of zero bytes per second.** Not
"throttle removed", not rejected: `leader.replication.throttled.rate=0` and
`follower.replication.throttled.rate=0` land on the participating brokers while the
movements they list in `throttled.replicas` are in flight, and the response is a
cheerful 200.

This run did **not** stall, and that is luck rather than resilience: the update blocked
for 39.4 s, by which time the round in flight had finished at 32 MB/s, so there was
nothing left for the zero quota to stop. Restoring 32 MB/s let the rest finish (327 s,
dominated by the per-round throttle churn).

**What a zero quota actually does, measured separately** (`./pr17/zeroquota.py 0` —
by hand, no Cruise Control, so the question is about Kafka and not about this PR):

```
  hot-5: leader 3, replicas [3, 2], isr [3, 2] -> adding broker 1
  throttle: 0 bytes/sec on brokers [1, 2, 3]
     0.0s     20.00 MB   b1/d1      <- pre-allocated sparse indexes, not data
    87.1s      0.00 MB   b1/d1
  grew 0.00 MB in 84s = 0.0 KB/s
  assignment now: replicas [3, 2, 1], isr [3, 2]
```

A hard stop: zero bytes in 84 s, the replica never joins ISR, the reassignment stays
pending — and it completes within seconds of the configs being cleared. Since the only
movement timeout in the executor is `_leaderMovementTimeoutMs` (leader actions only),
an inter-broker movement throttled to 0 is waited on indefinitely. See review note 2.

## Scenario 6 — the no-op paths

```
nothing running:
  admin?replication_throttle=33554432 -> 200  Replication throttle is not updated ... no ongoing inter-broker replica movement
  admin?log_dir_throttle=20971520     -> 200  Log dir throttle is not updated ... no ongoing intra-broker replica movement

during an INTRA-broker execution (executor: INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS):
  admin?replication_throttle=33554432 -> 200  Replication throttle is not updated ... no ongoing inter-broker replica movement
  admin?replication_throttle=...&log_dir_throttle=20971520 -> 200
        Replication throttle is not updated to 33554432 bytes/sec since there is no ongoing inter-broker replica movement
        Log dir throttle of the ongoing execution is set to 20971520 bytes/sec
  -> all three brokers at 20971520 while it runs, nothing after it
```

The semantics are exactly as the PR describes, and a mixed request does the half it
can and reports the half it cannot, in one body. The wording, though, is **identical**
whether nothing is running or the wrong phase is running — which is review note 5.

## Two traps this cell hit, both worth remembering

**A plan taken while the model disagrees with the cluster is not a plan.** The first
run of scenario 4 went `GENERATING_PROPOSALS_FOR_EXECUTION` -> `NO_TASK_IN_PROGRESS`
in 8 s with **0 tasks**, and the timeline then said `throttle NEVER SET` — which
reads exactly like "the feature did nothing". The cause was the documented Kafka
3.7.2 stale per-logdir size metric: `big-0` reported `DISK = 0`, every broker's d1
looked 553 MB smaller than it is, and `IntraBrokerDiskUsageDistributionGoal` produced
nothing. `docker compose restart kafka1` + `./elect.sh` + one metric window fixed it.
`require_model_agrees` in `pr17/run.sh` is now a **gate**, and it separates the two
disagreements: a zero-size partition aborts with the remedy, while a mere size lag
(the model trailing live produce and a retention trim) is waited out for up to four
minutes and then noted, because it cannot zero out a 4x imbalance.

**`out=$(cmd)` with a failing `cmd` aborts the script under `errexit`, silently.**
The first version of that gate ran `out=$(./modelcheck.sh 2>&1)` to inspect the
failure it had just detected — and the script exited 1 printing nothing at all, which
looked like the gate itself was broken. `|| true` inside the substitution.
