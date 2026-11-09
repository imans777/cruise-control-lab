# PR #25 on the JBOD lab — batching the throttle config RPCs

[imans777/cruise-control#25](https://github.com/imans777/cruise-control/pull/25)
head `7d5c6f48`, merge base `4ae60250`. The PR is a merge of two upstream PRs —
#2367 (batched throttle config RPCs) and #2385 (throttle verification fix) — plus
one post-merge commit, `3bb20f52`, that makes the verification converge when a
default replication throttle is in play.

The base side is `builds/cc-base` at `24a555b6`, the merge base's child. The only
diff between `4ae60250` and `24a555b6` is `build.gradle` / `buildSrc` /
`settings.gradle` (Maven Central publishing, JFrog removal) — no runtime code —
so no fourth worktree was built. Check that rather than trusting it:
`git -C builds/cruise-control-main diff --stat 4ae60250 24a555b6`.

PR #25 is reachable from exactly one place: `Executor.interBrokerMoveReplicas()`
builds the `ReplicationThrottleHelper` and `intraBrokerMoveReplicas()` never
touches it, and the helper does nothing at all unless a throttle rate is set. So
**no dry run reaches this code**, every scenario here is a real `dryrun=false`
inter-broker rebalance with `replication_throttle` on the request, and the lab's
usual `rebalance_disk` scenarios are irrelevant to it.

## Verdict after five scenarios

Scenarios 1, 2, 3, 4 and 6 were run on both builds (4 on the PR build only;
5 is implemented and not run). The PR does what it says, and the part worth
arguing about is not the batching.

1. **The batching claim holds and scales exactly as advertised.** 31 topics in one
   round: 184 `describeConfigs` -> 21, 68 `incrementalAlterConfigs` -> 8, one
   executor round from 496 s to 43 s. The PR's cost is the SAME for 1 topic and for
   31 (21 reads, 8 writes, 3 sleeps, ~36 s), while the base build's grows with the
   number of entities. Both builds wrote exactly the same configs to exactly the
   same entities and both ended clean.
2. **The real cost on `main` is the verification backoff, not the call count.**
   Kafka 3.7.2 does not make a config write visible to the next `describeConfigs`,
   so the first verification read usually fails and `retry` then sleeps 10 s. `main`
   pays that per entity, serialized; the PR pays it once per phase. On the
   three-broker/one-topic scenario the call counts are nearly identical (24 vs 21)
   and the wall clock is 86 s vs 35 s -- all of it sleeping.
3. **`configsEqual`'s inherited-source fix is needed more widely than the commit
   message claims.** It is described as converging "when a default replication
   throttle is set"; in fact Kafka 3.7.2 returns the just-deleted value labelled
   `DEFAULT_CONFIG` on a cluster with no default at all. Transient there (so `main`
   converges by waiting), permanent with `--entity-default` (so `main` **never**
   converges: measured 10/20/40/80/160 s sleeps, executor still IN_PROGRESS after
   421 s, brokers 2 and 3 left throttled at 16 MB/s, and a 30-attempt budget worth
   ~170 years).
4. **The new strictness has a cost nobody has priced yet, and scenario 6 found it.**
   `waitForBatchConfigs` keeps an unverifiable resource pending on purpose, so one
   broker that goes unreachable during `setThrottles` parks the whole execution for
   the retry budget — measured: 422 s and still IN_PROGRESS, brokers 1 and 2
   throttled, the plan's topic never throttled at all. It recovers by itself when
   the broker returns. `main` has the opposite bug (a failed verification read is
   silently treated as verified), so this is a fix, not a regression — but an
   attempt count is the wrong bound for it; a deadline, plus distinguishing
   "unreachable" from "not caught up yet", would get the strictness without the
   stall.
5. **In `clearThrottles` the same situation is handled the other way**: the
   unreachable broker is skipped with one WARN and never retried, so it keeps its
   throttle while the execution reports success. `main` there clears the brokers it
   reaches and then throws, leaving the rest **and every topic** throttled — so the
   PR leaves strictly less behind, it is only quieter about it. Worth a line in the
   description either way.
6. **Nothing regressed.** Same configs written, same configs removed, cluster clean
   after every run on both builds; the only differences measured were counts and time.

## The rig

```
pr25/
  run.sh        the scenarios, numbered -- ./pr25/run.sh [N|reset]
  cc.sh         which build serves :9090  (pr|base)
  rpcs.py       the AdminClient call ledger: what was called, sent, and batched
  throttles.py  the throttle configs actually on the cluster; also `clean`,
                `watch`, and the cluster-wide `default` lever
  topics.py     48 zero-byte topics, so the batch has something to batch
  log4j2-rpc.properties   AdminClient TRACE -> logs/adminclient.log
  overlays/     one overlay, used by BOTH sides (the PR adds no config key)
  runs/{dry,exec,logs}
```

Three things this PR forced into the rig that no earlier PR here needed:

**An RPC ledger.** The claim is a count of AdminClient calls, and nothing in
Cruise Control reports one. `pr25/log4j2-rpc.properties` turns
`org.apache.kafka.clients.admin.KafkaAdminClient` up to TRACE and routes it to its
own appender, and `pr25/rpcs.py` counts three line kinds from it: `Queueing
Call(callName=...)` (a queued call), `Sending <Request>... to <node>` (a wire
send, again on a retry) and `Call(...) got response <X>Data(...)` (which names
every resource in the batch). The dedicated appender matters: every appender in
the shared lab config carries a `BurstFilter` at `level=WARN`, which rate-limits
WARN *and everything below it* to 20 events/s and would silently drop the TRACE
lines being counted.

**Counting calls *and* wire sends, because they are not the same number.**
`KafkaAdminClient.nodeFor()` routes a BROKER config resource to that broker, so
one batched `describeConfigs` over three brokers is one API call but **three**
queued calls and three wire requests, while one over 48 TOPICS is a single call
and a single request (topic resources share a `LeastLoadedNode`). The batching win
is therefore structurally different on the two entity types, and the PR's own
`MAX_RESOURCES_PER_ADMIN_REQUEST = 500` comment ("requests for TOPIC resources are
routed to a single broker") is about the topic half only.

**Sampling the cluster's throttle configs while the execution runs.** The moves in
these scenarios are deliberately zero-byte, so they finish inside one progress
tick and the end state cannot show that throttles were ever applied — by the time
you look, Cruise Control has correctly removed them. `./pr25/throttles.py watch`
polls every ~3 s (two `kafka-configs.sh` calls, one per entity type, which is the
cadence) and writes JSON lines.

## Driving it by hand

The cluster is left at the designed START layout with Cruise Control warm on the PR
build and no throttle config anywhere, so any of this can be typed straight in.

```bash
./pr25/run.sh prep            # leave the cluster UNBALANCED with a plan ready to run
./pr25/run.sh reset           # and put it all back
./pr25/run.sh                 # the menu
cat cc/.running-build         # which build is answering :9090
./pr25/cc.sh pr | base        # switch sides (CC restart, ~10 s, model warms in ~2 min)
./pr25/throttles.py           # the four throttle keys, as Kafka holds them
```

**To watch one execution's throttle traffic yourself**, which is the whole method
in four lines:

```bash
off=$(./pr25/rpcs.py offset)              # mark the ledger BEFORE the run
python3 pr29/displace.py hot:3 idle:2     # make an inter-broker imbalance
#   ... wait for a dry run to offer moves (the model needs ~2 min) ...
curl -s -X POST "http://localhost:9090/kafkacruisecontrol/rebalance?dryrun=false\
&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big\
&replication_throttle=16777216&concurrent_partition_movements_per_broker=10"
./pr25/rpcs.py timeline "$off"            # every config RPC, with the 10 s sleeps
./pr25/rpcs.py count "$off"               # the totals
```

Three things to know before you do:

* **`./pr25/rpcs.py offset` first, always.** `logs/adminclient.log` is append-only
  and shared by every run (it is currently ~200k lines, most of it AdminClient
  retries from the scenario 6 broker kills), so a count without an offset is a
  count of the whole session.
* **A 10.0 s gap in `timeline` is one verification backoff**, and that is the unit
  everything here is denominated in. A 5.1 s gap is just the executor's progress
  tick.
* **`./pr25/throttles.py watch <seconds> <file>`** is how to see throttles that only
  exist mid-execution. The moves in these scenarios are zero-byte, so by the time
  an execution is over the correct answer is "nothing is throttled".

**To reproduce the convergence bug by hand** (the headline finding), on the base
build:

```bash
./pr25/cc.sh base
./pr25/throttles.py default 2097152    # one cluster-wide default, the operator action
#   ... run the execution above ...
./pr25/throttles.py                    # brokers stay throttled; /state stays IN_PROGRESS
./pr25/throttles.py default off        # and this un-sticks it
```

`./pr25/run.sh reset` puts everything back: deletes any `thr-*` topics, clears every
throttle including the cluster default, re-pins every replica to its designed log
dir, waits out Kafka 3.7.2's retention stall and re-elects the preferred leaders.
Run it before handing the cluster back to any other scenario.

## Measuring the throttle, and why it is 16 MB/s

`replication_throttle=16777216` on every scenario. The value is high on purpose:
this PR changes the config path, not the data path, so the only job the number has
is to let the moves finish. The floor below which a throttled move never finishes
at all is `throttle >= 6 x C x W` (measured, HARNESS.md) — with three concurrent
`hot` moves at `W = 500 KB/s` that is 9 MB/s, so 4 or 8 would risk the truncation
sawtooth and a scenario that hangs for a reason that has nothing to do with PR #25.

## The state the lab was in when this started

Worth writing down, because two of them would have been read as findings:

* **Leftover inter-broker throttles from an earlier session.**
  `leader/follower.replication.throttled.rate=2048000` on all three brokers and
  `leader/follower.replication.throttled.replicas=5:1,5:2,5:3` on topic `hot`
  (recorded in `runs/leftover-throttles-before.json`). That is residue from the
  throttle-floor measurement in HARNESS.md, not from Cruise Control: the values do
  not match any execution in the logs. They were cleared before measuring —
  every scenario here reads those same four keys.
* **The cluster was left displaced**, 22/17/13 replicas per broker, which is
  `pr29/run.sh 10`'s set-up. That is convenient here (an inter-broker rebalance
  needs an imbalance) but it is not the designed START layout.

## What the lab can check, and how

| the PR's claim | the lab's independent measurement |
|---|---|
| fewer AdminClient config calls | `pr25/rpcs.py`, from the AdminClient's own TRACE ledger |
| the same configs end up on the cluster | `pr25/throttles.py`, read from Kafka with `kafka-configs.sh` |
| the throttles are all removed afterwards | the same, after the execution |
| a batch really is one request | the `resources` / `max per request` columns, counted out of the responses |
| verification converges | the 10 s gaps in `pr25/rpcs.py timeline` — one gap is one retry sleep |

## 1 — one ordinary inter-broker rebalance  (`./pr25/run.sh 1`)

Three zero-byte `idle` replicas, one topic, three brokers, one executor round,
`replication_throttle=16777216`. Both sides ran the identical request and both
left the cluster with no throttle config at all afterwards.

| | base `24a555b6` | PR `7d5c6f48` |
|---|---|---|
| `describeConfigs` calls | 24 | 21 |
| `incrementalAlterConfigs` calls | **8** | **8** |
| `listTopics` calls | 2 | 3 |
| config RPC lines in the ledger | 96 | 87 |
| **10 s verification backoff sleeps** | **8** | **3** |
| **wall clock, first config RPC to last** | **86.0 s** | **35.4 s** |
| throttles left behind | none | none |

**The call counts barely move, and that is the real shape of this PR.** Eight
`incrementalAlterConfigs` on both sides — three broker SETs, one topic SET, three
broker DELETEs, one topic DELETE — because `KafkaAdminClient.nodeFor()` routes a
BROKER config resource to that broker, so "one batched call for all brokers" is
still three queued calls and three wire requests. With a single topic in the
proposal there is nothing else to batch. What changes is **when the verification
sleeps**:

```
base   read b1 -> write b1 -> verify b1 (fails) -> SLEEP 10s -> verify b1 (ok)
       read b2 -> write b2 -> verify b2 (fails) -> SLEEP 10s -> verify b2 (ok)
       read b3 -> write b3 -> verify b3 (fails) -> SLEEP 10s -> verify b3 (ok)
       read topic -> write topic -> verify ...                 30.4 s for setThrottles

PR     read b1,b2,b3 -> write b1,b2,b3 -> verify all (2 of 3 fail) -> SLEEP 10s
       -> verify the rest (ok) -> read topic -> write -> verify  10.2 s
```

**Why a verification fails at all** — this is a Kafka property, not a Cruise
Control one, and it is what the whole PR is about in practice. On Kafka 3.7.2 a
config write that `incrementalAlterConfigs` has already acknowledged is usually
NOT yet visible to the next `describeConfigs`, so the first verification read
fails and the retry sleeps `scale x base` = 5 s x 2 = **10 s** before reading
again (`CruiseControlMetricsUtils.retry(fn, 30)`). Batching does not make Kafka
faster; it means that one 10 s sleep covers every resource in the batch instead of
one resource. `./pr25/configlag.py` measures the lag directly.

## 2 — 48 topics, one round  (`./pr25/run.sh 2`)

48 one-partition RF=2 topics with no data, all pinned to brokers 1 and 2, which
leaves broker 3 at 17 replicas against a mean of 49.3 and a band of [44.8, 54.3].
`ReplicaDistributionGoal` answers with **31 inter-broker moves over 31 distinct
topics**, and `concurrent_partition_movements_per_broker=60` puts all 31 in ONE
executor round — so `setThrottles` is called once with 3 brokers and 31 topics,
and `clearThrottles` once with the same.

This is the case the PR is for, and it is also the case that shows the cost is
time, not calls.

| | base `24a555b6` | PR `7d5c6f48` |
|---|---|---|
| `describeConfigs` calls / wire sends | **184 / 184** | **21 / 21** |
| `incrementalAlterConfigs` calls | **68** | **8** |
| resources carried by those reads | 184, **one per request** | 171, **up to 31 per request** |
| resources carried by those writes | 68, one per request | 68, **up to 31 per request** |
| 10 s verification sleeps | **48** | **3** |
| config RPC window | **8 m 08.6 s** | **36.2 s** |
| `setThrottles` alone | **~225 s** | **10.8 s** |
| executor round, POST to NO_TASK_IN_PROGRESS | **496 s** | **43 s** |
| throttles left on the cluster | none | none |

**The number that makes the case is not the ratio, it is that the PR's column is
the same as its scenario 1 column.** 21 `describeConfigs`, 8
`incrementalAlterConfigs`, 3 sleeps, 87 config RPC lines, ~36 s — identical for
one topic and for thirty-one. The base build's cost scales with the number of
entities (1 topic: 24 reads, 8 sleeps, 86 s; 31 topics: 184 reads, 48 sleeps,
488 s); the PR's is flat, because every resource of one type rides in one request
and one 10 s backoff covers the whole batch.

Two details worth having in the review:

* **A 31-topic batch really is one request.** The `resources` column is counted out
  of the AdminClient's response lines, and the maximum resources in a single
  request is 31 for both the reads and the writes. The broker side is still three
  requests on both builds (`nodeFor()` pins a BROKER resource to its broker), so
  the 184 -> 21 reduction is almost entirely the topic half.
* **Nothing else changed.** 68 `incrementalAlterConfigs` **resources** on both
  sides — 31 topic SETs + 3 broker SETs, 31 topic DELETEs + 3 broker DELETEs —
  so the two builds write exactly the same configs to exactly the same entities,
  and both finished with the cluster clean.

## 3 — a cluster-wide default replication throttle  (`./pr25/run.sh 3`)

The scenario the PR's two verification commits are about, and the only one here
that is a bug rather than a cost. An operator sets one cluster-wide cap instead of
per-broker ones:

```
kafka-configs --entity-type brokers --entity-default --add-config \
  leader.replication.throttled.rate=2097152,follower.replication.throttled.rate=2097152
```

Cruise Control then writes its own per-broker rate (16 MB/s here) over the top,
and on completion DELETEs it. After that DELETE the key does not disappear:
`describeConfigs` returns it again with the inherited source and a non-null value.
`configsEqual` on the base build forgives an inherited value only when the source
is `STATIC_BROKER_CONFIG`, so it compares that value against the expected `null`,
concludes the delete has not taken effect, and retries — and
`CruiseControlMetricsUtils.retry(fn, 30)` backs off `5s x 2^n` with
`maxSleepMs = -1`, i.e. **uncapped**.

The retry is the damage. Measured on both sides with the same request, 4 zero-byte
moves over 2 topics:

| | base `24a555b6` | PR `7d5c6f48` |
|---|---|---|
| verification of the broker DELETE | **never converges** | converges in **55 ms** |
| what the PR logs instead | — | `Config ConfigEntry(... source=DYNAMIC_DEFAULT_BROKER_CONFIG ...) resolves from DYNAMIC_DEFAULT_BROKER_CONFIG after deletion, skipping comparison` |
| retry sleeps actually observed | **10, 20, 40, 80, 160 s** | 3 x 10 s, cap 30 s |
| config RPCs in the first 5 minutes of the clear | **7 reads, 1 write** — it never got past broker 1 | 22 reads, 8 writes, all of it over in 35 s |
| executor state after 421 s | still `INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS` | `NO_TASK_IN_PROGRESS` after 43 s |
| left on the cluster | **brokers 2 and 3 still at 16 MB/s, and topic `idle` still throttled** | nothing |

`maxAttempts` is 30 and the sleep doubles from 10 s with no cap, so the budget
before `main` gives up and throws is `5s x (2^30)` ≈ **170 years**. For every
practical purpose the executor thread does not come back, the execution never
completes, and the throttles stay on the cluster — on an operator action (one
cluster-wide default throttle) that is a normal thing to have done.

**And the fix is needed more widely than the commit message says.** `3bb20f52` is
described as converging "when a default replication throttle is set", but the same
code path fires with **no default set anywhere**: scenario 1 on the PR build logged

```
Config ConfigEntry(name=leader.replication.throttled.rate, value=16777216,
  source=DEFAULT_CONFIG, isReadOnly=true, synonyms=[])
  resolves from DEFAULT_CONFIG after deletion, skipping comparison
```

on a cluster whose `--entity-default` section was empty — Kafka 3.7.2 hands back
the value that was just deleted, labelled `DEFAULT_CONFIG`. That one is transient,
so `main` converges by waiting it out (one 10 s sleep per entity, which is most of
what scenario 1 and 2 measure); the `--entity-default` one is permanent, so `main`
never converges at all. Same branch, two very different outcomes.

## 4 — pre-existing throttle configs  (`./pr25/run.sh 4`)

Two halves, both on the PR build.

**The wildcard, on a topic that IS in the plan.** `idle` set to `*` by hand, then a
five-move plan on `idle`: the helper issued **no topic ops at all** (no
`Setting throttled replicas on ... topics` line in its log, and only 17 reads / 6
writes in the ledger — the 6 being three broker SETs and three broker DELETEs), and
`idle` still read exactly `*` afterwards. Correct: `*` already throttles every
replica, so there is nothing to add.

**A foreign entry, through the merge.** The first attempt was wasted and the reason
is worth writing down: the marker was planted *before* `pr29/displace.py` ran, and
`kafka-reassign-partitions.sh --verify` **deletes throttle configs** for the topics
it verifies, so the marker was gone before Cruise Control read anything (now a
section in HARNESS.md). Planted *after* the displacement instead — `99:1` on `idle`,
a partition that does not exist so the helper can never generate it — against a
three-move plan on that topic, sampled every ~3 s:

```
t= 3.2s   99:1
t=14.2s   0:1,0:2,0:3,1:1,1:2,1:3,5:1,5:2,5:3,99:1
t=37.3s   99:1
```

Nine of its own entries merged in, only its own removed, sorted order kept. The
batched read-modify-write is faithful.

`hot`, which was NOT in either plan, kept its hand-planted `0:1` untouched
throughout — so the scenario covers an in-plan wildcard, an in-plan foreign entry,
and an out-of-plan topic.

## 5 — implemented, not yet run

`./pr25/run.sh 5` — a participating topic deleted mid-execution. Both builds
special-case a topic that disappears, but base asks `topicExists()` (one
`listTopics`) per failing topic while the PR fetches the list once per batch; the
`listTopics` column in the ledger is where that difference shows. Not run.

## 6 — a broker down mid-execution  (`./pr25/run.sh 6`)

INTRUSIVE: stops and restarts `kafka3`. Written to stop the broker as soon as all
three brokers are confirmed throttled — which, because of the 10 s verification
sleep, lands *inside* `setThrottles`'s verification rather than in
`clearThrottles`. That turned out to be the more interesting place for it.

**PR build.** The broker died while `waitForBatchConfigs` was verifying the rates:

```
INFO  Setting rebalance throttle of 16777216 bytes/sec on 3 brokers for 1 topics (1 replica movements)
INFO  Updating throttle rate on 3 out of 3 brokers
      <kafka3 stopped>
WARN  Failed to verify config for ConfigResource(type=BROKER, name='3'); will retry    x7
TIMED OUT after 422 s -- executor STILL INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS
```

| | |
|---|---|
| left on the cluster | brokers 1 and 2 throttled at 16 MB/s |
| the plan's topic | **never got its throttled-replicas config at all** |
| config RPCs in those 7 minutes | 16 `describeConfigs` queued, 8 actually sent |
| after `kafka3` came back | pending verification succeeded, `setThrottles` finished, topic config written, execution resumed and completed on its own |

This is the new strictness doing exactly what its comment says — *"Keep the resource
pending: a transient failure must not let an unverified (potentially unthrottled)
config pass silently"* — and the price is that **one unreachable broker blocks the
entire execution for the retry budget**, ~15 minutes with `_retries = 30` and the
30 s cap. A stall, not a deadlock: it recovers if the broker returns inside the
budget.

**Base build, same kill at the same point.** It does the opposite and ends up worse:

```
      <kafka3 stopped>
INFO  Removing replica movement throttles from brokers in the cluster: [1, 2, 3]
      (DEBUG "Removing ... on broker 1", "... on broker 2" -- and nothing for 3)
ERROR User task ...: Executor got exception during execution
INFO  Execution failed: ... total time used: 125601ms.. Exception: null
      executor returned to NO_TASK_IN_PROGRESS after 98 s
```

`waitForConfigs`'s lambda catches the failed verification read and returns `false`,
which the retry helper reads as "no retry needed" — so the unverifiable broker-3
config is **silently treated as verified** and the execution carries straight on.
Then `clearThrottles`, a sequential per-broker loop, clears brokers 1 and 2, hits
broker 3's read, and throws out of the method before the topic loop runs.

| | base `24a555b6` | PR `7d5c6f48` |
|---|---|---|
| set-verification of the dead broker | silently passed as verified | kept pending, retried |
| executor | failed in 98 s, `ERROR` + `Execution failed` | stalled 422 s+, then recovered when the broker returned |
| **left behind once `kafka3` was back** | **broker 3 still throttled at 16 MB/s AND topic `idle` still `2:1,2:2,2:3`** | **nothing** |

So the trade is latency for a correct end state, and the end state is the half that
matters: `main` is quick, loud and leaves a throttled broker and a throttled topic
behind for good; the PR blocks for the retry budget and then cleans up after itself.
What to ask for is a **deadline** instead of an attempt count, not the old
behaviour back.

(Nit spotted in passing, pre-existing: `Execution failed: ... Exception: null` —
the failure is logged with the exception's `getMessage()`, which is null here, so
the one line an operator would grep for carries no cause.)
