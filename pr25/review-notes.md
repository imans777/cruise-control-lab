# PR #25 — review notes

Run on the three-broker, four-log-dir Kafka 3.7.2 lab under load, PR head
`7d5c6f48` against `builds/cc-base` at `24a555b6` (the merge base `4ae60250` plus
one build-only commit — `git diff --stat 4ae60250 24a555b6` touches only
`build.gradle`, `buildSrc` and `settings.gradle`). Evidence in `pr25/runs/`,
method in `pr25/README.md`.

The PR is worth merging. Two separate failure modes on `main` were reproduced here
in which a throttled execution either never finishes or leaves the cluster
throttled, and the PR fixes both. The notes below are about how it is presented,
one cost it leaves on the table, and one new stall it introduces — none of which is
a reason to hold it.

Five scenarios were run (1, 2, 3, 6 on both builds; 4 on the PR build; 5 implemented
and not run). Where a claim below says "measured", the run is in `pr25/runs/` and
the method is in `pr25/README.md`.

Everything is reachable from exactly one place — `Executor.interBrokerMoveReplicas()`
builds the `ReplicationThrottleHelper`, `intraBrokerMoveReplicas()` never touches
it, and the helper is inert unless a throttle rate is set — so every number below
comes from a real `dryrun=false` inter-broker rebalance with `replication_throttle`
on the request. No dry run reaches this code.

---

## 1. The description leads on the cost and buries the bug

The title and summary are about batching RPCs. The measured value is elsewhere.

**The batching claim is true and scales as advertised.** 31 moves over 31 distinct
topics in one executor round, same request on both builds:

```
                                   base 24a555b6     PR 7d5c6f48
describeConfigs calls / sends       184 / 184         21 / 21
incrementalAlterConfigs calls        68                 8
resources per request (max)           1                31
10 s verification sleeps             48                 3
config-RPC window                 8 m 08.6 s        36.2 s
executor round, POST -> idle          496 s             43 s
throttles left on the cluster        none              none
```

and the PR's column does not move with the entity count — 21 reads / 8 writes /
3 sleeps / ~36 s for **one** topic and for **thirty-one**, while the base build
goes 24 reads / 8 sleeps / 86 s at one topic to 184 / 48 / 488 s at 31.

**But the half of the PR that matters operationally is the #2385 + `3bb20f52`
verification fix**, and it is mentioned only as "converge throttle verification
when a default replication throttle is set". With one cluster-wide default set
(`kafka-configs --entity-type brokers --entity-default --add-config
leader.replication.throttled.rate=2097152,...` — a normal operator action),
`main` cannot finish `clearThrottles` at all:

```
retry sleeps observed        10 s, 20 s, 40 s, 80 s, 160 s   (5s x 2^n, maxSleepMs = -1)
config RPCs in 5 minutes     7 reads, 1 write  -- it never got past broker 1
executor after 421 s         still INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS
left on the cluster          brokers 2 and 3 still at 16 MB/s, topic idle still throttled
PR, same request             converged in 55 ms; whole round done in 43 s
```

With `maxAttempts = 30` and no cap the budget before it gives up is
`5s x 2^30` ~= **170 years**. For any practical purpose the executor thread does
not come back, the execution never completes, and the cluster stays throttled.

**And the condition is broader than the commit message says.** The same
`configsEqual` branch fires with **no default set anywhere**: on Kafka 3.7.2 a
`describeConfigs` immediately after a successful DELETE returns the key again with
the value that was just deleted —

```
ConfigEntry(name=leader.replication.throttled.rate, value=16777216,
            source=DEFAULT_CONFIG, isReadOnly=true, synonyms=[])
```

— on a cluster whose `--entity-default` section was empty. That one is transient,
so `main` converges by waiting it out (one 10 s sleep per entity, which is most of
what the table above measures); the `--entity-default` one is permanent, so `main`
never converges. Same branch, two very different outcomes, and only the second is
in the description.

**Effort: trivial.** Rewrite the summary to lead on the convergence bug and say
that the inherited-source fix is needed on an ordinary cluster too, not only when
an operator has set a default.

## 2. The first retry backoff is ~10x the thing it waits for, and the PR leaves it

This is the actual root cost, and batching only reduces how many times it is paid.

`ReplicationThrottleHelper` writes a config and re-reads it until the read agrees.
The re-read is issued **44 ms** after the write acknowledgement (ledger timestamps,
`pr25/runs/exec/s1-small-pr-ledger.log`), which on Kafka 3.7.2 is too early, so the
first verification always fails. The retry then sleeps `RETRY_BACKOFF_SCALE_MS x
RETRY_BACKOFF_BASE` = **10 s**.

How long the write actually takes to land, measured with `pr25/configlag.py`:

```
SET leader.replication.throttled.rate   visible on the FIRST read, at t = 1.63 s
DELETE                                  gone on the FIRST read, at t = 1.60 s
```

1.63 s is the `kafka-configs.sh` JVM start, so that is an **upper bound**: the true
propagation is somewhere in (44 ms, 1.63 s]. The sleep is at least six times longer
than the longest it could need, and on the one-topic scenario it is where 51 of the
86 seconds went — with the call counts essentially unchanged (24 vs 21), the entire
86 s -> 35 s improvement is fewer sleeps, not fewer calls.

A first backoff of ~500 ms with the same doubling would have taken `main`'s
one-topic case from 86 s to a few seconds without any batching, and would compose
with the batching rather than compete with it. The PR introduces
`RETRY_BACKOFF_SCALE_MS` as its own constant (5 s) and caps the maximum at 30 s,
so the hard part — having a per-call-site backoff at all — is already done; only
the value is wrong for this call site.

**Effort: one constant, or a follow-up PR.** Worth at least a sentence in the
description, because "we batch so we sleep fewer times" invites the question.

## 3. An unreachable broker parks the executor in the new verification loop

Measured, and not what I expected from reading the diff. `./pr25/run.sh 6` stops
`kafka3` immediately after `setThrottles` has written the rates to all three
brokers, i.e. while `waitForBatchConfigs` is verifying them.

```
INFO  Setting rebalance throttle of 16777216 bytes/sec on 3 brokers for 1 topics (1 replica movements)
INFO  Updating throttle rate on 3 out of 3 brokers
      <kafka3 stopped here>
WARN  Failed to verify config for ConfigResource(type=BROKER, name='3'); will retry      x7
...
TIMED OUT after 422 s -- executor STILL INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS
left on the cluster: brokers 1 and 2 throttled at 16 MB/s; the plan's topic never
                     had its throttled-replicas config written at all
ledger over those 7 minutes: 16 describeConfigs queued, 8 actually sent
```

This is the new strictness working exactly as the comment says — *"Keep the resource
pending: a transient failure must not let an unverified (potentially unthrottled)
config pass silently"* — and the cost is that **one unreachable broker blocks the
whole execution for the full retry budget**, which with `_retries = 30` and the 30 s
cap is about 15 minutes. Nothing else in the round proceeds: the topic throttles are
not written, the moves are not submitted, `/state` just says IN_PROGRESS.

It is a stall, not a deadlock — when `kafka3` came back the pending verification
succeeded, `setThrottles` completed, the topic config was written and the execution
carried on by itself. But a broker that stays down longer than the budget takes the
execution down with it.

`main` under the identical kill does the opposite and ends up worse, which is the
part that settles the trade. `waitForConfigs`'s lambda catches the failed read and
`return false`, which the retry helper reads as "no retry needed", so the
unverifiable config is **silently treated as verified**; the execution carries on,
`clearThrottles` (a sequential per-broker loop) clears brokers 1 and 2, then throws
on broker 3 before the topic loop runs:

```
                              base 24a555b6                     PR 7d5c6f48
set-verification of broker 3  silently passed as verified        kept pending
executor                      failed in 98 s, ERROR +            stalled 422 s+, then
                              "Execution failed"                 recovered by itself
left behind once kafka3 was    broker 3 still throttled AND      nothing
back                           topic idle still 2:1,2:2,2:3
```

So this is a fix, not a regression: `main` is quick and loud and leaves a throttled
broker and a throttled topic behind for good, the PR blocks and then cleans up after
itself. `4b7f3072` ("Retry config verification on read failures instead of treating
them as verified") is doing real work here.

**What I would ask for:** bound the verification by a deadline rather than an
attempt count, and treat "this resource is unreachable" differently from "this
resource has not caught up yet". A broker that cannot be read at all is not going to
verify in 15 minutes; giving up on that one resource (loudly, in the execution's
failure state) while letting the rest of the batch proceed would keep the new
strictness where it earns its keep and drop it where it only costs time.

Related, and worth a line in the PR description either way: in `clearThrottles` the
same unreachable broker is handled the *other* way — skipped with one WARN and never
retried, so it keeps its throttle indefinitely while the execution reports success.
`main` there is a sequential per-broker loop that clears the brokers it reaches and
then throws, leaving the remaining brokers **and every topic** throttled. So for the
clear path the PR leaves strictly less behind than `main`; it is only quieter about
it.

**Effort: medium.** It is a design decision, not a typo.

## 3b. A verification that fails on a VALUE MISMATCH logs nothing at all

Found by hand, not by a scenario, and it is the cheapest fix in this list.

`waitForBatchConfigs` logs only in the `catch` branch:

```java
} catch (ExecutionException | TimeoutException e) {
  ...
  LOG.warn("Failed to verify config for {}; will retry", cf, e);
}
```

So a resource that fails verification because the **read succeeded and the value
disagrees** — the common case — is silently left pending with no log line. Observed
live: a per-broker `follower.replication.throttled.rate` re-added by hand after
Cruise Control had deleted it (source `DYNAMIC_BROKER_CONFIG`, correctly not in
`CONFIG_SOURCES_INHERITED_AFTER_DELETE`) parked the executor for the full 14-minute
budget. What the log showed for those 14 minutes was:

```
DEBUG Config ConfigEntry(name=leader.replication.throttled.rate, value=11111111,
      source=DYNAMIC_DEFAULT_BROKER_CONFIG, ...) resolves from
      DYNAMIC_DEFAULT_BROKER_CONFIG after deletion, skipping comparison
```

repeating every 30 s — i.e. a DEBUG line about the key that was **fine**, and
nothing whatsoever about the key that was blocking. `/state` meanwhile reported
`numFinishedPartitionMovements: 8/8`, `finishedDataMovement: 197/197`,
`numInProgressPartitionMovements: 0` and still
`INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS`, because the executor thread is
inside `clearThrottles`. From the outside this is "the execution is stuck and
nothing is wrong".

One line at WARN naming the resource, the expected value and the observed value and
source would turn a 14-minute mystery into an immediately actionable message —
and it is the same line the operator needs in order to know that *their own* config
change is what CC is waiting on.

**Effort: trivial.** Log the mismatch where the `pendingIter.remove()` does not happen.

## 4. Nit on the same mechanism: `_retries = 30` is a count where a deadline belongs

Folded into item 3, kept separate because it is a one-line change on its own. The
30 s cap is a real improvement over unbounded doubling, but the attempt count was
sized for exponential growth: 30 attempts at up to 30 s is ~15 minutes of executor
thread. If a config is not readable after a minute it is not going to be.

**Effort: trivial.**

## Checked and clean — no action

So it is clear what the silence covers. All on the PR build unless stated.

* **The configs written are identical to `main`'s.** 8 `incrementalAlterConfigs`
  resources on both sides at one topic (3 broker SETs + 1 topic SET + 3 broker
  DELETEs + 1 topic DELETE), 68 on both sides at 31 topics. Same entities, same
  values, and both builds finished with the cluster completely clean.
* **The batched read-modify-write preserves foreign entries.** With `99:1` planted
  on `idle` by hand (a partition that does not exist, so Cruise Control can never
  generate it) and a three-move plan on that topic, sampled every ~3 s:

  ```
  t= 3.2s   99:1
  t=14.2s   0:1,0:2,0:3,1:1,1:2,1:3,5:1,5:2,5:3,99:1
  t=37.3s   99:1
  ```

  Nine of its own entries merged in, only its own removed, order preserved.
* **The wildcard is not rewritten.** `idle` set to `*` by hand and then included in
  the plan: no topic ops were issued at all for it (`Setting throttled replicas on
  ... topics` is absent from the helper log) and it still read `*` afterwards. An
  untouched topic's pre-existing entry (`hot` = `0:1`, not in the plan) was also
  still exactly `0:1` at the end.
* **A 31-topic batch really is one request.** Maximum resources in a single
  `describeConfigs` and a single `incrementalAlterConfigs` is 31, counted out of the
  AdminClient's own response lines.
* **The broker half of the batching does not reduce wire requests, and that is
  Kafka, not the PR.** `KafkaAdminClient.nodeFor()` pins a BROKER config resource to
  that broker, so one batched call over three brokers is still three queued calls
  and three requests on both builds. Worth knowing so the 184 -> 21 figure is not
  read as applying to brokers; it is almost entirely the topic half. The PR's own
  `MAX_RESOURCES_PER_ADMIN_REQUEST` comment already says topic resources are the
  ones routed to a single broker, so this matches the intent.

## Nits

* `setThrottles`'s `if (config == null) { LOG.warn(...); continue; }` is
  unreachable: `batchGetTopicConfigs` puts an entry for every topic it was asked
  about (an empty `Config` for one that no longer exists) and throws for anything
  else. Harmless, but it reads as a case that can happen.
* `waitForBatchConfigs` logs one WARN per unverified resource per attempt. With 31
  topics and the full retry budget that is ~930 lines for one stuck config. Worth
  logging the set once per attempt instead of one line per resource.
* An `InterruptedException` during verification returns `false`, which the retry
  helper reads as "no retry needed", so the configs are treated as verified. `main`
  did the same thing, so it is not a regression — but the new code comments say
  "skipping verification" where the effect is "passing verification".
