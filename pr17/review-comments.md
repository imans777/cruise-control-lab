# PR #17 — review notes

> **Status (2026-10-25): all five items are resolved in the PR**, in the commit "Let the
> admin endpoint remove a throttle, and report the one in force", rather than posted as
> comments:
>
> | item | resolution |
> |---|---|
> | 1. sync request blocks for tens of seconds | documented in `REST-APIs.md` and `admin.yaml`; the real fix is #25 (integration note) |
> | 2. `replication_throttle=0` | both parameters accept `null` = remove the throttle; 0 keeps Kafka's meaning (a pause), documented |
> | 3. partial failure not reported | the failure message says the upcoming movements use the new rate while the named brokers keep the old one |
> | 4. rate in force not observable | `ongoingReplicationThrottle` / `ongoingLogDirThrottleByBroker` in the executor state, read live |
> | 5. ambiguous no-op message | the message names the executor state; a removal with nothing to remove says "not throttled" |
>
> Item 5's first implementation had its own instance of the bug it fixed: a second
> `log_dir_throttle=null` answered "there is no ongoing intra-broker replica movement
> (executor state: INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS)". Caught by
> `./pr17/run.sh 10`; the removal methods now return a three-way `DynamicThrottleResult`.
> The text below is the original review, kept for the reasoning.

Run on a real three-broker, four-log-dir Kafka 3.7.2 cluster under load, PR head
rebased onto its base (PR #26's `94fb65a5`) as `03fe95d8`, against that base build.
Evidence in `pr17/runs/`, method in `pr17/README.md`. The feature works, and it
works on movements already in flight — measured 2 MB/s -> 20 MB/s on a live disk
rebalance, enforced within one 5 s sample and the plan finishing in 111 s instead of
~9 minutes. The items below are what I would want addressed or written down; the
checked-and-clean list at the bottom says what the silence covers.

Two things have already been resolved rather than left as comments:

* **The scoping of a dynamic change to one execution** was item 6 of an earlier draft.
  It is not a defect — `_replicationThrottle` is a `final` field of the per-execution
  `ProposalExecutionRunnable`, so the next execution correctly falls back to its own
  parameter or to `default.replication.throttle` (verified on the cluster). It only
  matters where another PR rebuilds a helper from that field, so it has moved to
  `pr17/integration-notes.md` as the note for #15, joined there by the same issue in #9.
* **The indentation nit** on `testDynamicallyUpdatingThrottleRate`'s proposal is
  **fixed** in the branch, folded into the commit that introduced it
  (`e211255f`, with the branch head now `03fe95d8`).
  Worth knowing that the note was half wrong: the same 43-space `100,` appears five more
  times in `ReplicationThrottleHelperTest`, all pre-existing, so the new test was
  consistent with its neighbours. Only the line this PR adds was changed; the other five
  are left alone rather than adding whitespace churn to a feature PR.

---

## 1. The update blocks the HTTP request for tens of seconds, on a SYNC endpoint

Measured, raising a live inter-broker rebalance from 6 to 32 MB/s on a three-broker
cluster with **one** topic in flight:

```
---- POST admin?replication_throttle=33554432  ->  HTTP 200 in 35.6s
```

`admin` is an `AbstractSyncRequest`: the servlet thread does the work. Before this PR
every step of `AdminRequest#handle` was an in-memory setter; these two are the first
that talk to the cluster. `ReplicationThrottleHelper#setThrottles` pays a describe +
alter + **verify** per entity (`waitForConfigs` per broker and per topic), and on
Kafka 3.7.2 a config write is not visible to the next read, so each verification eats
one ~10 s backoff sleep. Three brokers plus one topic = the 35.6 s above.

That scales with the number of topics in flight, and PR #25 measured the same code
path at **496 s for 31 topics** in one executor round. The same cost also dominates the
execution it is throttling, which is worth knowing before anyone concludes the feature
does not work: a 5-move rebalance at
`concurrent_partition_movements_per_broker=1` took **406 s**, of which ~77 s per round
was `setThrottles`/`clearThrottles` over three brokers one entity at a time, around
~4 s of actual copying per round — while the quota itself was honoured exactly
(6.12 MB/s measured against a configured 6, then a whole 85 MB replica inside one 4 s
sample against a configured 32). Putting every move in one round brought the same work
down to **136 s**, of which ~70 s is still throttle configuration. See
`pr17/README.md`, "Why scenario 1 stays slow after the raise". So on a real cluster an
operator raising the throttle of a wide rebalance can have the request hang for
minutes, holding a servlet thread and a `max.active.user.tasks` slot, with no way to
tell whether it is working. The log dir side is unaffected — it is batched by #26 and
answered in **1.1 s** for three brokers in the same lab.

**Suggestions**, in order of preference:

* **Land [#25](https://github.com/imans777/cruise-control/pull/25) first.** Its
  batched `ReplicationThrottleHelper` is this problem's fix: one request per chunk of
  resources instead of one per resource, and the 10 s verification sleeps go from 48
  to 3. The two PRs touch the same class and conflict anyway, so the order is worth
  choosing deliberately. With #25 underneath, this item disappears.
* Failing that, say so in `REST-APIs.md`: the request returns only once the new rate
  is verified on every participating broker and topic, which can take tens of
  seconds.
* Consider whether this belongs on the async request path instead, as the endpoints
  that *start* a throttled execution already are.

**Effort: none in this PR if #25 lands first**; otherwise one documentation
paragraph.

## 2. Accept `null` for "unset", and then 0 can keep meaning 0

Today `requestedReplicationThrottle` rejects only negatives while
`requestedLogDirThrottle` rejects anything below 1, so on the same endpoint:

```
POST /admin?log_dir_throttle=0        -> 400  Requested log dir throttle must be positive
POST /admin?replication_throttle=0    -> 200  accepted
```

and 0 is written to the brokers literally. **Measured** (`pr17/zeroquota.py 0`, by hand
with no Cruise Control: a third replica added to `hot-5` while both rate configs were 0
on all three brokers and the partition was listed in both `throttled.replicas`):

```
     0.0s     20.00 MB   b1/d1      <- pre-allocated sparse indexes, not data
    87.1s      0.00 MB   b1/d1
  grew 0.00 MB in 84s = 0.0 KB/s    replicas [3, 2, 1], isr [3, 2]
```

Zero bytes in 84 s, the replica never enters ISR, the reassignment stays pending — and
it catches up within seconds of the configs being deleted. A zero quota is a hard stop,
not a trickle, and since the only movement timeout in the executor is
`_leaderMovementTimeoutMs` (leader actions only), a movement blocked this way is waited
on indefinitely.

**The proposal: give the parameters an explicit "unset" value, and then 0 is free to
mean 0.** `replication_throttle=null` (and `log_dir_throttle=null`) removes the
throttle from the ongoing execution; 0 keeps Kafka's literal meaning, which makes it a
deliberate **pause** control — today the only way to stop an execution's data movement
is to stop the execution.

This does not invent a concept. `null` *already* means "unset, fall back to the
configured default" inside the executor: `ExecutionConcurrencyManager`'s
`_requested*Concurrency` fields are documented as "(if null, use
{@link #_defaultInterBrokerPartitionMovementConcurrency})" and are reset to null at the
end of an execution. What is missing is only a way to **express** it through the API —
`concurrentMovements` returns null when the parameter is absent and rejects everything
`<= 0`, so no dynamic `admin` setting can currently be reverted either. Adding it here
sets the precedent for those too.

Four implementation notes, since "unset" is not simply assigning null to the field:

* **The field half is trivial**: both helpers' `setThrottles` already return early when
  the rate is null, so upcoming batches stop being throttled by themselves.
* **Removing what is already applied needs a primitive.** On the inter-broker side
  `clearThrottles(completedTasks, inProgressTasks)` removes a broker's rate only when it
  has no in-progress tasks, and the helper cannot otherwise enumerate what it throttled
  — it re-derives everything from task lists. Passing the in-flight tasks as the
  "completed" list works but reads oddly; this is much cleaner on top of
  [#30](https://github.com/imans777/cruise-control/pull/30), whose `AppliedThrottles`
  record is exactly the missing "what have I throttled" state.
* **The intra-broker primitive exists and is almost right**:
  `LogDirThrottleHelper#clearAllThrottles()` already restores each broker's original
  per-broker value — but it also sets `_closed = true`, which would stop the operator
  re-throttling later in the same execution. An unset needs a restore that leaves the
  helper open, with `_closed` reserved for the final restore.
* **Spelling**: `Long.parseLong("")` throws, so an empty value would 400 today. Accept
  the literal `null` (case-insensitively), and document it next to the parameter rather
  than relying on readers to guess.

With that in place, document both meanings in `REST-APIs.md`: `null` removes the
throttle, 0 halts replication for the throttled replicas until the rate is changed
again. **Effort: small**, and smaller still if #30 lands first.

## 3. A failed update is already partially applied, and the response does not say so

Both helpers assign the new rate *before* applying it:

```java
_throttleRate = throttleRate;          // ReplicationThrottleHelper.updateThrottleRate
setThrottles(inProgressProposals.get());
```

```java
_throttleRate = throttleRate;          // LogDirThrottleHelper.updateThrottleRate
...
List<ConfigResource> failedToAlter = alterAndVerifyConfigs(...);
if (!failedToAlter.isEmpty()) { throw new IllegalStateException(...); }
```

If the alter or the verification fails, the request answers 500 while the field has
already changed — so the **upcoming** batches of the same execution will use the new
rate even though the brokers currently moving data keep the old one. That is a
defensible choice (the new rate is what the operator asked for), and the log dir side
handles the restore correctly afterwards thanks to `_appliedThrottleByBroker`. What is
missing is any way for the operator to learn it: the 500 names the brokers that
failed, but the two states — "nothing changed" and "the next batch will differ from
this one" — are reported identically.

**Suggestion.** Say it in the exception message — "the rate for upcoming movements is
now X; brokers [...] still carry the previous rate" — rather than rolling
`_throttleRate` back. The partial state is the defensible behaviour (the new rate *is*
what was asked for, and the log dir side restores correctly afterwards thanks to
`_appliedThrottleByBroker`); the only thing missing is saying so, and the two states
"nothing changed" and "the next batch will differ from this one" currently read
identically. **Effort: trivial** — one message.

## 4. The rate in force is not observable anywhere — and make the shape per broker

`ReplicationThrottleHelper#throttleRate()` is added by this PR and used by **the test
only**; `LogDirThrottleHelper` has no equivalent; and `ExecutorState` reports no
throttle at all. The admin response echoes the value the request asked for, not the
value in force, so after item 3's partial failure the only way to answer "what is this
execution throttled to?" is to read Kafka's dynamic broker configs by hand.

**Suggestion.** Add the current rates to `/state?substates=executor&verbose=true`.

**On "what value does it show once each broker has its own?" — it should be a map from
the start.** Checked both PRs that make that happen, because the answer differs:

* [**#9**](https://github.com/imans777/cruise-control/pull/9) does **not** give brokers
  different rates. `Executor#replicationThrottleBudget()` builds its budget with
  `brokerId -> _replicationThrottle, brokerId -> _replicationThrottle` — per-broker
  *functions* returning one constant. What #9 makes per-broker is the **usage** against
  that cap (`ReplicationThrottleBudget` tracks leader and follower bytes in flight per
  broker), and that is the thing worth showing next to the rate, because it is what
  decides whether the next movement can start. A scalar rate would still be correct.
* [**#13**](https://github.com/imans777/cruise-control/pull/13) is the one that makes
  the values genuinely differ: it moves each broker's follower (leader) throttle towards
  its inbound (outbound) network headroom, so the rate becomes **per broker and per
  direction**.

So the state field should be `{brokerId: {leader: rate, follower: rate}}` from day one,
collapsing to a single pair in the uniform case — a scalar would have to be changed the
moment #13 lands, and `throttleRate()` returning one `Long` would have to change with
it. Topics need no value at all: `leader/follower.replication.throttled.replicas` is a
replica list, so naming the throttled topics/partitions is enough.

**Effort: small**, and it is the natural companion to the feature — an operator who can
change a throttle at runtime will want to read it at runtime. It also gives the no-op
path a way to be unambiguous (item 5).

## 5. The no-op message cannot distinguish "nothing is running" from "wrong phase"

Measured during an intra-broker execution:

```
POST /admin?replication_throttle=33554432
200  Replication throttle is not updated to 33554432 bytes/sec since there is no
     ongoing inter-broker replica movement
```

which is exactly what the code means and exactly what an operator will misread as
"there is no execution, my request was pointless". The same sentence comes back when
the executor is idle. An execution that is in its *leadership* phase, or between the
inter- and intra-broker phases, reads the same way again.

**Suggestion.** One extra clause naming the executor state
(`... since the ongoing execution is in INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS`
/ `... since no execution is in progress`). **Effort: trivial.**

## Checked and clean

* **The serialization claim holds.** Commit 3's `synchronized (throttleHelper)`
  around `setThrottles` + `markTasksInProgress`, plus evaluating the in-progress
  supplier under the helper's lock, closes the window where an update could
  re-throttle a movement whose throttles `clearThrottles` had just removed.
  `assertTrue(Thread.holdsLock(throttleHelper))` inside the supplier in
  `testDynamicallyUpdatingThrottleRate` pins it in a test, which is the right way to
  test that.
* **The intra-broker path does not need the same outer lock, and that asymmetry is
  correct**, not an oversight: `LogDirThrottleHelper#updateThrottleRate` re-applies to
  every broker in `_originalThrottleByBroker` rather than to the brokers of the tasks
  it was handed, so a batch whose throttles are set but which is not yet marked in
  progress is still covered.
* **`_closed` closes the other race.** An update that arrives after
  `clearAllThrottles` is refused rather than re-throttling brokers after the restore,
  and `Executor` additionally nulls the exposed helper when the phase ends.
* **The restore still honours a borrowed operator value after an update** — the
  per-broker `_appliedThrottleByBroker` is what makes this correct where #26's single
  applied rate would not be, and the rebase onto #26 preserved it (see
  `pr17/README.md`, scenario 5).
* **Both parameters are properly plumbed**: added to
  `ChangeExecutionConcurrencyParameters.CASE_INSENSITIVE_PARAMETER_NAMES` and to its
  "nothing requested" guard, so an `admin` request carrying only a throttle is not
  dropped as empty, and `admin.yaml` / `REST-APIs.md` are updated.
* **Neither parameter falls back to its `default.*` config** — deliberate, documented
  in the javadoc, and covered by `ParameterUtilsTest`.
* **No leftover throttles after an ordinary execution whose rate was changed**,
  on either path.
