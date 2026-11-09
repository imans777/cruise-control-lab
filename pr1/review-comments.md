# PR #1 — review notes

Run on a real three-broker, four-log-dir Kafka 3.7.2 cluster under load, PR head
`273eca63` against its exact merge base `b2bea48e`. Evidence in `pr1/runs/`, method
in `pr1/README.md`. Four items plus one nit; everything else I looked at is listed
at the bottom as checked-and-clean so it is clear what the silence covers.

---

## 1. Scoping also narrows what counts as success

`updateGoalState()` iterates `brokersToBalance()`, so a scoped request is judged
only on the brokers it was given. With one broker put permanently outside the band
(its d4 declared at 600 MB — unbalanceable by exhaustive search, `pr1/bands.py`),
the same cluster in the same minute answers:

```
destination_broker_ids unset  -> VIOLATED   (3/3 dry runs)      base build: VIOLATED
destination_broker_ids=1      -> FIXED      (3/3)               base build: VIOLATED
destination_broker_ids=1,2    -> FIXED      (3/3)               base build: VIOLATED
destination_broker_ids=3      -> VIOLATED   (3/3)               base build: VIOLATED
destination_broker_ids=1,3    -> VIOLATED   (3/3)               base build: VIOLATED
```

The behaviour is right — asking about broker 1 should be answered about broker 1 —
but it changes what `FIXED` means, in two ways worth stating in the new
`REST-APIs.md` section:

- a scoped rebalance can report **FIXED while the cluster is still unbalanced**, so
  anything alerting on goal status (the goal-violation detector included) now has to
  know whether the request was scoped;
- the status stays **binary over the whole scope** — `1,3` is VIOLATED even though
  broker 1 was fixed — so a per-broker answer needs one request per broker.

**Effort: trivial.** Two sentences of documentation; no code change implied.

## 2. `initGoalState` never clears `_balanceUpperThresholdByBroker`

The new acceptance guard reads

```java
if (sourceUtilizationDelta == 0 || !_balanceUpperThresholdByBroker.containsKey(broker)) {
```

so "absent from the map" now means "not mine to balance". But `initGoalState` only
ever `put`s into that map and its lower-limit twin, and `Broker.hashCode()` is the
broker id with `equals` on the id — so an entry left by an earlier, wider request
would match a later scoped one. Today it cannot happen, because
`KafkaCruiseControlUtils.goalsByPriority` goes through
`AnalyzerUtils.getCaseInsensitiveGoalsByName(config)` and a user request gets fresh
goal instances. The guard's correctness now rests on that, where before it rested on
nothing.

```java
_balanceUpperThresholdByBroker.clear();
_balanceLowerThresholdByBroker.clear();
```

at the top of `initGoalState` makes it self-contained and also stops the maps growing
if an instance is ever reused.

**Effort: trivial.** Two lines, and it is the kind of thing a reviewer will ask for
anyway once they notice the guard.

## 3. A task killed mid-flight is reported as completed work

Measured, with a disk and then a broker taken out while a move was in flight (both
runs in `pr1/runs/exec/`). The failure handling itself is good — see the clean list
below — but the accounting is not:

```
disk killed mid-copy:    big-2 on b1 -> DEAD, 0 bytes moved
final log line:          6/6 (100.00%) intra-broker partition movements completed.
                         3297/3297 (100.00%) MB have been moved.

broker stopped mid-copy: big-0 and big-1 on b1 -> DEAD, 0 bytes moved
log line right after:    2/6 (33.33%) completed. 1114/3342 (33.33%) MB have been moved.
final log line:          6/6 (100.00%). 3342/3342 (100.00%) MB have been moved.
```

`ExecutorState.numFinishedMovements()` is `DEAD + COMPLETED + ABORTED`, and
`finishedIntraBrokerDataMovement` is credited the same way, so failed work counts as
moved **by definition**. The only place the truth appears is
`deadIntraBrokerPartitionMovement` in the verbose executor state, which nobody reads
after the execution is over.

This is upstream behaviour, not something this PR introduces. It belongs in this
review anyway because the feature's selling point is *running a disk rebalance
carefully*: serialized executions are much longer (11 minutes here against 20
seconds parallel, and hours on a real cluster), so the chance of a broker or disk
dying inside one is correspondingly higher, and the operator who chose the careful
option is exactly the one who will be told "100%".

**Effort: trivial** for a caveat in the new docs section ("tasks whose disk or broker
fails are counted as finished; check `deadIntraBrokerPartitionMovement`").
**Moderate, and a separate PR**, for the real fix — report dead separately in the
progress line and in the response summary.

## 4. A move that never completes still blocks every other broker

My earlier draft said a stuck broker blocks the rest; the experiments above show
that is wrong for the two obvious failures — a dead disk and a dead broker are both
detected in about 30 seconds and the execution moves on. What remains is the
narrower case: the disk and broker are healthy but the move never finishes.
`waitForIntraBrokerReplicaTasksToFinish()` has no timeout for
`INTRA_BROKER_REPLICA_ACTION` (only `LEADER_ACTION` has
`_leaderMovementTimeoutMs`), and `maybeMarkTaskAsDead` kills an intra-broker task
only when `describeReplicaLogDirs` stops returning info for it. A replica that is
reachable and simply never arrives satisfies neither condition, so the executor
waits indefinitely — and with `rebalance_disk_broker_by_broker=true` nothing else
proceeds, where without it the other brokers would drain.

That failure is real on the versions this PR targets: on Kafka 3.7.x an
`alterReplicaLogDirs` move can park as `isFuture: true` forever while the executor
reports the task in progress (the KAFKA-16297 family; JBOD on KRaft was early access
in 3.7, production-ready in 3.8). This rig hits it regularly. I did not reproduce it
on demand — it is not injectable — so this one is read off the code plus known Kafka
behaviour, unlike item 3.

**Effort: trivial** for a documentation line (one broker that cannot finish stalls
the remaining brokers; `/stop_proposal_execution` is the exit).
**Larger** for a per-task timeout, which is a change to shared executor behaviour
and out of scope here.

## Nit

`REST-APIs.md` line 364 — ten lines above the section this PR adds — says the
intra-broker concurrency is gated by `concurrent_intra_partition_movements`. That
parameter does not exist; the real name is
`concurrent_intra_broker_partition_movements`, which the tables at lines 339 and 624
and this PR's own new text at line 374 all get right. Confirmed live: the wrong name
is a 400 `Unrecognized endpoint parameters`. **Effort: trivial**, one word, in a file
the PR already edits.

---

## Checked and clean — no action

- **Disk dies mid-move.** `chmod 000` on the destination disk of one of broker 1's
  two in-flight moves: that task goes DEAD within ~20 s ("Killing execution for task
  ... because the destination disk is down"), its sibling targeting a healthy disk
  completes normally, the source replica is untouched on d1, and the execution
  advances to brokers 2 and 3 in order.
- **Broker dies mid-move.** `docker compose stop` on the active broker: both of its
  in-flight tasks go DEAD ~30 s later, and the next broker starts immediately. Cruise
  Control reports the broker correctly (`OfflineLogDirsByBrokerId: {'1': ['broker_dead']}`,
  16 offline replicas).
- **Nothing is lost either way, and Kafka finishes the job on its own.** After the
  stopped broker was restarted, Kafka **resumed both abandoned copies** (the future
  replicas grew from 51 → 562 MB and 36 → 562 MB over ~160 s) and landed the broker
  on exactly the layout the plan had asked for — while Cruise Control believed those
  two tasks were dead. Worth knowing when reasoning about what a failed execution
  left behind: the move intent lives in the future-replica directory on disk, not in
  Cruise Control, so a re-plan taken in that window is planning against a layout that
  is about to change underneath it.
- `clear()` really resets the flag: a parallel execution run straight after a
  broker-by-broker one, on the same process, was fully parallel (3 brokers, 6 tasks
  in flight).
- The capacity sanity check is **narrowed, not suppressed**: with an
  under-provisioned broker 1, `destination_broker_ids=1` is still refused.
- `destination_broker_ids` naming a broker that does not exist is properly rejected
  (`Broker [9] does not exist.`); duplicates (`2,2`) are harmless.
- The flag is correctly rejected where it cannot mean anything: without
  `rebalance_disk=true` (400, with a clear message) and on `/proposals` (400,
  unrecognized parameter).
- Scoping works on `GET /proposals` too, matching the yaml the PR edits.

## Dropped from my earlier draft

So nothing looks lost: the (brokers−1) × progress-tick cost of serializing; the
"versions older than 3.9 cannot throttle disk-to-disk moves" sentence (measurably
untrue on 3.7.2, but it only affects the PR description); the absence of any
response field confirming serialization; the five call sites passing a bare `false`
where the PR introduces a named constant for the self-healing one; and the
`destination_broker_ids` naming overload. The measurements behind the first two are
in `pr1/README.md` if a reviewer ever challenges the premise.
