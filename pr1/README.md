# PR #1 — rebalancing disks broker by broker, on a real JBOD cluster

[imans777/cruise-control#1](https://github.com/imans777/cruise-control/pull/1),
head `273eca63`, merge base `b2bea48e`. Run on the `stacked` profile at
`disk.balance.threshold=1.4`, Kafka 3.7.2, three brokers × four log dirs.
`HARNESS.md` is the rig; this file is what this PR's run showed.

```bash
./pr1/run.sh            # the scenarios, numbered
./pr1/cc.sh pr | base   # which build serves :9090
```

The base side is `builds/cc-pr10-base`, which sits on `b2bea48e` — PR #1's exact
merge base — so every difference below is this PR and nothing else. One overlay
serves both sides (`pr1/overlays/overlay-pr1.properties`): the PR adds **no config
key**, only two request parameters.

## What the PR claims, and what the cluster said

| | base `b2bea48e` | PR `273eca63` |
|---|---|---|
| `rebalance_disk=true` | 6 moves, 3342 MB, **brokers 1,2,3** | identical |
| `+ destination_broker_ids=2` | **6 moves, brokers 1,2,3** — inert | **2 moves, 1114 MB, broker 2 only** |
| `+ destination_broker_ids=1,3` | 6 moves, brokers 1,2,3 | 4 moves, 2228 MB, brokers 1,3 |
| `GET /proposals?rebalance_disk=true&destination_broker_ids=2` | 6 moves | 2 moves, broker 2 |
| `rebalance_disk_broker_by_broker=true` | 400 `Unrecognized endpoint parameters` | 200 |
| the flag without `rebalance_disk=true` | 400 unrecognized | 400 `rebalance_disk_broker_by_broker requires rebalance_disk to be set to true.` |
| `/proposals` + the flag | 400 unrecognized | 400 `Unrecognized endpoint parameters in PROPOSALS GET request` |
| an **out-of-scope** broker over capacity | **every** request refused, incl. `destination_broker_ids=3` | only requests whose scope contains it are refused |
| EXECUTION, flag on | n/a | **serial: one broker at a time, 30 s** |
| EXECUTION, flag off | parallel | parallel: **3 brokers, 6 tasks in flight, 20 s** |

Every number above is in `pr1/runs/`. Nothing contradicted the PR description.

## 1. The scope is exact, and the per-broker plan is unchanged

The scoped plan is not merely smaller — it is **byte-identical to that broker's
share of the cluster-wide plan**. Broker 2's three changed log dirs, in the
full run and in the `destination_broker_ids=2` run:

```
/var/lib/kafka/d1   1663.4 MB / 4 rep  ->   548.0 MB / 2 rep
/var/lib/kafka/d3     41.8 MB / 4 rep  ->   594.8 MB / 5 rep
/var/lib/kafka/d4     20.9 MB / 3 rep  ->   583.4 MB / 4 rep
```

That is the useful property for an operator draining one broker at a time: the
end state after scoping to 1, then 2, then 3 is the end state of one cluster-wide
rebalance. It holds because each broker's band is computed from *its own* average
disk utilization (`averageDiskUtilizationPercentage(broker)` in `initGoalState`),
so narrowing the broker set cannot move another broker's thresholds.

**Reading the verdict needs the load tables, not the proposals.** An intra-broker
proposal renders through `brokerId()` only —

```json
{"oldLeader": 2, "oldReplicas": [2, 3, 1], "newReplicas": [2, 3, 1]}
```

— identical source and target, no log dir, and no indication of which of those
three brokers is actually moving a replica. So `pr1/scope.py` diffs
`loadBeforeOptimization` against `loadAfterOptimization` per log dir: a broker is
in the plan iff one of its log dirs changes. That reading works on both builds,
which matters because the base build predates PR #3's log-dir rendering.

## 2. The execution really is serialized, and the timeline shows it

`pr1/execute.py` POSTs the execution **once** and samples
`/state?substates=executor&verbose=true` every second. Same cluster, same plan,
same start layout, flag on vs flag off:

```
broker by broker (30 s)                         parallel (20 s)
b1 |---#=======================|                b1 |----------->>>>>>>>>|
b2 |------------------#========|                b2 |----------->>>>>>>>>|
b3 |---------------------------|                b3 |----------->>>>>>>>>|
   '-' owes work  '#' its tasks completed          '>' tasks in flight
```

and the executor says so itself, in this PR's own new INFO line:

```
13:29:33  Starting 6 intra-broker partition movements.
13:29:33  Executing intra-broker replica movements of broker 1.
13:29:43  2/6 (33.33%) completed. 1114/3342 MB    Executing ... broker 2.
13:29:53  4/6 (66.67%) completed. 2228/3342 MB    Executing ... broker 3.
13:30:03  6/6 (100.00%) completed. 3342/3342 MB
```

Against the control run, which has **no** such line at all, 6 tasks in flight
across all three brokers at once, and one single completion step. Run back to
back on the same Cruise Control process, that control is also the test that
`ExecutionTaskManager.clear()` resets `_intraBrokerMovementsBrokerByBroker`: it
does — the run straight after a broker-by-broker execution was fully parallel.

The scoped execution (`destination_broker_ids=2` + the flag) moved only broker 2,
and landed **exactly** where the dry run said:

```
dry run    d1 548.1   d3 595.0   d4 583.5     brokers 1 and 3: untouched
measured   d1 548.2   d3 595.0   d4 583.5     brokers 1 and 3: untouched, 0 futures
```

## 3. The cost of serializing is the progress tick, not the data

Each broker's 1114 MB moves in well under five seconds here, so the wall time is
set almost entirely by how often the executor looks:

| | wall | steps |
|---|---|---|
| parallel, 10 s tick | **20 s** | 1 |
| broker by broker, 10 s tick (default) | **30 s** | 3 |
| broker by broker, 5 s tick (`execution_progress_check_interval_ms=5000`) | **16 s** | 3 |

`getIntraBrokerReplicaMovementTasks()` is only called from the executor's progress
loop, so the handoff to the next broker cannot happen before the next tick: the
dead time is up to one full tick per broker, i.e. **(brokers − 1) × tick**. With
the default 10 s tick that is 8 minutes of pure handoff on a 50-broker cluster,
whatever the data volume — the one number worth putting in front of a user of this
flag. (5000 ms is a floor: `execution_progress_check_interval_ms=2000` is refused,
and refused as an **HTTP 500 stack trace**, not a 400 — upstream behaviour,
`min.execution.progress.check.interval.ms`.)

A log-dir move can be slowed down, which is how to watch any of this by hand:
`./throttle.sh 2` sets Kafka's own `replica.alter.log.dirs.io.max.bytes.per.second`
to 5 MB/s per broker, measured as **enforced** on 3.7.2 (562.5 MB in 129.6 s, 4.3
MB/s). The full six-move rebalance then takes about 11 minutes broker by broker,
each broker holding the floor for ~3.7 minutes, and because the moves now outlive
the progress tick, `IN_PROGRESS` is populated and the timeline shows the staircase
in flight rather than only at its completion steps. Cruise Control's own
`replication_throttle` cannot do this — see `review-comments.md` item 2.

Note also that broker-by-broker was *faster per move* than parallel here, because
all four "disks" are bind mounts on one APFS volume and six concurrent moves
contend; on real separate spindles parallel would win the wall-clock comparison by
more. The lab cannot measure that, and this is the one number in this file that
would not carry over to real hardware.

## 4. The out-of-scope capacity veto — the sharpest difference

`pr1/capacity-tightcap.json` declares **broker 1** with four 600 MB disks (2400 MB,
so 1920 MB allowed at `disk.capacity.threshold=0.8`) against the ~2120 MB it
really holds. Disks come only from the capacity file (`Broker.java`), so this needs
no change on Kafka's side at all — one CC restart, no data movement.

```
base   rebalance_disk=true                    -> 500  Insufficient disk capacity at broker 1
base   rebalance_disk=true&dest=3             -> 500  Insufficient disk capacity at broker 1   <-- nobody asked about broker 1
base   rebalance_disk=true&dest=2,3           -> 500  Insufficient disk capacity at broker 1
PR     rebalance_disk=true                    -> 500  Insufficient disk capacity at broker 1   (correct: it IS in scope)
PR     rebalance_disk=true&dest=3             -> 200  2 moves, broker 3
PR     rebalance_disk=true&dest=2,3           -> 200  4 moves, brokers 2,3
PR     rebalance_disk=true&dest=1             -> 500  Insufficient disk capacity at broker 1   <-- still refused
```

The last line is the one that makes this trustworthy: the PR **narrows** the sanity
check to the requested brokers, it does not suppress it. On the base build the
refusal also carries `ProvisionStatus.UNDER_PROVISIONED` — "Add at least 1 broker
with a total capacity of 2650.73" — so an operator asking to rebalance broker 3's
disks is told to buy hardware for broker 1.

## 5. Scoping narrows the success criterion, not only the plan

`IntraBrokerDiskUsageDistributionGoal`'s status is decided in `updateGoalState()`,
which iterates `brokersToBalance()` — the method this PR narrows. So a scoped
request is judged only on the brokers it was given. Scenario 8 makes that visible by
putting one broker permanently outside the band: `pr1/capacity-b3stuck.json` declares
**broker 3's d4 at 600 MB** instead of 10000.

That is not a guess. The band is `avg × (1 ± (thr−1)×0.9)` with
`avg = broker total utilization / broker total declared capacity`, and an
intra-broker move changes neither term — so the band, and each disk's admissible
window `[lo × capacity_i, hi × capacity_i]`, are **constants** for the broker, and
feasibility is a packing problem that can be decided exactly. `pr1/bands.py` does it
by exhaustive DFS:

```
broker 3   2304 MB over 30600 MB declared  ->  avg 7.529%   band [4.819%, 10.239%]
  d1  cap 10000   window [481.9, 1023.9] MB   now 1669.4  OVER
  d4  cap   600   window [ 28.9,   61.4] MB   now   24.5  UNDER
  pinned by topics.excluded.from.partition.movement: d4:25 MB
  free replicas: 562, 553, 548, 96, 95, 93, 91, 90, 90
  -> INFEASIBLE (exhaustive): closest miss leaves a disk 4.4 MB below its floor
```

d4 can hold its 24.5 MB of pinned internal replicas, or 24.5 + the smallest movable
replica (90 MB) = 114 MB against a 61 MB ceiling. Nothing in between exists, so
broker 3 can never report success. Brokers 1 and 2 keep four 10000 MB disks and stay
feasible. 600 MB is also chosen so `IntraBrokerDiskCapacityGoal` stays quiet
(24 MB against 600 × 0.8 = 480): shrink d4 far enough to matter in the *balanced*
layout and the capacity goal fails first, which is a different scenario.

Three dry runs per case, same cluster, same minute:

| `destination_broker_ids` | base `b2bea48e` | PR `273eca63` | plan on the PR |
|---|---|---|---|
| unset | VIOLATED ×3 | VIOLATED ×3 | 6 moves, 3342 MB |
| `1` | VIOLATED ×3 | **FIXED ×3** | 2 moves, 1114 MB |
| `1,2` | VIOLATED ×3 | **FIXED ×3** | 4 moves, 2228 MB |
| `3` | VIOLATED ×3 | VIOLATED ×3 | 2 moves, 1114 MB |
| `1,3` | VIOLATED ×3 | VIOLATED ×3 | 4 moves, 2228 MB |

On the base build every plan is the same cluster-wide 6 moves and every status is
VIOLATED, because broker 3 is examined whatever was asked for. On the PR the answer
tracks the scope exactly. Two details worth carrying away:

- **The status is scope-wide and still binary.** `1,3` is VIOLATED even though
  broker 1 was fixed, so a per-broker answer needs one request per broker.
- **VIOLATED still produces a plan that will execute.** `scope=3` is VIOLATED and
  carries 2 moves / 1114 MB; the goal moved what it could and then could not certify
  the result. "VIOLATED" does not mean "nothing will happen".

## 7. What happens when a disk or a broker dies mid-move

`pr1/execute.py --fail disk:<broker>:<dN>` and `--fail broker:<id>` inject the
failure **the moment a task is actually `IN_PROGRESS`** on that broker, read from the
executor's own task list — a timer would race the progress tick and land before the
move started or after it finished. `./pr1/run.sh 9` and `10` wrap the whole cycle
including the restore. Both runs below were broker-by-broker at a 5 MB/s log-dir
throttle, so each move lasts ~110 s and there is room to inject.

**A dead destination disk kills exactly its own task.** `chmod 000` on broker 1's d3
at t=11.1 s, with `big-0` (-> d4) and `big-2` (-> d3) both in flight:

```
big-2  -> DEAD        "Killing execution for task ... because the destination disk is down"
big-0  -> COMPLETED   its future replica on the healthy d4 finished at t=131 s
b1/d1  -> untouched: big-0, big-1, big-2 all still there, nothing lost
d3     -> KafkaStorageException, the partial future replica gone from the report
then   -> broker 2 at t=141 s, broker 3 at t=392 s, order preserved
```

**A dead broker is the same code path, and does not stall the others.** This is the
question broker-by-broker makes sharp, since one broker holds the floor:
`docker compose stop kafka1` at t=11.1 s with `big-0` and `big-1` in flight marked
both tasks DEAD ~30 s later with the *same* "destination disk is down" message
(`describeReplicaLogDirs` returns nothing for an unreachable broker, which is the
only condition `maybeMarkTaskAsDead` tests for an intra-broker task), and
`Executing intra-broker replica movements of broker 2.` in the same tick. Cruise
Control's own view was correct throughout:
`OfflineLogDirsByBrokerId: {'1': ['broker_dead']}`, 16 offline replicas.

**Kafka finishes the abandoned copies by itself.** The finding worth carrying: after
broker 1 was restarted, the two future replicas Cruise Control had written off
**resumed and completed** — 51 → 562 MB and 36 → 562 MB over ~160 s, at the
throttled rate — leaving broker 1 on exactly the layout the plan had asked for. The
move intent lives in the future-replica directory on disk, not in Cruise Control, so
"the task died" does not mean "the move will not happen"; it means it may happen
later, unsupervised. A re-plan taken in that window is planning against a layout
that is about to change underneath it.

**And the progress report hides all of it.** Both runs ended with
`6/6 (100.00%) intra-broker partition movements completed. 3342/3342 (100.00%) MB
have been moved.` — because `ExecutorState.numFinishedMovements()` is
`DEAD + COMPLETED + ABORTED` and `finishedIntraBrokerDataMovement` is credited the
same way. One third of that second run moved zero bytes. The only honest record is
`deadIntraBrokerPartitionMovement` in the verbose executor state, during the
execution. See `review-comments.md` item 3.

## 8. Things worth knowing that are not the PR's fault

- **`IN_PROGRESS` is usually empty for intra-broker moves.** `ExecutorState` is a
  snapshot the executor refreshes once per progress tick, and a move that finishes
  inside one tick is `PENDING` in the snapshot before and `COMPLETED` in the one
  after — never caught in flight. The per-broker `pendingIntraBrokerPartitionMovement`
  / `completedIntraBrokerPartitionMovement` split is the observable; the in-flight
  set only becomes visible when a move outlives a tick (which is why the parallel
  control, with six moves contending, shows `>` and the serial runs do not).
  `pr1/execute.py` reports both and says which it used.
- **The flag is accepted on a dry run and does nothing**, and nothing in the
  response mentions it — no field in `summary`, nothing in the plaintext. The only
  confirmation that an execution will be serialized is the INFO log line, after the
  fact. See `review-comments.md`.
- **`rebalance_disk_broker_by_broker=maybe` is 200 and means `false`.**
  `ParameterUtils.getBooleanParam` is `Boolean.parseBoolean`, so any value that is
  not `true` is silently false — upstream behaviour shared by every boolean
  parameter, but here the silent default is the unthrottled cluster-wide execution
  the user was trying to avoid.
- `destination_broker_ids` is **case-insensitively** named and the uppercase form
  is accepted (`RebalanceParameters.CASE_INSENSITIVE_PARAMETER_NAMES`).

## Reproducing

```bash
./pr1/cc.sh pr                 # or base
./pr1/run.sh 1                 # scope          (dry run, either side)
./pr1/run.sh 2                 # validation     (dry run, either side)
OVERLAY_SRC=pr1/overlays/overlay-pr1-tightcap.properties ./pr1/cc.sh pr
./pr1/run.sh 3                 # out-of-scope capacity veto (dry run)
./pr1/cc.sh pr
./pr1/run.sh 4                 # EXECUTE broker by broker + timeline
./pr1/run.sh 5                 # EXECUTE parallel control (and the clear() test)
./pr1/run.sh 6                 # EXECUTE scoped to broker 2
./pr1/run.sh 7                 # EXECUTE broker by broker at the 5 s tick floor
OVERLAY_SRC=pr1/overlays/overlay-pr1-b3stuck.properties ./pr1/cc.sh pr
./pr1/run.sh 8                 # one broker unbalanceable: FIXED or VIOLATED? (dry run)
./pr1/bands.py                 # which brokers can ever reach FIXED, proven
./pr1/bands.py --sweep 3 d4 200 2000 100    # find capacities that make a broker stuck
./pr1/run.sh 9                 # EXECUTE, then kill the destination disk mid-move
./pr1/run.sh 10                # EXECUTE, then stop the active broker mid-move
./pr1/run.sh reset             # back to the designed START layout

./throttle.sh                  # slow the moves down first, if you want to watch one
./throttle.sh 2                # 5 MB/s per broker -> the run above takes ~11 min
./throttle.sh 4                # off again (it is a dynamic config; it persists)
```

Scenarios 4–7 run a real `dryrun=false` rebalance; 1–3 never do. Each of 4–7
restores the START layout first, which costs about six minutes of broker restarts
and re-pinning — that, not the execution, is what makes a cell slow.
