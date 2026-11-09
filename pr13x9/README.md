# PR #13 x PR #9 — the throttle adjuster and the throttle-aware strategy, together

* PR #13: [imans777#13](https://github.com/imans777/cruise-control/pull/13), upstream
  [#2459](https://github.com/cruise-control-for-kafka/cruise-control/pull/2459). It sets each
  broker's replication throttle from its network headroom and never lets it drop below what the
  in-flight movements need. Only the max throttle caps it.
* PR #9: [imans777#9](https://github.com/imans777/cruise-control/pull/9). It is a strategy that
  starts a movement only if its write rate fits the throttle of every broker side it goes through.

## The builds

| worktree | branch | what |
|---|---|---|
| `builds/cc-pr13-pr9` | `lab/pr13-pr9` | upstream #2459 + PR #9's 5 commits cherry-picked + an import fixup + **the admission wiring** (`8cecf2a7`) |
| `builds/cc-pr13-pr9-asis` | `lab/pr13-pr9-asis` | the same without the wiring (`2ba92326`) |

Cherry-picking PR #9 onto #13 conflicts only in `Executor` imports. The wiring is "E", the follow-up
posted on PR #9 (issuecomment-6399462813). While the adjuster is on, `replicationThrottleBudget()` budgets
each broker side against the adjuster's headroom instead of the constant `replication_throttle`, which is
`ConcurrencyAdjuster#admissionInputs` → `initialReplicationThrottles`, clamped to min..max. It charges each
movement #13's need, `max(2 x W, escalated)`, with margin 0. With the adjuster off, PR #9's own path
(constant throttle, 0.2 margin) is unchanged. Neither branch is pushed.

Unit tests on `lab/pr13-pr9`: ConcurrencyAdjuster 17, ExecutionTaskPlanner 10, ReplicationThrottleBudget 9,
PartitionWriteRateCache 2, ExecutionTaskManager 1, ConcurrencyConfig 16, ExecutionUtils 3, ParameterUtils
15, LoadMonitor 11 and AbstractKafkaSampleStore 4 all pass, and checkstyle is clean. ReplicationThrottleHelperTest
12/12 on an idle machine. In two earlier runs during lab load, a different test failed in `setUp` each time, because the
embedded broker did not start within 60 s.

Since 2026-10-26 the `off` and `on` modes also run `builds/cc-mixed`, the code pushed to fork PR #9. The runs
below used `builds/cc-pr13-pr9` at `8cecf2a7`, whose wiring differs only by a helper extracted for a unit test.
`./pr13x9/run.sh converge both` also runs on `mixed`, where broker 3 has its normal capacity; its files are
tagged `converge-mixed-...`.

Hand testing: `./pr13x9/cc.sh mixed` runs fork PR #9's stacked head (`builds/cc-mixed`, branch
`lab/mixed-pr13-pr9`): the adjuster on, the throttle-aware strategy by default, normal broker capacity.

## The arms

One build, four switches. With the adjuster off and the default strategy, the combined build *is* main.
The as-is build adds the fifth arm.

| arm | PR #13 adjuster | PR #9 strategy | CC (`./pr13x9/cc.sh`) |
|---|---|---|---|
| none | off | no | `off` |
| p9 | off | yes | `off` |
| p13 | on | no | `on` |
| both | on | yes, wired to #13 | `on` |
| asis | on | yes, not wired | `asis` |

## Scenario 1 — hot moves converging on a small broker (`./pr13x9/run.sh converge <arm>`)

Broker 3 is declared at NW_IN 3500 KB/s (`capacity-x9.json`). Every hot replica is taken off it, and a
ReplicaDistributionGoal rebalance with `destination_broker_ids=3` and `concurrent_partition_movements_per_broker=5`
then moves 3–4 `hot` partitions back onto it, each at ~500 KB/s and needing ~1 MB/s. Broker 3's inbound headroom is
0.8 × 3500 KB/s minus what it already receives, about 1–2 MB/s: room for one movement at its need.
`nic.py` reads the brokers' real NIC counters (`/sys/class/net/eth0`) every 3 s.

* **Case A**, `replication_throttle` = 6 MB/s, too high for broker 3:

| run | moves done | started per call | b3 F throttle mean / peak (MB/s) | b3 in mean/p95/max (MB/s) | > 0.8 target | > capacity | escalations |
|---|---|---|---|---|---|---|---|
| converge-none-6291456 | 4/4 in 111 s | max 4 | 5.0 / 6.0 | 4.24 / 7.79 / 7.80 | 64% | 64% | 0 |
| converge-p9-6291456 | 4/4 in 156 s | max 4 | 5.2 / 6.0 | 3.90 / 8.48 / 10.63 | 60% | 50% | 0 |
| converge-p13-6291456 | 4/4 in 173 s | max 4 | 3.7 / 6.0 | 3.60 / 6.08 / 6.88 | 71% | 66% | 0 |
| converge-asis-6291456 | 4/4 in 186 s | max 4 | 3.7 / 6.0 | 3.74 / 5.40 / 7.54 | 78% | 70% | 1 |
| rerun-converge-both-6291456 | 4/4 in 592 s | max 1 | 1.2 / 6.0 | 2.21 / 3.40 / 3.99 | 30% | 4% | 0 |

  The first run with both wired, before the settled reset, took 673 s at one movement per call and was above
  capacity 8% of the time.

* **Case B**, `replication_throttle` = 400 KB/s, below the partitions' write rate:

| run | moves done | started per call | b3 F throttle mean / peak (MB/s) | b3 in mean/p95/max (MB/s) | > 0.8 target | > capacity | escalations |
|---|---|---|---|---|---|---|---|
| converge-none-409600 | 0/4, stopped at 664 s | max 4 | 0.4 / 0.4 | 0.54 / 1.02 / 1.41 | 0% | 0% | 0 |
| rerun-converge-p9-409600 | 0/4, stopped at 665 s | max 1 | 0.4 / 0.4 | 0.55 / 1.00 / 1.37 | 0% | 0% | 0 |
| rerun-converge-both-409600 | 4/4 in 161 s | max 2 | 1.8 / 2.2 | 2.24 / 3.38 / 3.71 | 38% | 4% | 0 |

  The p9 and both rows are reruns: the first runs followed a broker restart (see Traps). The "done"
  counts of stopped runs exclude the rollback the stop triggers.

## Scenario 2 — a client traffic surge on broker 3 mid-execution (`./pr13x9/surge.sh surge <arm>`)

Scenario 1 at `replication_throttle` = 2 MB/s. While the movements run, a producer adds 2 MB/s for 300 s to
`burst`, a one-replica topic on broker 3, so broker 3's inbound headroom drops to ~0. Part of broker 3's
inbound above capacity is that surge itself, which no setting controls.

| run | moves done | started per call | b3 F throttle mean / peak (MB/s) | b3 in mean/p95/max (MB/s) | > 0.8 target | > capacity | escalations |
|---|---|---|---|---|---|---|---|
| surge-p9-2097152 | 3/3 in 237 s | max 3 | 1.8 / 2.0 | 5.37 / 9.87 / 12.19 | 94% | 86% | 0 |
| surge40-p13-2097152 | 4/4 in 180 s | max 4 | 3.2 / 5.0 | 5.18 / 9.69 / 10.36 | 76% | 72% | 1 |
| surge-both-2097152 | 4/4 in 714 s | max 1 | 1.0 / 2.3 | 2.89 / 4.42 / 5.83 | 57% | 37% | 0 |

  p13's surge started at 40 s (`surge40.sh`): with the surge at 120 s, its 3 movements finished as the surge began.

## What each PR prevents

* **Neither, PR #9 alone, or PR #13 alone fails one way or the other.** A fixed throttle that is too high
  overloads broker 3: above its capacity 50–64% of the time with neither or with PR #9 (whose budget trusts
  that throttle). A fixed throttle that is too low stalls every movement: 0/4 in 11 min with neither or with
  PR #9 (which starts one movement and warns that it cannot catch up). PR #13 alone always finishes, but it
  starts every movement the concurrency allows and holds each at its need, so broker 3 is above capacity
  66–72% of the time, peaking at ~3x it during the surge.
* **Both, without the wiring, is PR #13 alone.** PR #9's budget still trusts the requested throttle: 70% above capacity.
* **Both, wired, finishes every movement with broker 3 above capacity 4% of the time** (p95 3.4 MB/s
  for a 3.42 MB/s NIC). It starts as many movements as broker 3's headroom fits at their need. Two fit in
  case B: 4/4 in 161 s, as fast as PR #13 alone (173 s at 4 at once). One fit in case A, where the write rates were higher:
  592 s, ~3.4x PR #13 alone, which got its speed by running broker 3 at up to twice its capacity.
  During the surge the headroom fell to ~0, so only the "nothing in flight" exception admitted movements,
  one at a time at their need, and broker 3's overshoot was the surge plus one movement.
* **The slowdown is the capacity, not the strategy.** Both-wired is slower only when the destination's
  headroom fits fewer movements than the concurrency allows. With headroom for k movements it runs k at
  once, so with the lab's real declared capacity (~75 MB/s of inbound headroom, room for ~70 of these
  movements) the concurrency limit binds first, as it does without PR #9.
* No errors or exceptions from either PR in any run, no throttles left behind, and two escalations in
  all runs, both where four movements shared broker 3 (as-is in case A, PR #13 alone under the surge).

## Traps this cell hit

* **The START reset can restart brokers.** `topics.sh` restarts them when Kafka 3.7.2 leaves log-dir moves
  pending. That happened before `converge-p9-409600` and `converge-both-409600`, and their replicas'
  catch-up and the producers' retries polluted both the NIC and Cruise Control's write rates: one partition
  read at ~1.8 MB/s, so its need was 3.6 MB/s. The first runs are kept in `runs/first-runs/`.
  `run2.sh` and `surge.sh` wait until nothing is under-replicated, re-elect the leaders and settle for 30 s.
* **`cut` in a Monitor pipeline buffers.** `grep --line-buffered | cut` delivered no events for 30 minutes.
* **A stopped execution removes the throttles before the movements finish.** An unfinished movement then
  completes unthrottled, e.g. b1 out at 190 MB/s. `report.py` measures only up to the stop.
* **Editing a running bash script is unsafe**: bash reads it lazily. New variants go in copies
  (`run2.sh`, `surge40.sh`).
