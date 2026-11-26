# PR #13 — the concurrency adjuster adjusts the replication throttle

[imans777/cruise-control#13](https://github.com/imans777/cruise-control/pull/13),
head `761497cb` (merge base `fc85868e`). Tested 2026-10-25 on the `stacked` profile,
Kafka 3.7.2, 3 brokers. `review-comments.md` is the draft review that follows from this.

```bash
./pr13/cc.sh on | off | diag | fix | lowcap   # which build + config serves :9090
./pr13/run.sh                                 # the scenarios, numbered
./pr13/run.sh reset                           # clear throttles, drop `solo`, restore START
./pr13/watch.py                               # follow an execution: rates per broker, adjuster lines, new replica size
java -cp '<cc dependant-libs>/*' pr13/metrics/LabBrokerMetrics.java localhost:19092 60
                                              # what the brokers really report (COUNTS=1 for per-type record counts)
```

| variant | build | what it is for |
|---|---|---|
| `on` | `builds/cc-pr13` (`lab/pr13-head` = PR head) | the PR as shipped, adjuster enabled, every PR knob at its default |
| `off` | same | adjuster disabled (the default) — control; not needed in the end, see below |
| `diag` | `builds/cc-pr13-diag` (`lab/pr13-diag`) | PR head + two INFO lines per broker per run, `LABDIAG b<N> ...`, with every input of the decision. Logging only |
| `fix` | `builds/cc-pr13-fix` (`lab/pr13-fix`) | `diag` + a one-line fix OUTSIDE the PR, in `HolderUtils` (finding 1). "What the PR would do if its input were right" |
| `lowcap` | `cc-pr13` | broker 3 declared at NW_IN 6000 / NW_OUT 12000 KB/s. Prepared, not run |

The lab branches are local only and must never be pushed.

**Cadence.** `concurrency.adjuster.interval.ms=60000`, `num.min.isr.check=5`: the
default 5:1 ratio at 1/6 the period — the adjuster runs every 12 s (MinISR brake) and
does a metric-based check every 60 s. At the defaults those are 72 s and 6 min, so
multiply every time below by 6.

**The stall this rig produces.** A `hot` partition takes W ≈ 470–530 KB/s of produce
and sits at `retention.bytes`, so a throttled new replica is truncated whenever
retention deletes past it (HARNESS.md, "the floor below which a move never
finishes"). Measured here: **500 KB/s, 560, 593, 636 KB/s and 1 MB/s all stall** a
`hot` move (no completion in 300–840 s, the new replica's directory sawtoothing),
**6 MB/s finishes** one in ~10 s of copying.

## Results

| # | scenario | build | outcome |
|---|---|---|---|
| 1 | stall started at 500 KB/s | `on` | one change at the first metric check (b1 L and b3 F 500 → **560 KB/s** = 1.2 × W), then **nothing for 13 min / ~13 metric checks**. Still stalled at 841 s, stopped |
| 1 | same | `diag` | same shape (→ 636 KB/s), and the reason: **`RBI=0.0 RBO=0.0` on every broker at every check** |
| 1 | same | `fix` | first check: uninvolved directions +10 MB/s, the two that gate the copy only to the "need" (593 KB/s); second check: those +10 MB/s → **move done at 72 s**, all 5 moves in 454 s, rates remembered across rounds, nothing left behind |
| 2 | stall started at 1 MB/s | `on` | **0 adjuster changes in 300 s**, new replica hovering 21–40 MB, never completed, stopped |
| 4 | no `replication_throttle` | `on` | no throttle ever appeared, 0 changes (execution only lasted ~10 s, so weak evidence; the guard is also plain in the code) |
| 5 | an RF=1 topic on every broker, start 6 MB/s | `on` | MinISR brake halved all brokers 6 → 3 → 1.5 → **1.0 MB/s by t≈170 s** and held them there; `hot-4` stalled at 1 MB/s until stopped at 423 s |

Scenario 3 (the control with the adjuster off) was not run: scenario 2 *is* that
control in effect — the adjuster made zero changes — and the stall without any
adjuster is already measured in HARNESS.md.

## Finding 1 — the adjuster's replication-traffic input is always 0

`refreshReplicationThrottle` reads `REPLICATION_BYTES_IN_RATE` /
`REPLICATION_BYTES_OUT_RATE` from the broker metrics of the current window. On a real
cluster they are **0.0 on every broker, every time** (`diag`, every LABDIAG line):

```
01:42:10 LABDIAG b1 LBI=968.6 LBO=2919.7 RBI=0.0 RBO=0.0 needL=0 needF=0 curL=512000 curF=512000 -> L=512000 F=512000
01:42:10 LABDIAG b2 LBI=2032.9 LBO=6103.4 RBI=0.0 RBO=0.0 needL=0 needF=651450 ... -> F=651450
```

while the brokers report them fine — `LabBrokerMetrics.java` decoding
`__CruiseControlMetrics` with CC's own `MetricSerde`, same minutes:

```
time      broker  bytesIn  bytesOut  replIn  replOut   KB/s
01:35:44  b1     1296.3   3888.3  3208.7  1357.3
01:35:45  b3     1503.6   4511.7   551.6  1503.7
```

The cause is upstream, not the PR: `BrokerLoad.prepareBrokerMetrics` **overwrites** each
`ALL_TOPIC_*` broker metric listed in `HolderUtils.METRIC_TYPES_TO_SUM` with the sum
of the matching per-topic metric — and Kafka never reports `ReplicationBytesIn/OutPerSec`
per topic. Measured: in 60 s, **0** `TOPIC_REPLICATION_BYTES_IN/OUT` records against 18
each of `ALL_TOPIC_REPLICATION_BYTES_IN/OUT`. And not a 3.7.2 quirk:
`org.apache.kafka.storage.log.metrics.BrokerTopicMetrics` in kafka-storage **4.3.1**
registers `ReplicationBytesIn/OutPerSec` and `ReassignmentBytesIn/OutPerSec` only
inside `if (name.isEmpty())` (javap), i.e. on the all-topics instance.

What that does to PR #13:

* the additive increase is guarded by `replicationBytesRate >= currentThrottle`,
  i.e. `0 >= T` — **it can never fire**. The throttle only rises through the
  "needed throttle" jump (to 1.2 × W), never towards the headroom. The headline
  motivation — rebalance faster at night — cannot happen;
* "other traffic" = leader traffic + 0 − min(T, 0) — **all replication traffic is
  missing from the headroom estimate**, so the target is overestimated by the whole
  replication load and decreases towards it under-react;
* the unit tests feed non-zero replication metrics, so they cannot see it.

`fix` removes the two `TOPIC_REPLICATION_*` entries from `METRIC_TYPES_TO_SUM`, so the
broker keeps the value it reported. With that alone the inputs became real
(`RBI=3353.8 RBO=1154.0` on b1) and the design worked end to end (scenario 1 row
above). The same zero feeds `SamplingUtils.estimateLeaderCpuUtil`'s static CPU model
upstream — not measured here.

## Finding 2 — the "raise at once" branch can raise LESS than the additive step

```java
if (neededThrottleWithinHeadroom > currentThrottle) {
  return neededThrottleWithinHeadroom;          // returns before the additive branch
}
```

When the need is just above the current throttle, the throttle rises by
`need − current` instead of `+additive`. On `fix`, first metric check of scenario 1:

```
b1 (not in the copy path)       L 500K -> 10.5M   F 500K -> 10.5M     additive
b2 (destination, gates the copy) L 500K -> 10.5M   F 500K -> 593K      need
b3 (leader, gates the copy)      L 500K -> 593K    F 500K -> 10.5M     need
```

The two throttles that actually limit the move got the smallest raise, and the stall
cleared one metric check later than plain additive increase would have (6 min at the
default cadence). Taking `max(need, additive candidate)` removes the inversion.

## Finding 3 — 1.2 × the write rate does not un-stall a partition at its retention cap

The PR's model is "a throttle below the write rate stalls; at (1 + margin) × W the new
replica catches up". Necessary, not sufficient: under retention the follower needs an
achieved rate above ~2 W, and achieved < configured. Measured stalls at **560, 593 and
636 KB/s** (1.2 W, scenario 1 on `on` and `diag`) and at **1 MB/s ≈ 2 W** (scenario 2).
So the description's "A throttle-induced stall then clears without manual action at
the next metric-based adjustment" did not hold on this cluster. With a 0.2 margin the
need jump is too small to matter; only the additive step rescued anything — and on a
real cluster that step is dead (finding 1).

## Finding 4 — the MinISR brake fires permanently on RF=1 topics

An RF=1 partition with `min.insync.replicas=1` has ISR == minISR, so
`brokersHostingMinIsrPartitions` reports its broker AtMinISR forever — structural, not
stress. The brake is on by default with the adjuster, runs at every adjuster run
(72 s by default), and is checked BEFORE the metric branch, so the throttle can never
come back up:

```
02:10:58 b1 6.0M -> 3.0M  [(At/Under)MinISR partitions]   ... same on b2, b3
02:12:18 b1 3.0M -> 1.5M
02:12:48 b1 1.5M -> 1.0M      <- concurrency.adjuster.min.replication.throttle, held to the end
```

A 6 MB/s execution that this cluster completes was turned into a stall at the 1 MB/s
default minimum (scenario 5). The same holds for any topic with RF == minISR. Skipping
partitions whose replica count is ≤ minISR (or requiring ISR < replicas) would keep
the brake for real ISR shrinkage.

## Smaller observations

* **The decrease is a silent no-op below the minimum.** `decreasedReplicationThrottle`
  is `min(current, max(min, current / 2))`, so at 560 KB/s (< 1 MB/s min) the
  over-limit branch in scenario 1 (`BROKER_PRODUCE_LOCAL_TIME_MS_999TH ... 3(1232.26)`,
  twice) changed nothing and logged nothing about the throttle.
* **Each change costs a verification round trip, serialised under the helper's lock.**
  On 3.7.2 that is ~10 s per broker (HARNESS.md, config-lag): `fix`'s first metric check
  ran 01:48:41 → 01:49:12 for three brokers, the fixed-rate runs queued behind it, and
  the next check came 40 s later instead of 60. `setThrottles`/`clearThrottles` wait on
  the same monitor. On N brokers a check takes N × that. PR #25's batching is the
  natural partner.
* **The "changed" INFO line is written after the verification**, ~10 s after the config
  actually changed on the broker — read timelines from the broker side.
* **"No data, no change" never triggered here** (0 skip lines in every run): with 20 s
  windows and 10 s sampling the current window always had a sample. Production windows
  (5 min, 2 min sampling) are where it matters; not testable on this cadence.
* **Verified working:** per-broker rates are remembered and re-applied every round (the
  10.5 MB/s of `fix`, the halved rates of scenario 5); every execution and every stop
  left **no** throttle behind; an execution without `replication_throttle` was never
  throttled.

## The fixes (`v2`, branch `pr13-fixes` in `builds/cc-pr13-v2`) -- pushed to PR #13 as `2cb54e7c` + merge `09ae9842`

Proposed on top of the PR head, built and run through the same scenarios on 2026-10-25.

| finding | change |
|---|---|
| 1 | The adjuster no longer reads `REPLICATION_BYTES_IN/OUT_RATE`. `ExecutionUtils.inSyncReplicationTrafficKBps` derives the replication traffic of in-sync followers from the partition write rates and the ISR in metadata -- the traffic Kafka does not throttle. Target = `u x capacity - (leader traffic + in-sync replication)`. Increases are gated on "the broker has in-progress movements in this direction" instead of "replication traffic >= throttle" |
| 2 | Raise to `max(need, current + additive)` (both bounded by target and max) |
| 3 | `write.rate.margin` default 0.2 -> 1.0 (2 x W, the retention-race minimum); docs no longer claim the need alone clears a stall -- the additive increase keeps going while movements are in progress |
| 4 | The MinISR brake counts a partition only if a replica other than the ones being added by in-progress movements is out of sync; RF=1 / RF == minISR partitions with all replicas in sync are ignored |
| small | DEBUG line with every input per broker per check (the LABDIAG line, made permanent), DEBUG when a decision leaves the throttle unchanged |

Upstream `HolderUtils` is NOT changed by `v2`: that bug is separate (it also feeds the CPU
model) and belongs in its own upstream issue/PR -- draft in `upstream-issue-replication-metrics.md`, not filed.
:9090 was left on the PRE-merge `v2` jar; the pushed head only adds the merge of fork `main`.

| # | scenario | PR as shipped (`on`) | `v2` |
|---|---|---|---|
| 1 | stall at 500 KB/s | +12% once, stalled 14 min | first check: ONLY the two directions gating the copy 500K -> 10.5M; move done at **43 s**, all 5 in ~390 s |
| 2 | stall at 1 MB/s | 0 changes, stalled 5 min | first check -> 11 MB/s; all 3 moves done in ~280 s |
| 5 | RF=1 topic, 6 MB/s | brake to 1 MB/s, stalled | **0 brake changes**, steps to 16/26/36 MB/s on the moving directions, completed |

All three left nothing behind. Directions with no movement were never raised (b1 F stayed
at 500 KB/s through scenario 1). The new DEBUG line cross-checks finding 1: broker 1's
derived in-sync replication in (~3310 KB/s) matches the 3200-3320 KB/s it reports raw.

Unit tests: `ConcurrencyAdjusterTest` 12/12 (one new: `testInSyncReplicationTrafficKBps`;
`testRecommendedReplicationThrottle`, `testReplicationThrottleAdjustmentForStalledMovement`,
`testNeededReplicationThrottles`, `testBrokersHostingMinIsrPartitions` updated),
`ConcurrencyConfigTest` 16/16, checkstyle main+test clean.

## Runtime switch (`0d35db1c`): `admin?replication_throttle_adjustment=false|true`

Scenario 6 (`./pr13/run.sh 6`, on `v2`): a stalled move at 500 KB/s; at the adjuster's first
change, turn it off. First run (switch without the wait): broker 3's update was already being
written when the request was answered, so a change landed 9.7 s AFTER "after: false". Fixed by
making the disable wait on the adjuster's lock (it checks the flag before each broker). Re-run:
the request returned after **9.4 s**, the in-flight update completed inside that wait, and
**nothing changed after it returned**; every later round re-applied the frozen per-broker rates
(b2 10.5M/500K, b3 500K/10.5M, b1 500K/500K) and nothing was left behind. A move needing a
broker frozen at 500 KB/s waits -- that is what "stays at its last value" means.

## What the upstream replication-metrics bug does to Cruise Control itself (measured)

`./pr13/cpucheck.py` -- the same cluster and layout, minutes apart, `v2` (bug) vs `fix` (HolderUtils
keeps the broker-level rates). Measured CPU is `BROKER_CPU_UTIL` from the reporter:

| | measured | model `/load` | leaders | followers | model / measured | leaders / measured |
|---|---|---|---|---|---|---|
| bug (`v2`) | 26.4 | 28.9 | 25.9 | 3.0 | **1.10** | **0.98** |
| fixed (`fix`) | 27.3 | 24.4 | 21.8 | 2.5 | **0.89** | **0.80** |

With the bug the leaders absorb the whole measured CPU and the followers are charged on top;
every replica is inflated by ~1.23x here (formula `1 + 0.15 (FBI + RBO) / (0.7 LBI + 0.15 LBO)`
predicts 1.26 for RF=2 / 3 groups, 1.5-1.7 for RF=3). With the rates kept the model reads BELOW
measured: the static model's follower charge does not match the share leaders give up, so the
upstream fix needs more than deleting the sum. PR #13 itself is unaffected (it no longer reads
these metrics). Draft issue: `upstream-issue-replication-metrics.md`.

## Round 3 (`c6d718b4`): everything that was "still unproven"

New: executions without a throttle start at the headroom; decreases at every adjuster run
(increases only at metric checks); changes < 5% ignored; all updates of a run in ONE batch
(one describe/alter/verify), a failing broker skipped; fixed-delay scheduling; last-valid
broker metrics within one window; the disable request waits only for an update being applied.
`./pr13/phases.sh` and `./pr13/phases2.sh` replay the whole pass (~2 h).

| # | scenario | variant | result |
|---|---|---|---|
| 4 | no `replication_throttle` | v2 | started at headroom (~150 MB/s L, ~75 MB/s F per broker); first run made 6 tiny (<0.5%) changes -> tolerance added -> re-run 0 changes |
| 1 | stalled at 500 KB/s (regression) | v2 | rescued at 35 s; both brokers' changes logged in the same ms = one batch |
| 6 | disable mid-execution | v2 | first build: request waited 40.3 s (an adjuster run queued behind the executor's clearThrottles) -> narrowed lock -> returned at once, nothing changed after |
| 7 | +4 MB/s client traffic, brokers declared at 12 MB/s | v2lowcap | F of destination 7.35 -> 5.99 MB/s (= 0.8 x 12000 - 3469 KB/s, exactly) on a decrease-only run 39 s into the burst; back up at the next check after; source leader at 9.3/12 MB/s out stayed at the 1 MB/s minimum |
| 8 | produce local time 999th 61-99 ms vs 10 ms limit | v2limit | all brokers 6 -> 3 -> 1.5 -> 1 MB/s; second halving only 30 s after the first = fixed-rate catch-up -> fixed delay |
| 9 | broker 3 at 0.05 core, following 'lagt' at 7.8 MB/s | v2 | ISR shrank ~60 s after the cut (broker stayed registered); brake on b2+b3 only, b1 kept rising; ISR back 4 s after CPU restore, brake stopped, increases resumed. Fixed-delay rerun: halvings 23 s apart (were bursts of several per second) |
| 10 | 30 s samples into 60 s windows | v2slowwin | rescued at the first check; fallback used 0 times |
| 11 | broker 3 paused 7 s x4 | v2 | fallback used 0 times |
| 12 | broker 3 stopped 90 s | v2 | adjuster kept adjusting b1/b2, skipped b3 (no error); the EXECUTION failed in clearThrottles (describe of the dead broker timed out) -- upstream, same as main -- leaving b3's rate + hot's throttled replicas |

Why the fallback never fired: `MetricSampleAggregator#addSample` rolls to a new window only when a
sample for it arrives, and every broker's sample arrives in the same batch -- so a broker's current
window is empty only if THAT broker missed the round. Pauses below the 9 s session timeout do not
achieve that; a dead broker goes past the one-window fallback straight to "skip". The fallback is a
safety net for a broker whose sample is late, not the common case the original text claimed ("right
after the window rolls") -- comments corrected.

Limitations measured, documented in the PR: a topic created mid-execution has its follower traffic
uncounted for its first minutes (b1 inbound rose 1.4 MB/s for a 2.7 MB/s burst); a broker death
fails the execution in the upstream cleanup path.

## Round 4 (`40d0fe75`): the need is a floor, escalation, capacity-scaled step, debounced brake

Asked: "don't let it keep decreasing to 1 MB so everything stalls; when a follower lags, is the
network full or the throttle too low?" Answer built in: the throttle the in-flight moves need
(2 x W per new replica not yet in ISR) is a FLOOR on every path -- headroom decrease, both brakes,
missing metrics -- and only `max.replication.throttle` beats it (WARN once if the need is above
it). If a move at its need makes no progress (leader size - new replica size not down by 1 MB)
for 2 runs, its need doubles. Increase step = max(configured, 5% of the broker's NW capacity).
The stress brake halves only at the 2nd consecutive over-limit check. Keeping brokers within
headroom is now admission's job -- proposed on fork PR #9 (issuecomment-6399462813).
`./pr13/phases3.sh` replays 13, 14, 1 (~35 min).

| # | scenario | variant | result |
|---|---|---|---|
| 13 | stalled at 500 KB/s, every broker over the 10 ms produce limit at every check | v2limit | 1st over-limit check: no halving, the two throttles of the move rose to its need (1.03 MB/s). Later checks halved only throttles above their need. All 4 moves that ran stalled at 2 x W and were escalated ONCE to 2 MB/s ("made no progress for 2 adjuster runs ... raised from 1030901 to 2097152"), then completed 22-68 s later; 4/5 done in 15 min, the 5th cancelled by the 900 s stop before it started. (`c6d718b4`: the brake took all to 1 MB/s = stall.) |
| 14 | b1, b2 declared 10 Gbps, b3 1 Gbps, start 6 MB/s | v2hetero | 10G steps +64 MB/s (6 -> 70 -> 134 MB/s), 1G step +10 MB/s (6 -> 16); 4/4 moves in 364 s |
| 1 | stalled at 500 KB/s (regression, A-D jar) | v2 | first move done 53 s after the start, 4/4 at 372 s; floor raised b2 leader to its need (958 KB/s) at a decrease-only run, then +10 MB/s at the check |
| 1 | the same on the pushed jar (`40d0fe75`, adds the in-sync rule) | v2 | 3 moves (190 MB): first done at 45 s, 3/3 at 241 s, no escalation needed; the floor raised the 2nd move's throttles to its need (920 KB/s) at a decrease-only run, +10 MB/s at the next check; nothing left behind |

Found on the way (fixed in `40d0fe75`): in s13 hot-6's new replica on b3 became the LEADER ~3 s
before the executor marked the move done; the adjuster charged the move's need to b3 as leader
and raised b3's leader throttle 1 -> 2 MB/s for one run. Now only new replicas NOT in the ISR
count toward the adjuster’s estimate for the move. Traffic from in-sync replicas on Kafka’s throttle lists still consumes quota.

Not unit-testable, so lab-only evidence: the describeLogDirs progress check and the
two-consecutive-checks debounce (both in `Executor`'s adjuster loop).

## Traps this cell hit

* **`excluded_topics` on a request REPLACES `topics.excluded.from.partition.movement`.**
  `GoalOptimizer#_defaultExcludedTopics` is only the fallback, so scenario 5's plan moved
  a `__CruiseControlMetrics` replica. `run.sh` now names `__.*` itself. Every other cell
  that passes `excluded_topics=big|idle` (pr17, pr25) has the same exposure.
* **"1/4 completed" after a stop is the rollback, not a completed move** — the
  DEAD-counts-as-finished accounting (HARNESS.md). Scenario 2 looked rescued for a
  minute because of it; the new replica's size on the host said otherwise.
* **The partition's write rate is not a stable number to design around**: the three
  scenario-1 runs computed W = 466, 494 and 530 KB/s for `hot` partitions within the
  hour (need = 573256, 607584, 651450 bytes/s), so the need lands anywhere between
  560 and 640 KB/s.
