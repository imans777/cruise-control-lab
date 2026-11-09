# PR #10 on the JBOD lab — busy loop, and one-way intra-broker swaps

[imans777/cruise-control#10](https://github.com/imans777/cruise-control/pull/10) fixes
two bugs in `IntraBrokerDiskUsageDistributionGoal` / `AbstractGoal`:

1. **The busy loop.** Both swap phases re-enqueued a candidate disk even when a full
   pass over the source replicas found no feasible swap with it. Nothing had changed,
   so the same disk was polled again and the same pass failed again, until the 500 ms
   `PER_DISK_SWAP_TIMEOUT_MS` expired — and the remaining candidate disks were never
   tried. Upstream
   [#2373](https://github.com/cruise-control-for-kafka/cruise-control/issues/2373).
2. **One-way swaps.** `AbstractGoal#maybeSwapReplicaBetweenDisks` read
   `sourceReplica.disk().logDir()` *after* relocating the source replica, so the
   destination replica was "relocated" onto the disk it was already on. Every
   intra-broker swap was a one-way move of the source replica.

## Run it

```bash
./pr10/run.sh          # the scenarios, as a numbered list
./pr10/run.sh 1        # run one
./pr10/run.sh all
```

Nothing else to set up. Scenarios 2 and 4 are decided by a few MB, so they stop the
producers themselves, wait until replica sizes stop moving, and put the load back at
the end — including if you interrupt them. (They used to *refuse* to run with the load
up and tell you to use `./stop-load.sh`; that was a trap, because the same sentence
also said how to restore it, so running both and then the scenario put the cluster
straight back into the state it refuses. Nothing to remember now.)

Everything in `pr10/` is `dryrun=true`. Nothing here executes a rebalance.

## Three builds, because the PR has two independent fixes

| side | worktree | commit | what it has |
|---|---|---|---|
| `base` | `builds/cc-pr10-base` | `b2bea48e` | the PR's exact merge base: both bugs |
| `c1` | `builds/cc-pr10-c1` | `6f433193` | the PR's **first** commit only: busy loop fixed, swap still one-way |
| `pr` | `builds/cc-pr10` | `21c8c8fd` | the PR head: both fixed |

`c1` is the reason the results below can say *which* fix did what. Without it every
difference is attributable only to "the PR", and on the swap scenario the two fixes
turn out to do very different amounts of work.

`pr10/cc.sh <side> <threshold> [debug|trace]` switches build and threshold in one
step; `pr10/measure.py` takes the measurements and refuses to run if the build
serving :9090 is not the one it is about to label.

## What is measured, and why not wall time

The number is the **per-goal optimization duration that Cruise Control already
reports** — `OptimizationResult` prints `[  6002 ms] Stats for
IntraBrokerDiskUsageDistributionGoal(VIOLATED)` from a timer `GoalOptimizer` wraps
around `goal.optimize()` alone. Request wall time is wrong here (the endpoint is
async, so it measures poll granularity) and so is process CPU (a background
inter-broker precompute thread runs the whole time).

The second number is `swapTimeouts`: the goal's own DEBUG line
`Swap load out timeout for disk <logdir>`, one per disk that spun for a full 500 ms
without a single feasible swap. `pr10/log4j2-debug.properties` turns on just that one
class.

## 1. The busy loop, and its slope

`disk.balance.threshold=1.0` makes the balanced band a single point, so no move and no
swap is ever acceptable and every disk reaches the swap phase. The amplified row adds
20 **declared** log dirs per broker to the capacity file — disks come only from the
capacity file (`Broker.java`), so Cruise Control models them as alive and empty, and
each is too small for anything to be moved onto it. They exist only to multiply the
disk count.

| disks that cannot be balanced | base | PR | proposals |
|---|---|---|---|
| 12 (4 log dirs x 3 brokers) | **6000 ms**, 12 spin lines | **1 ms** | 0 on both |
| 72 (+20 declared per broker) | **36003 ms**, 72 spin lines | **5 ms** | 0 on both |

```
(36003 - 6000) / (72 - 12) = 500.05 ms per unbalanceable disk
```

That is `PER_DISK_SWAP_TIMEOUT_MS` measured from the outside, twice, on a real
cluster. Extrapolated to the cluster in #2373 — 80+ brokers x 10 disks ≈ 800 disks —
it is ~400 s, which is the "~10 minutes" the reporter saw. The 12 spin lines arrive
exactly 500 ms apart and sum to the reported 6002 ms:

```
03:11:21,115 DEBUG Swap load out timeout for disk /var/lib/kafka/d1.
03:11:21,615 DEBUG Swap load out timeout for disk /var/lib/kafka/d2.
03:11:22,115 DEBUG Swap load out timeout for disk /var/lib/kafka/d3.
...                                                     (12 lines, d1-d4 x 3 brokers)
```

Both builds produce **0 proposals** in these runs: on `base` the six seconds (or
thirty-six) buy nothing at all.

All 12 base lines say "Swap load **out**" even though most of those disks are
*under*-loaded and were in the swap-**in** phase — the log-message bug the PR's first
commit also fixes. On the PR build the lines are absent entirely.

## 2. At the shipped default, and 3. the control

| threshold | base | PR | plan |
|---|---|---|---|
| 1.1 (default) | 4500 ms, 9 spin lines | 0–3 ms | identical: 3 moves, 1651 MB, `VIOLATED` both |
| 1.4 (control) | 0–1 ms, 0 spin lines | 0–1 ms | identical: 6 moves, 3342 MB, `FIXED` both |

The 1.1 row is the plainest statement of the whole PR: **the same plan, about 1500x
faster**. How many disks spin (and therefore the exact 4500 ms) depends on where
retention has left the `hot` replicas when the scenario freezes the cluster, so expect
the figure to move by a disk's worth of 500 ms between runs; what does not move is
that the two builds agree on the plan to the megabyte.

The 1.4 row is the control that matters: where a balanced layout exists and plain
moves reach it, no disk enters the swap phase and the two builds agree to the
megabyte. Whatever the PR changes, it is confined to the path it claims.

## 4. The one-way swap — and why the lab's own layout cannot show it

On the `stacked` profile's designed layout **no swap is ever accepted**. The goal
enters the swap phase (12 disks spun at threshold 1.0) and every candidate is
refused, so `maybeSwapReplicaBetweenDisks` — the half of the PR that fixes one-way
swaps — never runs. Every accepted action in every run on that layout is a *move*.

A swap happens only in the gap where the move phase has already failed and a swap is
still allowed, and both tests are on the same quantity, the destination disk's
headroom in MB:

```
move of a big    rejected  <=>  C_Y*U - u_Y <  min(big)              ~548
swap big <-> hot accepted  <=>  C_Y*U - u_Y >= max(big) - min(hot)   ~502
```

so the partner disk has to sit in a window **one `hot` replica wide** (~46 MB here),
and the designed layout misses it by hundreds of MB.

`pr10/swapcapacity.py` reaches it **without moving a byte**, by declaring per-disk
capacities. The goal's band is on utilization *percentage*
(`GoalUtils.diskUtilizationPercentage`) while `isChangeViolatingLimit` compares
absolute MB against `capacity * threshold - utilization`, so a disk's declared
capacity sets its headroom independently of how many bytes are on it. Every disk
except the one holding the `big` replicas is given ~525 MB of headroom — the middle
of the window — and each broker's **total** declared capacity stays 40000 MB; only
the split changes. The alternative was ~4.5 GB of `alterReplicaLogDirs` and a run-in
with the Kafka 3.7.2 stuck-future bug.

```
broker 2: band [3.359%, 7.139%] of each disk's capacity
  d1   1670.4 MB / cap 12000 = 13.920% ^^  headroom  -813.7  BIG   -- over the band
  d2    390.2 MB / cap 12800 =  3.049% vv  headroom   523.5  HOT   -- the swap partner
  d3     26.0 MB / cap  7700 =  0.338% vv  headroom   523.7  empty -- nothing to swap with
  d4     13.0 MB / cap  7500 =  0.173% vv  headroom   522.4  empty -- nothing to swap with
```

Worst margin across every condition and broker: **19.3 MB**, which is why the
scenario needs the cluster frozen.

### What each build does with it

| | base | c1 (busy loop fixed only) | pr (both fixed) |
|---|---|---|---|
| goal time | **6002 ms**, 12 spin lines | **1–3 ms**, 0 | **1–2 ms**, 0 |
| intra-broker moves | 3 (183 MB) | 18 (2661 MB) | 21 (2844 MB) |
| b1/d1 — the over-band disk | **1663.0 MB, untouched** | 1100.6 MB (gave up one `big`) | 1100.6 MB |
| b2/d1 — same | **1664.1 MB, untouched** | 1101.6 MB | 1101.6 MB |
| b3/d1 — same | **1664.3 MB, untouched** | 1101.8 MB | 1101.8 MB |

The exact megabytes move between runs, because `run.sh` re-solves the capacity split
against whatever the replica sizes have settled to. What is invariant is the shape:
base leaves **every** overloaded disk at its starting size and spends six seconds
doing it, while one commit of the PR takes 562 MB off each one in a millisecond.

Read the first column again: on `base` the overloaded disk is **never relieved at
all**. The goal spends 5.5 s, and the only change it makes on brokers 2 and 3 is to
take one `hot` off a disk that was already below its band. The 562 MB that needed to
move stayed where it was.

**The busy-loop fix is what recovers that**, not the swap fix: `c1` already relieves
both disks by 562 MB, in 1 ms. This is the PR's own secondary claim — "it also never
gets to try the remaining candidate disks, so swaps that would have balanced the disk
are missed" — and it is the larger of the two effects by far. On `base` the goal
spins on the first candidate disk until the timeout and never reaches the one it
could have swapped with.

**The swap fix shows up as the second leg**, `c1` → `pr`, worth exactly two replica
moves (121 MB) on this cluster — one per broker where a swap succeeded:

```
              disk |            before |          c1 after |          pr after |   delta
  b1/d1 cap 11800 |    1663.0 n=3 ^^ |    1100.6 n=2 ^^ |    1100.6 n=2 ^^ |     +0.0
  b1/d2 cap 12700 |     384.6 n=6 vv |     623.5 n=2    |     562.5 n=1    |    -61.0
  b1/d4 cap  7600 |      19.6 n=3 vv |      87.0 n=4 vv |     153.2 n=5 vv |    +66.2
```

The same −61 / +66 MB pair appears on all three brokers, and `d1` is identical on both
builds: the swap fix does not change how much came **off** the overloaded disk, only
what went back the other way.

The **replica count** is the signature, and it needs no log parsing: a real swap
leaves the source disk's count unchanged (one replica out, one in), while a one-way
swap drops it by one. On `c1` the swap's `hot` replica never leaves `d2` (n=3, 61 MB
heavier than `pr`); on `pr` it does leave (n=2), and the move phase then carries it on
to `d4`, which is where `pr`'s extra 66 MB shows up. Since `c1` and `pr` are one commit
apart and produce the same ten proposals, those two extra replica moves (one per
broker that swapped) *are* the second legs of the two swaps.

**Broker 1 ends identically on all three builds** — `d3` 1689.1 → 1126.6 (n=7 → 6) in
every case. A swap is accepted there too, but what follows differs: b1's `d3` is still
far above its band after the swap, so the phases that run next rearrange the same
replicas to the same place whether or not the second leg was applied. The one-way swap
therefore does not always leave a trace in the final plan, which is the honest version
of its severity.

So on a real cluster the one-way swap is the *milder* of the two bugs: the goal
applies an action it never evaluated — and which its own `actionAcceptance` would
have rejected, being a larger load shift in one direction than the swap it approved —
but the later move phases largely clean up after it. It is a correctness bug in what
the optimizer applies, not a visible catastrophe in the final plan.

## With a disk failed

`./faildisk.sh 1 d4` takes one log dir away from its broker the way a dying disk does
(reversible: `./faildisk.sh restore`). Everything in `pr10/` works on the resulting
11-disk cluster, and the result is a free extra data point rather than a new scenario:

| | 11 disks (b1/d4 failed) | 12 disks |
|---|---|---|
| base, `thr=1.0` | **5500 ms**, 11 spin lines | 6000 ms, 12 spin lines |
| pr, `thr=1.0` | 1–4 ms, 0 | 1 ms, 0 |
| plan | identical on both builds: 1 move, 562 MB | identical: 0 moves |

Exactly one disk's 500 ms, which confirms from the outside that `rebalanceForBroker`
skips `!disk.isAlive()` — the dead disk is never balanced and never costs the swap
phase anything.

Two things about a failed disk are worth knowing before building on it, because
neither is cosmetic:

- **The band is recomputed over the survivors.** `GoalUtils.averageDiskUtilization-
  Percentage` sums only alive disks, so failing one of broker 1's four moved its average
  disk utilization from 5.28% to 6.97% — the band moved by a third. Any scenario solved
  against the old band is invalid on that broker until re-solved. `run.sh 4` re-solves
  every time, and `swapcapacity.py` now prints which log dirs it is ignoring.
- **The dead disk must stay in the capacity file.** Its entry is what `Broker.java`
  builds the `Disk` object from; aliveness comes from Kafka's offline-log-dir report, not
  from the file. Removing it instead gets `ClusterModel.createReplica` throwing
  *Missing disk information* the moment a replica is found there.

So the filtering belongs in the tooling, keyed on the `error` field that
`kafka-log-dirs --describe` puts on a failed dir: `swapcapacity.py` excludes it from both
the utilization and the capacity budget, `disks.py` bands over the disks that actually
appear in the load table (a failed one renders as `DEAD/ DEAD` and is not parsed), and
`sizes.py` skips it so failing or restoring a disk is not mistaken for the cluster still
settling.

## The drift trap — a regression that was not one

At threshold 1.1 with the producers running, the PR looked like a clear regression:
**7 of 12 disks left outside the band against base's 3**, with brokers 2 and 3 barely
touched. It was an artifact, and worth writing down because the lab will produce it
again.

`_balanceUpperThresholdByBroker` is computed **once** in `initGoalState` from the
broker's initial average disk utilization. On this cluster at threshold 1.1 that put
the decision "does this 562.48 MB `big` replica fit on `d4`" at
`577.0 - 12.9 = 564.1` MB of headroom — a margin of **1.5 MB**. The `hot` replicas
drift by ~15 MB over a session as retention trims whole segments, which moves the
broker average, which moves the band. The two builds were being asked different
questions minutes apart; with the cluster frozen they produce identical plans.

Rules that follow, both now enforced in `pr10/run.sh`:

- any scenario whose outcome turns on less than ~20 MB has to freeze the cluster and
  re-solve `swapcapacity.py` against the frozen sizes. `pr10/run.sh` does both, rather
  than asking: `freeze` stops the load only if it is running, `wait_sizes_stable`
  waits for two byte-identical reads of every log dir 30 s apart
  (`pr10/sizes.py`), and an `EXIT`/`INT` trap restores the load whatever happens;
- compare each build against **its own** before-table. `pr10/disks.py` originally
  printed file A's "before" next to both builds' "after", which quietly shows drift
  as a difference.

`big` replicas are static here (`rate_kbps=0`), so only the `hot` disks move — which
is exactly where the band comes from. One thing still creeps while "frozen":
`__CruiseControlMetrics`, which Cruise Control writes to itself. It moved 0.3 MB over
the session — three orders of magnitude inside the swap scenario's 19.3 MB margin, but
it is the reason two frozen runs are not bit-identical.

The pre-freeze runs are kept in `pr10/runs-unfrozen/` as the evidence for this.

## Tooling notes, i.e. three dead ends

- **`pr10/disks.py` must use the real per-disk capacities.** With
  `capacity-swap.json` the capacities are deliberately unequal, and a band computed
  from MB alone marks the wrong disks as in or out of it: `b2/d2` read as "inside the
  band before, below it after" when in percentage terms it had been below all along.
- **Never truncate a log file log4j has open** to get a clean slice. `: > the.log`
  leaves a sparse file, because the appender keeps writing at its own offset, and the
  lines written before the truncation silently disappear. `measure.py` records a byte
  offset and streams from it instead.
- **A terminal response is decided by the HTTP status, never by the body.** The
  plaintext progress report for `/rebalance` looks like
  `(9960 ms) - (0.0%) OPTIMIZING IntraBrokerDiskUsageDistributionGoal: ...` and
  contains neither `in progress` nor a JSON `progress` key, so a body test accepts it
  as the answer — scenario 5 was recorded as "no result" while the goal was still
  working and in fact finished in 36 s. `ask.sh` has the same hole for this format.
- A log4j2 `RegexFilter` on a freshly declared `RollingFile` appender silently
  received nothing, twice, and is not worth debugging: `log4j2-trace.properties`
  routes `AbstractGoal` at TRACE to the *existing* appender with its cap raised, which
  works. It is kept because that TRACE line is the only place on these builds where an
  intra-broker action's log dirs are printed at all —

  ```
  TRACE Trying to apply legit and self-satisfied action (big-1->big-1,
        1(/var/lib/kafka/d3)->1(/var/lib/kafka/d1), INTRA_BROKER_REPLICA),
        actionAcceptance = ACCEPT
  ```

  — and that is worth knowing for the next disk-level PR. For *this* one it turned out
  to be unnecessary: the per-disk replica counts in the response answer the same
  question without parsing anything. The driver that was going to consume the trace
  (`actions.sh`) was deleted rather than shipped half-verified, as was a first attempt
  at reaching the swap window by moving ~4.5 GB of replicas (`swaplayout.py`), which
  `swapcapacity.py` replaced.

## Not covered

No execution. Every number here is a dry run, so "the plan is better" is a statement
about the plan, not about where replicas landed. The claim that a fixed swap actually
exchanges both replicas *on the cluster* needs `dryrun=false` plus a
`kafka-log-dirs` read-back, in the shape of `plan/pr3_after_exec.py`.
