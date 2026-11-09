# PR #9 — the idle-side exception admitted a hot movement ahead of movements that fit

* Review comment: [imans777#9 issuecomment-6500892522](https://github.com/imans777/cruise-control/pull/9#issuecomment-6500892522),
  the fix and the reply: [issuecomment-6510040832](https://github.com/imans777/cruise-control/pull/9#issuecomment-6510040832).
* Before: fork #9 `d69f4f3f`, `builds/cc-pr9-before` (branch `lab/pr9-before-idle-fix`, never push).
* After: fork #9 `c4224ef0`, `builds/cc-pr13-pr9` (branch `fork-pr9-stacked`, the pushed PR head). Upstream
  #2460 `3d1c237e` has the same `ExecutionTaskPlanner` / `ReplicationThrottleBudget`, byte for byte.
* Both with PR #13's adjuster **off** (`overlays/adjuster-off.properties` after `pr13/overlays/base.properties`), so
  the budget is PR #9's own path: the constant `replication_throttle`, margin 0.2.

```bash
./pr9/run.sh            # the menu
./pr9/run.sh prep       # lab-pr9-hot [1] ~400 KB/s, lab-pr9-cool [2] ~40 KB/s, their producers
./pr9/run.sh 1          # after, then before (SIDE: ./pr9/run.sh 1 before)
./pr9/run.sh cleanup    # delete both, clean throttles, START baseline report
./pr9/cc.sh before|after
```

## Scenario 1 — the hot partition first in order, a cool one sharing broker 3

One `topic_configuration` RF1 → RF3 (`goals=RackAwareGoal`, the lab's other topics excluded) adds two replicas to
each partition, so both movements go through broker 3's follower throttle, from different leaders:

| partition | leader | adds | write rate | budget at 400 KB/s, margin 0.2 |
|---|---|---|---|---|
| `lab-pr9-hot-0` | 1 | 2, 3 | ~410 KB/s (CC read 414-423 KB/s) | 1.2 × 410 > 400 on broker 3 even alone (and 1.2 × 2 × 410 on its leader): **never fits** |
| `lab-pr9-cool-0` | 2 | 1, 3 | ~40 KB/s | fits; next to hot on broker 3, (410 + 40) × 1.2 > 400: **refused** |

`replica_movement_strategies=PrioritizeLargeReplicaMovementStrategy,ThrottleAwareReplicaMovementStrategy` puts hot
(~64 MB, at its retention cap) first. The POST is timed 13 s into a 20 s metrics window (see below). `watch.py`
reads Kafka from the host once a second.

| | before (`d69f4f3f`) | after (`c4224ef0`) |
|---|---|---|
| admitted first | **hot** (EXE_ID 0), WARN "exceeds the leader throttle ... follower throttle of broker 3" | **cool** (EXE_ID 1) |
| cool | **never admitted**: 240 s with hot stalled (its new replicas never joined ISR); cancelled by the stop | admitted at once; in Kafka at +31 s, **DONE at +77 s** (45 s) |
| hot | started at +31 s, stalled until the stop | admitted only after cool was DONE (02:51:18 vs cool's 02:49:33), in Kafka at +137 s, stalled 60 s until the stop, as it must at 400 KB/s |
| runs | `runs/s1-before.log`, `runs/watch-s1-before.txt` | `runs/s1-after.log` (and the first run, `*-after-run1*`) |

The two runs, as `watch.py` printed them (seconds since the POST; the 30 s to the first STARTED is the throttle
setting, see Traps):

```
before (d69f4f3f)                                         after (c4224ef0)
  +31.4s  lab-pr9-hot-0 STARTED  adding [2, 3]              +31.4s  lab-pr9-cool-0 STARTED  adding [1, 3]
          (cool: never admitted)                            +64.7s  lab-pr9-cool-0 b3 joined ISR
 +272.1s  STOP (240 s after the first start)                +76.9s  lab-pr9-cool-0 DONE     replicas [2, 1, 3]
 +278.1s  lab-pr9-hot-0 CANCELLED (never joined ISR)       +136.5s  lab-pr9-hot-0 STARTED  adding [2, 3]
          final: cool R=[2], hot R=[1]                     +197.3s  STOP (60 s after hot started)
                                                           +203.3s  lab-pr9-hot-0 CANCELLED (never joined ISR)
                                                                    final: cool R=[2, 1, 3], hot R=[1]
```

The first "after" run (`runs/*-after-run1*`) showed the same admission order (cool 02:36:33, hot 02:38:44 after cool
was DONE); its stop rule fired before hot reached Kafka, hence the rerun.

## Traps this run found

* **PR #9's write-rate cache starts every execution empty.** `PartitionWriteRateCache.reset()` runs when the
  inter-broker phase starts, and a partition with no valid value in the current window is omitted, so in the
  first ~sampling interval after a window roll EVERY partition reads as 0 B/s and everything fits in the first
  planning call (until the next refresh). In this lab (20 s windows, 10 s sampling) that is up to half of all
  starts, which would void the A/B — hence `mid_window` in `run.sh`. In production (1 h windows, 2 min sampling)
  ~3% of executions. Not part of review 6500892522; reported, not fixed.
* **~10 s per broker before a movement reaches Kafka.** `ReplicationThrottleHelper` sets the throttle broker by
  broker and waits ~10 s for each (Kafka 3.7.2's config visibility, HARNESS 'a config write is not visible to the
  next read'), so an admitted movement shows up in `--list` 30-40 s later on 3 brokers. Same on both builds.
* **A stop cancels a stalled reassignment here** (`CANCELLED back to replicas [1]`), unlike the pr13x9 runs where it
  finished unthrottled: the stalled movement's new replicas had never joined ISR.
