# experiment-all on Kafka 4.2.1 — compatibility report

Build: experiment-all **8eac0099** (`builds/cc-ea-lab`). Run 2026-11-07 15:40 to 2026-11-08 07:50 on the local JBOD lab.

The 4.2.1 cluster was built fresh: `apache/kafka:4.2.1`, KRaft combined mode, 3 brokers with 4 log dirs each, and the same
`stacked` START layout and load as the 3.7.2 lab. It came up with `metadata.version` 4.2-IV1, eligible leader replicas (ELR) on,
and transactions v2: a real 4.2 cluster, not a 3.7-level one. Every scenario was compared with its 3.7.2 run. Each difference was
then rerun on 3.7.2 with the **same build** (an A/B), or reproduced at the Kafka level with no Cruise Control.

## Verdict

**Every experiment-all feature works on Kafka 4.2.1, and none behaves differently from 3.7.2. No code change is needed for 4.2.1.**

The CC client is Kafka 4.3.2, and CC and the metrics reporter use only public Admin/client APIs. The reporter finds
`org.apache.kafka.server.metrics.KafkaYammerMetrics` on 4.2.1, and every metric CC reads was there: partition sizes, per-partition
write rates, broker network rates, and the inputs to the per-disk I/O goal.

Everything that failed on 4.2.1 at first fell into one of three groups:
- **Lab harness**: a fresh cluster lacks data the drivers expected, scripts had bugs, or a stale class name. All fixed; see below.
- **Build behaviour**: the 3.7.2 reference runs predate a later PR, and the same-build A/B on 3.7.2 gave the same result.
- **Behaviour Kafka 3.7.2 and 4.2.1 share**: two such findings, F1 and F2 below. Each has a proposal.

## What is different on 4.2.1 (all on Kafka's side; none breaks Cruise Control)

| | 3.7.2 | 4.2.1 | effect on experiment-all |
|---|---|---|---|
| Log-dir moves | Moves park as future replicas (early-access JBOD) | They finish | **Better**: #17's log-dir throttle run finished, where it hung at 5/6 on 3.7.2. The queued disk rebalance (#39) took 42 s instead of 690 s. |
| Read-back of a deleted broker rate | Stale for ~10 s | Consistent at once; once, it showed the old value with source `DEFAULT_CONFIG` | #25's verify-and-retry handles both. Item 55's lab race (a writer fighting CC's clear) works only on 3.7.2. |
| Retention while log-dir moves run | Stalls until a broker restart | Held only while the moves run | Replica sizes overshoot during disk moves (hot at 97–110 MB, cap 60), so `modelcheck` can disagree for a while. No CC change. |
| `log.cleaner.enable` | — | Deprecated, warns at start | The lab sets it to false as a 3.7 workaround. Drop it once 3.7 is gone. |
| ELR | absent | On for new clusters | Didn't affect any scenario: the lab uses `min.insync.replicas=1`, so ELR never comes into play. See "not covered". |
| A replica throttled at rate 0 | Stays out of the ISR | Can slip back in | Only the lab's `prdemote` scenario build uses this trick; it can't build case (3) on 4.2.1. Not a CC issue. |

## Findings that are not specific to 4.2.1 (same on 3.7.2), with proposals

**F1. A move never finishes when `replication_throttle` is at about 2× the partition's write rate or less** (item 30).
- Kafka counts an in-sync follower's replication bytes against the leader's quota, while blocking only out-of-sync followers.
  So the kept in-sync follower uses W of the throttle T, and the new replica gets about T − W while the log grows by W.
- At T = 1 MB/s and W ≈ 0.5 MB/s that is ~0 net, so the new replica never catches up.
- Measured at the Kafka level with CC's exact throttle lists (`k421/throttle_ab.sh`, same partition, same load):

  | throttle | 3.7.2 | 4.2.1 |
  |---|---|---|
  | 1 MB/s | never catches up (24–38 of 62 MB after 240 s) | never catches up (7–18 of 62 MB) |
  | 2 MB/s | done in 89 s | done in 65 s |

- The old 3.7.2 pass of item 30 (870 s) was at this margin, probably with lower write rates that day.
- experiment-all already computes the right minimum (`ExecutionUtils`: the leader needs W for each in-sync follower plus W for each
  out-of-sync replica). But only the throttle adjuster (#13) uses it. With a fixed `replication_throttle` and the adjuster off,
  nothing warns.
- Proposals, smallest first:
  1. Document the rule: `replication_throttle` must be at least (1 + in-sync followers + new replicas) × W per moving partition on
     its leader, plus a margin. Or run with the adjuster on.
  2. With the adjuster off, log a WARN and send an alert when a broker's throttle is below that existing need. #29's stuck-movement
     alert already fires in seconds, but it can't say why.
  3. Charge in-sync followers in #9's admission budget. This is the open follow-up from 2026-11-02; today #9 charges only the new
     replica's W.

**F2. `remove_disks` answers 500 `NotEnoughValidWindowsException` for a few minutes after every Cruise Control start** (item 1, pr40).
- #40 adds `intra.broker.goals` to `remove_disks`. `IntraBrokerDiskUsageDistributionGoal` and the I/O goal need
  `num.partition.metrics.windows` (5) *valid* windows; `IntraBrokerDiskCapacityGoal` needs 1.
- So right after a restart, or right after an execution, `remove_disks` refuses while `rebalance_disk` already answers.
  Before #40 it didn't. On the lab's 20 s windows that's ~2 min; with production windows it is 5 windows' worth.
- The same happened on 3.7.2: the 2026-11-04 #40 run's first call got "only 1 valid windows".
- Proposals:
  1. Document it on `remove_disks`.
  2. Or have `RemoveDisksRunnable` use the capacity goal's requirement (1 window), with the usage and I/O goals best-effort:
     emptying the disks is the hard part, the rest is balance.
  3. At the least, have the error say how many valid windows are missing.

Both shared findings are build behaviour, not 4.2.1, so they are proposals, not blockers.

## Coverage (all on 4.2.1, compared with 3.7.2)

Per-item details: `k421-results.md`. Logs: `runs/*-k4.2.1.log` and `runs/batch-K421-*.log`.

| phase / PR | scenarios | result |
|---|---|---|
| A — #3 #8 #10 #7 #1 #16 | run.sh 1–8, 10, 11, sA a/b | same as 3.7.2 (item 1's 21 FAILs are the stale verifier, the same set on 3.7.2 with the same build) |
| B — #4 #6 #34 #37 | 12–15, 62–64 | same; #37 shows its v2 behaviour, newer than the 3.7.2 reference |
| C — #30 #25 #13 #17 #5 #38 #9 | 16, 17, 18, 22, 23, sD2, pr5 1–8, 57, 58, C6 | same (sD2 check 1: same on 3.7.2 with the same build; it's adjuster v3's need floor, allowed by D2); C6: see below |
| D — #2 (+ no-response fix) #26 #1 bug 1 #18 #40 | 19, 20, 21, 56, sD6, pr2/outage 1, prdemote 1–12, pr40 1–5 | same (pr40 needs a warm-up, F2) |
| E — #24 #29 | 24–31, sE | same; item 30 = F1 |
| F — #15 (+ #30 #13 #26 #17 wiring) | 32–55, sF 1/2 | same; item 55's race is Kafka-side, above |
| G — #39 | 59, 60, 61, 65 | same, faster on 4.2.1 |
| #41 | pr41 all | same |

**C6** (#9's throttle-aware admission + #13, `pr13x9` "both", 4 `hot` moves onto the small broker 3 at 2 MB/s) works on 4.2.1:
- Admission went 2 → 1 → 0 → 1 per planning call. Broker 3's headroom fits about 2.
- All 4 moves finished; the execution succeeded in 423 s.
- The adjuster raised broker 3's follower throttle, then lowered it as headroom shrank (2.0 → 2.36 → 1.33 → 1.05 MB/s).
- Broker 3 was above its declared capacity in 12% of samples. The README's older fork-#9 run had 4%, but at 6 MB/s and with the
  round-robin version of #9, so the two aren't comparable.
- No same-build A/B on 3.7.2: the scenario needs a data set without other PRs' scratch topics, and yours has them (left in place).

## Lab changes (local, nothing committed)

- **`./kver.sh <version>`** switches the lab between Kafka versions. Each version keeps its own data set, and the one not running
  waits in `kdata/<version>/`; switching never deletes anything.
  - `./kver.sh` alone shows which version is running.
  - Now: 3.7.2 runs, and 4.2.1 is parked (11 GB) with its START layout and no scratch topics.
  - A switch takes ~1 min. It waits until Docker Desktop's bind mounts show the new data: once, a broker saw the old directory
    right after the swap and refused to start, which its own cluster-id check caught.
- `docker-compose.yml`, `lib.sh` and `stop.sh` take the image from `.env` (`KAFKA_IMAGE`; 3.7.2 when it's missing).
  `setup.sh` finds the current reporter jar name.
- Driver fixes:
  - `experiment-all/run.sh` names its logs `-k<version>` when not on 3.7.2.
  - `pr37/run.sh`: a grep under pipefail killed scenario 4.
  - `pr13/run.sh`, `pr13x9/run.sh`: exclude other PRs' `lab-pr*` scratch topics, which made plans of empty moves.
  - `pr13x9/run.sh`: `X9_STRATEGY` override, because #9's class is now `ThrottleAwareReplicaMovementStrategy`.
  - `pr40/run.sh`: waits for 5 valid windows (F2).
- Tools in `experiment-all/k421/`:
  - `batch3.sh`: batch runner that resets the lab between items.
  - `verdicts.sh`: compares the #15 VERDICT lines.
  - `throttle_ab.sh`: F1's test, with no Cruise Control.

## Not covered

- **`min.insync.replicas=2` with ELR on.** #13's MinISR brake reads the ISR size, and the lab runs `min.insync.replicas=1`.
  With ELR, a partition at its minimum ISR stops advancing its high watermark. I expect the brake to work the same way, but this
  run did not test it. A quick check: one topic at RF 3 / min ISR 2 on 4.2.1, pause a follower's broker, and watch the adjuster.
- **A rolling upgrade 3.7.2 → 4.2.1**, with metadata.version still at 3.7 and then raised. Only a fresh 4.2.1 cluster was tested.
  The CC client talks to both versions, so the mixed state should work, but it wasn't run.
- **The Testcontainers suites** (ExecutorTest, ExecutorRecoveryTest, the throttle helper tests) against `KAFKA_IMAGE=apache/kafka:4.2.1`.
  Upstream CI runs them on 4.3.2. They need the lab stopped (Docker memory), ~15 min.
- **Kafka 2.7.2** (BUGS-TO-FIX note 2): not started.
- **prdemote items 7/8** were never run on your 3.7.2 data set: the README leaves those executions to you. I ran them on the test
  clusters only (4.2.1, and 3.7.2-fresh in the min ISR run).

**Update 2026-11-09** (`../minisr/REPORT.md`):
- min ISR 2 with ELR is now covered on both versions.
- Same-build 3.7.2 runs of items 24–26, 30 and C6 are done: item 30 never finishes on 3.7.2 either (F1).
- Correction: prdemote item 3 answered 500 (no metric window yet, right after its CC cell's cold start) on every run. It is not a
  PASS; it passes once CC is warm.

## Lab state left

- Kafka **3.7.2** (your data set), START layout, producer only, no failed disks, and your scratch topics untouched.
- The log-dir throttle is off. Your throttle settings are back exactly as they were before the A/B:
  - `follower.replication.throttled.rate=0` on brokers 2 and 3;
  - the throttled-replica lists of `lab-prdemote-urp` (1:3,2:3,3:3,3:2), `lab-prdemote-pace` (0:3,1:2) and `lab-pr30-slow` (99:2).

  The A/B executions and `pr13x9/run.sh restore` had removed them.
- `prdemote`'s lagging followers had already caught up when 3.7.2 came back (all in the ISR); `./prdemote/run.sh 1` rebuilds them.
- `:9090` = experiment-all 8eac0099 (`builds/cc-ea-lab`), warm. It runs through pr41's cell; restart it with
  `EA_REPO=builds/cc-ea-lab EA_REPLACES=builds/cc-ea-rf ./pr41/cc.sh pr`. Without the env, that cell starts the older 9c54f088.
- To look at 4.2.1 yourself: `./kver.sh 4.2.1`, then start any cell. `./kver.sh 3.7.2` comes back.
- Remote lab untouched.
