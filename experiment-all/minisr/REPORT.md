# experiment-all with `min.insync.replicas=2` and ELR — report

Build: experiment-all **8eac0099** (`builds/cc-ea-lab`). Run 2026-11-08 12:30 to 2026-11-09 ~03:00 on the local JBOD lab.

- **4.2.1**: the test cluster from the k421 run. KRaft, MV 4.2-IV1, **ELR on**.
- **3.7.2-fresh**: a new 3.7.2 cluster with the same START layout and load, and no scratch topics. `./kver.sh 3.7.2-fresh` built it.
- Your own 3.7.2 data set stayed parked and untouched the whole time.

## Where Cruise Control gets min ISR

**From each topic, from Kafka. There is nothing to pass to CC.**

CC asks Kafka for each topic's config (describeConfigs). Kafka returns the value that applies: the topic's own setting, else the
cluster default, else server.properties. Three places read it:

| reader | how often | used for |
|---|---|---|
| Executor (`TopicMinIsrCache`) | per topic, then **cached 12 h** (`concurrency.adjuster.min.isr.retention.ms`) | #13's MinISR brake, upstream's MinISR check, the `PrioritizeMinIsr*` strategies |
| `kafka_cluster_state` | every call | its `under-min-isr` list |
| topic RF anomaly finder | own cache | the RF margin over min ISR |

**So restart CC after changing min ISR.** Otherwise the brake keeps the old value for up to 12 h. CC never reads ELR: the metadata
it uses has only the ISR.

**`config/clusterConfigs.json` (`cluster.configs.file`) is dead.** Its only reader was the ZooKeeper topic config provider, removed
in "Remove ZooKeeper (#2244)". The provider CC uses now (`KafkaAdminTopicConfigProvider`, the default and the lab's) never opens
the file. It asks Kafka for the cluster-wide value once at startup instead. Its `"min.insync.replicas": 1` has no effect. The file
and its properties line can stay or go; nothing requires them.

## Verdict

**experiment-all works with min ISR 2 on both 3.7.2 and 4.2.1, and with ELR on 4.2.1.**
- No scenario behaves differently because of min ISR 2 or ELR. Every item of the rerun batch matched its min ISR 1 run on 4.2.1
  and its 4.2.1 run on 3.7.2. The failures that did occur came from the lab harness or from Kafka 3.7's early-access JBOD.
  Both are listed below.
- At min ISR 2, Kafka behaves the same on 3.7.2 and 4.2.1. The rule that matters is "the high watermark stops while the ISR is
  below min ISR". That rule (KAFKA-15583) is already in 3.7.0, so it doesn't depend on ELR. ELR itself only adds config
  restrictions.
- **Two findings**, both on both versions, both only when a topic's **RF equals its min ISR**:
  - **F3:** #13's brake can't see a slow follower.
  - **F4:** upstream's own MinISR check cancels executions at random.

  Proposals for each are below.

## Kafka at min ISR 2, no Cruise Control (`m0.sh`)

| | 3.7.2 | 4.2.1 (ELR on) |
|---|---|---|
| per-broker `min.insync.replicas` | accepted | **refused**: "cannot be altered while ELR is enabled" |
| cluster-level value | set and removable | set, **not removable** (set it to another value instead). ELR put a cluster-level 1 there itself. |
| RF 2 / min ISR 2, follower's broker paused | ISR [1]; **high watermark frozen**; acks=1 writes accepted but not readable; acks=all times out | the same, and the paused replica is listed in the ELR |
| RF 1 with min ISR 2 | readable, and even acks=all succeeds | the same |
| RF 2 → 1 with min ISR 2 | readable | readable; the ELR still lists the removed broker (Kafka quirk; CC doesn't read it) |

CC's `describeConfigs` read returns the resolved value on both versions. RF below min ISR keeps working on both, so Kafka
evidently applies min(min ISR, RF). #5's RF decreases therefore can't stall a topic.

## #13's MinISR brake (`m1.sh`: broker 3's CPU cut during a throttled rebalance)

Identical on both versions:

| setting | Kafka | the brake |
|---|---|---|
| min ISR 1, RF 2 | broker 3 out of the ISR (AtMinISR); high watermark moving | fires: broker 3's throttle halved, no move to or from it until it's back ✓ |
| min ISR 2, RF 3 (the usual production setting) | ISR {1,2} (AtMinISR); high watermark moving | holds every move to or from broker 3 until it's back ✓ |
| min ISR 2, RF 2 (RF = min ISR) | **the ISR flaps every 15 s**: 30–33 shrinks in 6–7 min, each back within ~1 s; the high watermark follows the slow follower exactly | **blind**: CC almost never sees the follower out, so moves onto broker 3 went on. The broker-metrics brake cut broker 3 after ~3 min instead. |

**Why the ISR flaps when RF = min ISR:**
1. The leader drops the slow follower; the ISR is now below min ISR.
2. The high watermark stops at the follower's log end.
3. The follower has reached the high watermark, so it rejoins at once.

The partition's consumers then get data only at the slow follower's pace.

## Upstream's MinISR check (`m1.sh … upstream`; off by default)

When enabled (`enable_concurrency_adjuster_for=inter_broker_replica` and `min_isr_based_concurrency_adjustment=true`), it cancels an
execution when a partition is UnderMinISR without offline replicas.
- With RF 2 topics at min ISR 2, it cancelled in **2 of 4 runs**, one on each version. The cancel came whenever CC's metadata refresh
  landed in one of the 1-second flap gaps.
- The stops cleaned up completely: no reassignments, no throttles.
- At RF 3 its AtMinISR "lower the concurrency" did nothing, because the scenario already runs 1 move per broker.

## Findings and proposals

**F3. The MinISR brake can't see a slow follower when RF = min ISR** (both versions).
- Kafka 3.7+ lets that follower back into the ISR within a second, so it almost never shows up as out of sync.
- CC's broker-metrics brake still protects the broker, after ~3 min.
- Proposals:
  1. Document that the brake needs RF > min ISR (the production norm).
  2. Fuller fix: treat a broker as behind when its followers keep leaving the ISR. That needs a broker metric (IsrShrinksPerSec)
     from the reporter.

**F4. Upstream's UnderMinISR cancel is random when RF = min ISR** (both versions; off by default).
- Proposal: cancel only when a partition is UnderMinISR at two checks in a row, or document it next to F3.

**Decision (2026-11-09): no code change for F3 or F4.** F3: keep RF > min ISR on every topic. F4: keep upstream's MinISR
check off (its default). This test is closed.

**Operator notes** (no code change):
- Restart CC after changing `min.insync.replicas`, because of the 12 h cache.
- CC's metrics reporter writes with acks=all. Give `__CruiseControlMetrics` RF > min ISR, or set
  `cruise.control.metrics.topic.min.insync.replicas`. The lab's metrics topic is RF 2, so it kept 1 during these runs
  (`minisr.sh`).
- With ELR on, set min ISR per topic or cluster-wide, never per broker.

F1 and F2 from the k421 report still stand, unchanged at min ISR 2.

## The experiment-all items at min ISR 2 (`m4.sh`)

Each min ISR 2 item log was compared with the same item at min ISR 1 on 4.2.1 and with 4.2.1 at min ISR 2 (`compare.sh`).

| items | 4.2.1 @2 vs @1 | 3.7.2-fresh @2 vs 4.2.1 @2 |
|---|---|---|
| 3 failed log dir, 17 kafka3 down mid-move, 56 offline dir | same | same |
| 16, 18, 22 throttles (operator default, adjuster off, raised) | same | same |
| 26 #24 stop mid-task | same (see † below) | same (†) |
| 19 #2 disk rollback | same (0 futures / 0 async-delete left) | same |
| 59 #39 queued disk rebalance | same | CC side same; the 8 log-dir moves didn't finish in 900 s (3.7 JBOD) |
| 20 detection, 21 self-heal | same | 20 same; 21 healed with the 5 MB/s throttle but timed out (3.7 holds retention while log-dir moves run) |
| sD2 | same (check 1 = v3's floor, as always) | same |
| sD6 scoped self-heal | same (4 PASS) | same |
| pr2 outage 1 | same (0 DEAD) | same |
| C6 #9 × #13 | same in substance (445 s vs 423 s) | same: succeeded in 389 s; broker 3 above its declared capacity in 11% of samples (8% on 4.2.1); rerun after the cleanup, because scratch topics changed its plan the first time |
| pr40 remove_disks | all checks OK | identical |
| pr41 RF change | PASS | identical |
| pr5 RF decrease | same (every decrease follows the PR rule) | 1–7 same; 8's setup failed: an evacuation log-dir move got stuck (3.7 JBOD), and CC rightly refused the RF change because of the resulting offline replica |
| prdemote demote a disk | same | same: dry runs 3–6 and 12 PASS, rerun with CC warm (the first run hit 500s with no metric window yet); executions 7 and 8 same |
| 43, 46 #15 recovery | same ("nothing dangling") | same |
| 58 #38 | same | same |

† One check in item 26, "gauge non-zero while idle", varies between 1 and 5 samples on every run. All of those samples fall within
1.2 s of a state change, and the driver samples `/state` only every 2 s. That's a measurement limit of the driver, not CC.

Neither prdemote build at min ISR 2 could make its case (3), a partition with no follower in the ISR. The frozen high watermark lets
the throttled follower rejoin, the same mechanism as the flapping above.

## 3.7.2 same-build comparisons that the k421 report lacked (fresh 3.7.2, min ISR 1)

| item | 3.7.2-fresh vs 4.2.1 |
|---|---|
| 24 MBean inventory | identical (111 documented, 121 live) |
| 25 inter-broker gauges | same, all PASS |
| 26 stop mid-task | same (†) |
| 30 inter-broker under a 1 MB/s throttle | **same: it never finishes on 3.7.2 either**. After 900 s it hovered at 55–65 of 69 MB, with #29's stall alert. That's F1 through CC; the 870 s pass on your data set was a lucky margin. |
| C6 #9 × #13 | same: succeeded, 4 moves; broker 3 above its declared capacity in 10% of samples (12% on 4.2.1) |

## Corrections to the k421 report

- **prdemote item 3** answered 500 (no metric window yet) on every run, the earlier 4.2.1 run included. It runs right after its CC
  cell's cold start, so it's a harness issue; the report counted it as PASS. Items 4–6 and 12 pass when CC has its windows.
- Item 30 and C6 now have their same-build 3.7.2 runs, in the table above.

## Lab changes (local, nothing committed)

- `kver.sh` holds two data sets of one version: `./kver.sh 3.7.2-fresh` is a second 3.7.2 set. `.env` gets `KAFKA_SET`; `lib.sh`
  exposes `KSET`.
- `experiment-all/run.sh` names item logs `-k<set>` plus `$EA_LOG_SUFFIX`, e.g. `-minisr2`. That prevents a rerun from overwriting
  the earlier logs, which happened once: they were restored from `runs/k421-minisr1/`.
- `pr13/run.sh` scenario 9 has new options:
  - `LAGT_MINISR`, `LAGT_ASSIGN` (RF 3);
  - `PRESTARVE=1` cuts broker 3 before the POST. The lighter lab finishes the moves before broker 3 falls behind otherwise.
  - `PRESTARVE_WAIT=<s>` waits a fixed time instead, needed when RF = min ISR;
  - `KAFKA_CPUS`: the scenario now puts broker 3 back to 0.6 cpu, not 1.0.
- New tools in `experiment-all/minisr/`:
  - `minisr.sh [1|2]` shows or sets the cluster min ISR; it keeps the metrics topic at 1.
  - `m0.sh` runs the Kafka-only checks.
  - `m1.sh [rf2|rf3] [upstream]` runs the brake scenario with an ISR/ELR/high-watermark sampler.
  - `m4.sh` runs the item batch.
  - `compare.sh A B` compares two item logs.

## Lab state left

- Kafka **3.7.2, your data set** is back, untouched during the test:
  - min ISR never changed there (default 1);
  - START layout, producer only;
  - your throttles: follower rate 0 on brokers 2 and 3, and the throttled-replica lists of `lab-pr30-slow`, `lab-prdemote-pace`
    and `lab-prdemote-urp`;
  - your scratch topics.
- `:9090` = experiment-all 8eac0099, warm. Restart it with `EA_REPO=builds/cc-ea-lab EA_REPLACES=builds/cc-ea-rf ./pr41/cc.sh pr`.
- Parked, min ISR back to 1, no scratch topics:
  - `kdata/4.2.1/` (7 GB);
  - `kdata/3.7.2-fresh/` (10 GB), a clean 3.7.2 for same-build comparisons.

  `./kver.sh 4.2.1`, `./kver.sh 3.7.2-fresh` and `./kver.sh 3.7.2` switch between them; `./experiment-all/minisr/minisr.sh 2`
  turns on min ISR 2 on whichever is running.
- 48 GB free. Remote lab untouched.

## Not covered

- A rolling upgrade from 3.7.2 to 4.2.1.
- The Testcontainers suites on 4.2.1.
- Kafka 2.7.2.
- ELR's actual leader election: electing from the ELR after every ISR member dies.
- min ISR 3: the lab has only 3 brokers, so RF ≥ 4 isn't possible.
