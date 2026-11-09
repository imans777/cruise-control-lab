# Local JBOD Kafka lab — manual testing of PR #16

The lab was first built for this PR; this is its original narrative. Paths and commands
are those of the lab today (see the top-level README.md).

PR under test: [imans777/cruise-control#16](https://github.com/imans777/cruise-control/pull/16)
— `IntraBrokerDiskIORateDistributionGoal`, which balances *estimated disk I/O
rate* (`NW_IN + w × NW_OUT`) across a broker's disks rather than disk *space*.

**No script in here ever runs a rebalance.** They only create, load, and report.
The rebalance requests are yours to run — see [Running the test](#running-the-test).

## What it builds

- Three Kafka **3.7.2** KRaft brokers in Docker (combined `broker,controller`),
  **three log dirs each** (`/var/lib/kafka/d1,d2,d3`), bind-mounted into `b1/`,
  `b2/`, `b3/` here so you can see the data in the editor.
- `metadata.log.dir` is kept **outside** `log.dirs` (in `bN/meta`), so
  `__cluster_metadata` consumes no space or I/O on the disks under test.
- Four topics at **RF=2**, with different load levels, including an empty one:

  | topic | partitions | size/replica | produce | consumer groups |
  |------|-----|---------|-----------|---|
  | `hot`   | 6 | 500 MB  | 6144 KB/s | 3 |
  | `warm`  | 6 | 250 MB  | 3072 KB/s | 1 |
  | `cold`  | 6 | 1000 MB | 1536 KB/s | 0 |
  | `empty` | 3 | 0       | none      | 0 |

- Cruise Control runs **on the host** from the PR worktree, on port 9090, on the
  Jetty servlet path (`vertx.enabled=false`). The Vert.x app cannot start in this
  build — `RouterBuilderException: Cannot load the spec in path
  jar:file:…/cruise-control-0.1.0-SNAPSHOT.jar!/yaml/base.yaml` — so there is no
  bundled Swagger UI. Use `curl`; everything below does.

## Two scenarios

`plan/placement.py` builds one of two, selected by `PROFILE` (set in `lib.sh`,
default `coexist`). Switching profiles means rebuilding the topics:
`./stop-load.sh`, delete the old topics, then `./topics.sh`.

| profile | topics | what it shows |
|---|---|---|
| `coexist` (default) | `fast`, `bulk`, `mid`, `idle` | both the I/O goal **and** the disk-usage goal start violated and both can reach `FIXED` — i.e. they cooperate |
| `hotspot` | `hot`, `warm`, `cold`, `empty` | a pure I/O hotspot; only the I/O goal has work |

`python3 plan/placement.py solve` proves a profile **before** you spend 30
minutes building it. For each broker it checks (a) that the starting layout is
out of band in both dimensions, so each goal has work — `FIXED` requires a goal
to *change something* and succeed, since `GoalOptimizer` records a goal as
violated-before only when `hasDiff || !succeeded`, and a goal that changes
nothing reports `NO-ACTION` — and (b) that an assignment inside **both** bands
exists at all, found by local search rather than asserted.

### Why `hotspot` can never get both to FIXED

Worth understanding, because it is the trap this whole exercise fell into.
`hotspot` is asymmetric: broker 3 leads only one `hot` partition, so its single
`hot` leader (~5650 KB/s) is *above* its broker's I/O average (~4470) and eats
the entire upper band. That disk can therefore hold almost nothing else — but it
still needs its ~1360 MB share of space, and the only space-carrying replicas
available (`cold`, ~1000 MB) bring 250-500 KB/s each, which pushes it back out
of band. No assignment satisfies both. `placement.py solve` reports exactly this.

### The `coexist` design

The fix is **orthogonal topic classes**, so each goal has moves that barely
disturb the other dimension:

| topic | size/replica | produce | consumer groups | leader I/O | follower I/O |
|---|---|---|---|---|---|
| `fast` | 120 MB | 6144 KB/s | 2 | 4096 | 1024 |
| `bulk` | 600 MB | 384 KB/s | 0 | 128 | 64 |
| `mid` | 280 MB | 1536 KB/s | 1 | 768 | 256 |
| `idle` | 0 | none | 0 | 0 | 0 |

`fast` is small and hot — moving one fixes I/O at almost no space cost. `bulk` is
big and nearly idle — moving one fixes space at almost no I/O cost. So the I/O
goal and the usage goal can each do their job without undoing the other's.

All four topics use the same symmetric assignment
(`p0:[1,2] p1:[1,3] p2:[2,3] p3:[2,1] p4:[3,1] p5:[3,2]`), so **every broker
holds exactly 2 leaders and 2 followers of every topic** — identical replica
multisets, identical bands, no broker that is structurally impossible.

Per broker: I/O 12672 (avg 4224, band `[3083, 5365]`), space 4000 MB
(avg 1333, band `[973, 1693]`). The starting layout, applied uniformly:

| disk | replicas | I/O | space |
|---|---|---|---|
| `d1` | 2 `fast`L + 2 `fast`F + 2 `mid`L | **11776 OVER** | 1040 ok |
| `d2` | 2 `bulk`L + 2 `bulk`F | 384 under | **2400 OVER** |
| `d3` | 2 `mid`F + 4 `idle` | 512 under | 560 under |

Both dimensions violated, and a both-balanced target exists, e.g.
`{fastL, bulkF, bulkF}` = I/O 4224 / space 1320,
`{fastL, bulkL, bulkL}` = 4352 / 1320,
`{2 fastF, 2 midL, 2 midF, idle}` = 4096 / 1360.

### `coexist` — verified result

Live per-replica I/O matched the design to within 1 KB/s (`fast`L 4097 vs 4096,
`bulk`F 63 vs 64, `mid`L 773 vs 768, `idle` 0), and all three brokers started
symmetric: `d1` I/O **OVER**, `d2` space **OVER**, `d3` both under.

`proposals?rebalance_disk=true` then returned **both goals FIXED**:

```
IntraBrokerDiskCapacityGoal             NO-ACTION
IntraBrokerDiskIORateDistributionGoal   FIXED
IntraBrokerDiskUsageDistributionGoal    FIXED
12 intra-broker movements, 4764 MB
```

Space, read back from the model's own load tables (so independent of the status
string) — every disk on every broker inside its band afterwards:

| broker | `d1` | `d2` | `d3` | band after |
|---|---|---|---|---|
| 1 | 1252 → 1620 | 2549 → 1414 | 649 → 1415 | [1083, 1883] |
| 2 | 1207 → 1528 | 2533 → 1392 | 601 → 1420 | [1056, 1837] |
| 3 | 1211 → 1561 | 2531 → 1407 | 614 → 1390 | [1060, 1845] |

And the proposals touched **only `fast` and `bulk`** — exactly the orthogonal
pair the profile was built around: `fast` (small, high I/O) to fix I/O, `bulk`
(big, near-idle) to fix space, with `mid` and `idle` left alone. That is the
mechanism working, not a coincidence.

Caveat: this profile is more fragile than `hotspot`, because it depends on both
bands being in a particular state at once while `fast` partitions grow ~1 MB/s
between retention sweeps. If you get `FIXED`/`VIOLATED`, check `./diskio.sh`
for size drift before concluding the goals cannot cooperate.

### `coexist` — reproduced on a clean rebuild (2026-10-12)

Rebuilt from empty log dirs after the disk incident, to confirm the result is a
property of the design and not of one lucky cluster state. Same verdict:

```
numIntraBrokerReplicaMovements   12
intraBrokerDataToMoveMB          4829
numReplicaMovements               0      <- nothing crosses a broker
numLeaderMovements                0
monitoredPartitionsPercentage   100.0

IntraBrokerDiskCapacityGoal             NO-ACTION
IntraBrokerDiskIORateDistributionGoal   FIXED
IntraBrokerDiskUsageDistributionGoal    FIXED
```

The starting layout came up symmetric on all three brokers, which is the premise
both goals need in order to be simultaneously violated:

| disk | I/O | space | holds |
|---|---|---|---|
| `d1` | ~11.5–12.2k KB/s — **OVER** (limit ~5.3k) | ~1.3 GB — ok | `fast` leaders + `mid` leaders |
| `d2` | ~0.4k — under | ~2.56 GB — **OVER** (limit ~1.9 GB) | `bulk` |
| `d3` | ~0.5k — under | ~0.62 GB — under | `idle` + `mid` followers |

All ten proposals have `oldReplicas == newReplicas` — only the log dir changed, so
every move is intra-broker — and they touch **only `fast` and `bulk`**, never `mid`
or `idle`. That is the mechanism, visible in the output: `fast` is small and hot so
moving it fixes I/O almost for free in space terms, `bulk` is big and idle so moving
it fixes space almost for free in I/O terms. The goals only fight when one replica
dominates both dimensions at once, which is precisely why `hotspot` cannot do this.

Note `numIntraBrokerReplicaMovements` is 12 while there are 10 proposals: a
partition whose two replicas both move counts twice.

### The `indivisible` scenario — when no balanced layout exists

`PROFILE=indivisible` (**4 disks per broker**, `NDISKS=4`) answers a different
question from the other two: not "can the goal balance this?" but **"what does it
do when balancing is impossible?"**

Six equally sized non-empty replicas per broker over four disks. 6 does not divide
by 4, so some disk must carry 2 units where the mean is 1.5 — and ±27% of 1.5 does
not reach 2. One topic `even`, 9 partitions at RF=2, gives exactly 6 replicas per
broker (3 leaders + 3 followers); 3 consumer groups make the I/O multiset
`{5P,5P,5P,P,P,P}`. The group count is the one tuned parameter: at 1 or 2 groups
the I/O multiset splits perfectly even and the scenario would prove nothing.

**`./placement.py feasibility` enumerates all 4⁶ placements** — `solve` uses local
search, which can only ever say "found one"; proving that *nothing* works needs
enumeration, and 4096 cases is free:

```
broker 1: 10 replicas over 4 disks
  space total 2400 MB   avg  600  band [438, 762]
  I/O   total 9216 KB/s avg 2304  band [1682, 2926]
    best for SPACE : replicas/disk (2,2,1,1)  space viol  8.7%  I/O viol 39.1%
    best for I/O   : replicas/disk (1,1,1,3)  space viol 57.5%  I/O viol  8.7%
    => space INFEASIBLE (best 8.7%), I/O INFEASIBLE (best 8.7%)
    would become satisfiable at threshold 1.375 (currently 1.3)
```

The part worth noticing is that **the two optima are different placements**. Space
wants the replicas spread 2/2/1/1; I/O wants 1/1/1/3 — three disks with one leader
each and all three followers together. Each optimum is badly violated on the other
dimension, so the goals disagree about *where to go* as well as both being unable
to arrive.

#### Three regimes, selected by `disk.balance.threshold`

| threshold | best space | best I/O | best **both** | regime |
|---|---|---|---|---|
| 1.1 – 1.35 | 26.7% → 2.7% | 26.7% → 2.7% | 51% → 35% | **neither** satisfiable → both `VIOLATED` |
| 1.375 – 1.6 | 0.0% | 0.0% | 32.9% → 3.4% | each **alone**, not together → **priority decides** |
| ≥ 1.7 | 0.0% | 0.0% | 0.0% | both satisfiable **together** |

#### Measured: regime 1 (threshold 1.3)

```
Optimization has 0 inter-broker replica(0 MB) moves, 15 intra-broker replica(6556 MB) moves
  IntraBrokerDiskCapacityGoal(NO-ACTION)
  IntraBrokerDiskIORateDistributionGoal(VIOLATED)
  IntraBrokerDiskUsageDistributionGoal(VIOLATED)
```

Both `VIOLATED` — and that is **correct reporting, not a goal failing**. The 15
moves are real work: `d1` went from 2633 MB down to 440. The achieved per-disk
space split was `[1316, 443, 440, 434]`, i.e. replica counts (3,1,1,1) — the **I/O**
optimum, because `IntraBrokerDiskIORateDistributionGoal` is listed first. Predicted
cost to space at that layout: 57.5%. Measured: 57.4%.

#### Measured: regime 2 (threshold 1.4), and why one run is not enough

With `Capacity, IORate, Usage`, five trials:

```
Usage    VIOLATED = 5/5
IORate   FIXED = 3/5,  VIOLATED = 2/5      (9 moves when FIXED, 11 when not)
```

The higher-priority goal reaches its own optimum and reports `FIXED`; the
lower-priority one cannot and reports `VIOLATED` — exactly what the table predicts
for this regime. `IORate` is only `FIXED` in 3 of 5 runs because its margin here is
about 4%: the I/O optimum puts all three followers on one disk at ~1516 KB/s
against a lower limit of ~1455. **The first single run I looked at returned
`VIOLATED` and was misleading.** Use `./trials.sh`.

#### Measured: priority decides the LAYOUT, not just the status

Same cluster, same threshold 1.4, only `intra.broker.goals` reordered. Five trials
each, plus one detailed run to read the achieved per-disk space table:

| goal order | Usage | IORate | achieved split (MB) | replica counts |
|---|---|---|---|---|
| `Capacity, IORate, Usage` | `VIOLATED` 5/5 | `FIXED` 3/5 | `[1336, 437, 429, 416]` | **(3,1,1,1)** = I/O optimum |
| `Capacity, Usage, IORate` | `FIXED` 5/5 | `VIOLATED` 5/5 | `[863, 849, 448, 427]` | **(2,2,1,1)** = space optimum |

Identical on all three brokers, and each matches the optimum that
`./placement.py feasibility` predicted for whichever goal leads. This is the
cleanest available demonstration that the position of a goal in
`intra.broker.goals` is not a tie-breaker — when the two goals cannot both be
satisfied it selects which physical layout the cluster ends up in.

Note `Usage` is `FIXED` 5/5 while `IORate` managed only 3/5 in the mirror case:
the space optimum has more slack at threshold 1.4 than the I/O optimum, whose
followers-on-one-disk arrangement sits ~4% inside the lower limit.

#### Executed, not dry-run: what actually landed on each disk

`./bench.sh <label>` runs a full cycle — restore the designed start layout
(broker restart to clear the 3.7.2 retention stall, re-pin, re-elect), wait for the
windows to age out the move traffic, dry-run, **execute for real**, wait for the
executor, then read the live placement back. `plan/roles.py` summarises it by
**leaders per disk**, which is the number the question actually turns on and the
one Cruise Control will not print.

Both runs below are real executions on the same restored start layout at
threshold 1.4, differing only in goal order.

| | dry run | leaders/disk | follower layout | disks outside I/O band |
|---|---|---|---|---|
| `Capacity, Usage, IORate` | Usage `FIXED`, IORate `VIOLATED` | (0,1,1,1) | paired `{F,F}` | **3** — one per broker |
| `Capacity, IORate, Usage` | both `VIOLATED` | (1,0,1,1) | **all three together** | **1** — marginal |

```
usage-first, broker 1:              IORate-first, broker 1:
  d1  I/O 1040 under  L=0 F=2         d1  I/O 2927 ok     L=1 F=0
  d2  I/O 2650 ok     L=1 F=0         d2  I/O 1536 under  L=0 F=3
  d3  I/O 3156 ok     L=1 F=1         d3  I/O 2927 ok     L=1 F=0
  d4  I/O 2649 ok     L=1 F=0         d4  I/O 2927 ok     L=1 F=0
```

The mechanism is visible in the follower column. The usage goal is **indifferent
to leader/follower roles** — it only moves bytes — so its (2,2,1,1) split paired
two followers on one disk and left it stranded at 1040 KB/s against a 1500 floor,
on every broker. The I/O goal instead **consolidates all three followers onto one
disk**, which is the only way to leave exactly one leader on each of the other
three. Brokers 2 and 3 came out entirely inside the I/O band that way.

Note what did **not** happen: no disk ended up with two leaders. The usage goal's
space optimum is role-blind, so whether it pairs `{L,L}` or `{L,F}` is luck, not
design — on this profile it happened to pair followers. A scenario that *forces*
leader stacking needs size and I/O anti-correlated; that is the `stacked` profile.

#### What you cannot see, and why it matters

There is no way to read the achieved per-disk **I/O** out of Cruise Control: the
load tables carry `DISK(MB)`, `NW_IN`, `NW_OUT` per *broker* and only `DISK(MB)`
per *log dir*. And the proposals never name a log dir — `ExecutionProposal`
[renders only broker ids](../cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/ExecutionProposal.java#L273-L277):

```java
return String.format("{%s, oldLeader: %d, %s -> %s}", _tp, _oldLeader.brokerId(),
                     _oldReplicas.stream().mapToInt(ReplicaPlacementInfo::brokerId)...
```

so an intra-broker proposal reads `{even-3, oldLeader: 1, [1, 3] -> [1, 3]}` —
identical source and target. The *only* ways to know which disk a replica is headed
for are to infer it from replica counts in the space table, or to execute and run
`./diskio.sh`. This is the sharpest form of the reviewability point raised on the PR.

## The hotspot scenario

Broker 1 is an engineered I/O hotspot. All three `hot` leaders it owns are
pinned onto `d1`, while **disk space is exactly even** across its three disks:

| disk | replicas | space | I/O rate |
|------|----------|-------|----------|
| `d1` | 3 × `hot` leader + 6 × `warm` follower | 3000 MB | **18432 KB/s** |
| `d2` | 3 × `cold` leader | 3000 MB | 1536 KB/s |
| `d3` | 2 × `hot` F, 2 × `cold` F, 2 × `empty` L | 3000 MB | 2560 KB/s |

With `disk.balance.threshold=1.3` the I/O limits are `[5482, 9537]` around an
average of 7509 — `d1` is 145% over, `d2` and `d3` are both under.

Even space is the point, twice over:

- the two existing space goals (`IntraBrokerDiskCapacityGoal`,
  `IntraBrokerDiskUsageDistributionGoal`) have nothing to propose, so anything
  you see comes from the new goal;
- starting from perfect balance, **every** action the I/O goal proposes makes
  space strictly *less* balanced. The old `actionAcceptance` rejected any action
  that did not strictly improve balance, so on `main` nothing gets through. The
  PR accepts it because both disks stay inside the limit. That is PR change #5,
  and it is required for the scenario to produce anything at all.

`plan/placement.py` is the single source of truth for all of this — topics,
replica placement, log dirs, rates and sizes. Edit it to play with other
scenarios; everything else is derived from it.

### What counts as "balanced", and how to tune it

`IntraBrokerDiskIORateDistributionGoal` has **no threshold config of its own** —
it reuses `disk.balance.threshold`
([IntraBrokerDiskIORateDistributionGoal.java:110](../cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/analyzer/goals/IntraBrokerDiskIORateDistributionGoal.java#L110)):

```java
balancePercentageWithMargin = (resourceBalancePercentage(Resource.DISK) - 1) * BALANCE_MARGIN;  // 0.9
upper = averageDiskIORate * (1 + balancePercentageWithMargin);
lower = averageDiskIORate * max(0, 1 - balancePercentageWithMargin);
```

`averageDiskIORate` is the mean over one broker's **alive** disks, so the band is
always relative — never an absolute KB/s figure — and is recomputed per broker.
A disk is "balanced" iff its rate falls within `[lower, upper]`.
`updateGoalState` sets `_succeeded = false` (status `VIOLATED`) if *any* alive
disk on *any* broker is outside, which is why one stubborn disk makes the whole
goal report VIOLATED.

| `disk.balance.threshold` | band around the average |
|---|---|
| 1.05 | ±4.5% |
| 1.10 (default) | ±9% |
| 1.30 (this lab) | ±27% |
| 1.50 | ±45% |

So the knob is `disk.balance.threshold` — **but it also drives
`IntraBrokerDiskUsageDistributionGoal` (intra-broker disk *space*) and
`ClusterModelStats`.** You cannot loosen the I/O band without loosening the
space band by exactly the same amount. The PR acknowledges this ("The balance
threshold reuses `disk.balance.threshold`"); if you want independent control,
that is a fair review point — the goal would need its own
`intra.broker.disk.io.balance.threshold`. The one I/O-specific knob the PR adds
is `intra.broker.disk.io.read.weight`, which changes *what* is measured
(`NW_IN + w x NW_OUT`), not how tight the band is.

`BALANCE_MARGIN = 0.9` is a hardcoded anti-churn shrink: the goal aims slightly
tighter than you asked, so small drifts do not immediately re-trigger it.

### Why `disk.balance.threshold=1.3`

Forced, not chosen. The space band is `±(threshold−1)×0.9` of the per-disk mean,
so at the default 1.1 it is only ±270 MB on a 3000 MB disk — smaller than one
500 MB `hot` replica. Every candidate action would violate the space limit and
the I/O goal could never act, whatever the PR does. At 1.3 the band is ±810 MB.
The goal reuses `disk.balance.threshold` for I/O, a limitation the PR notes.

## Run order

```bash
cd cruise-control-lab

./setup.sh                 # cluster id, compose up, JBOD assertion, metrics topic   ~1 min
./topics.sh                # create + pin + elect + verify + pre-fill ~21 GB    ~15-20 min
./load.sh                  # steady producers + consumer groups                      instant
./start-cc.sh              # Cruise Control from the PR worktree (own terminal)       ~30 s
./status.sh                # wait until it reports READY (5 monitored windows)         ~2 min
./diskio.sh                # per-disk I/O, i.e. what the goal sees
```

`./elect.sh` restores preferred leadership and verifies it. **Run it after any
broker restart.** The hotspot exists only because broker 1 holds the hot
*leaders* — a follower contributes `NW_IN` but no `NW_OUT` — and a restart fails
leadership over to the other replica. `./status.sh` checks leadership too.

`./topics.sh --no-prefill` skips the slow part if you only want the topology.

Teardown: `./stop.sh` (keeps data) or `./stop.sh --wipe` (deletes it and forces a
reformat next time). `docker rmi apache/kafka:3.7.2` reclaims the image.

### Timing

`./status.sh` reports READY after 5 monitored windows (~2 min), but **the rates
are not trustworthy then** — give it **5–8 minutes after `./load.sh`** and
confirm with `./diskio.sh`.

Why: `NW_IN`/`NW_OUT` are *averages over every retained window*
([Load.java:92](../cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/model/Load.java#L92)
— only `DISK` uses the latest value). Until every retained window contains
steady-state traffic, the quiet gap between the pre-fill and `./load.sh` is
averaged in and every rate reads as a *fraction* of the truth. Measured on this
lab: ~2.5 min after `./load.sh`, `hot` partitions reported `NW_IN` 190 KB/s
against a real 1024 KB/s — almost exactly 1/5, one good window out of five — and
the apparent hotspot was on the *wrong disk*, because `cold` was pre-filled last
and its stale pre-fill windows were still in the average. After ~7 minutes the
live numbers matched the design:

```
broker 1:  I/O avg 7185.6  limits [5245.5, 9125.7]      (design: 7509 / [5482, 9537])
   d1  I/O 17417.1 OVER   space 3452.9 ok    (design: 18432 OVER, 3000)
   d2  I/O  1477.9 under  space 3065.5 ok    (design:  1536 under, 3000)
   d3  I/O  2661.7 under  space 3101.7 ok    (design:  2560 under, 3000)
```

This is the single easiest way to get a confusing result: run the rebalance too
early and you get no proposal, or a proposal for the wrong disk. **Always check
`./diskio.sh` against `./diskio.sh --expect` first.** The separate goal-side
requirement is that all `num.partition.metrics.windows` windows be valid, since
`AbstractGoal.configure` takes `_numWindows` from
`num.partition.metrics.windows` and `clusterModelCompletenessRequirements()`
demands all of them.

## Running the test

```bash
CC=http://localhost:9090/kafkacruisecontrol
```

### 1. Check the premise first

```bash
./diskio.sh                # live cluster: broker 1 d1 ~18432, d2 ~1536, d3 ~2560 KB/s
./diskio.sh --expect       # the DESIGNED STARTING layout, from plan/placement.py
```

`--expect` is the engineered hotspot **before** any rebalance, so it is
deliberately **unbalanced** — `d1` sits far over the limit and `d2`/`d3` far
under. That imbalance is the problem the goal exists to find; it is a reference
to check the live cluster against, **not** a target state. The two outputs
should look the same before you rebalance.

If `d1` is far below 18432 the consumer groups are not keeping up
(`docker logs cclab-cons-hot-0`). If all three disks look inflated, a pre-fill
window is still in the average — wait longer (see Timing).

### 2. The rebalance (run this yourself)

`rebalance` is asynchronous: the first call returns a progress document and a
`User-Task-ID`; re-issue with that header until you get a `summary`.

```bash
# dryrun=true is also the default (ParameterUtils.getDryRun()), passed here for clarity
curl -s -D /tmp/cc.h -X POST \
  "$CC/rebalance?rebalance_disk=true&dryrun=true&verbose=true&json=true" > /tmp/cc.json

ID=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/cc.h | tr -d '\r')
curl -s -X POST -H "User-Task-ID: $ID" \
  "$CC/rebalance?rebalance_disk=true&dryrun=true&verbose=true&json=true" | python3 -m json.tool
```

Or the GET form, which is always a dry run:

```bash
curl -s "$CC/proposals?rebalance_disk=true&verbose=true&json=true" | python3 -m json.tool
```

Quick look at just the interesting fields:

```bash
curl -s "$CC/proposals?rebalance_disk=true&json=true" | python3 -c '
import json,sys
d=json.load(sys.stdin)
s=d.get("summary",{})
for k in ("numIntraBrokerReplicaMovements","numInterBrokerReplicaMovements",
          "numLeaderMovements","intraBrokerDataToMoveMB"):
    print(f"{k}: {s.get(k)}")
print("goals:")
for g in d.get("goalSummary",[]):
    print(f"  {g.get(\"goal\")}: {g.get(\"status\")}")'
```

**What to look for**

| Check | Expected on the PR |
|---|---|
| `goalSummary` length | **3**, including `IntraBrokerDiskIORateDistributionGoal` (changes #1, #3) |
| the two space goals | `NO-ACTION` — space was already balanced |
| `numIntraBrokerReplicaMovements` | **> 0** |
| `numInterBrokerReplicaMovements`, `numLeaderMovements` | 0 — this mode only moves between disks |
| each proposal's `oldReplicas` / `newReplicas` | same broker; only the log dir changed |
| swaps | appear as **pairs** exchanging two replicas between the same two dirs. A lone one-way move where a swap was intended means change #4 regressed |

The goal may report `VIOLATED` rather than `FIXED` if its greedy move-then-swap
does not find the balanced assignment that exists. That is still a pass — judge
by the movement count and by `./diskio.sh` before/after, not by the status alone.

### 3. Negative check — explicit goals are still rejected

```bash
curl -s -w '\nHTTP %{http_code}\n' -X POST \
  "$CC/rebalance?rebalance_disk=true&goals=IntraBrokerDiskCapacityGoal&json=true"
```

Expect **HTTP 400**, "Rebalance disk mode does not support explicitly specifying
goals in request."

### 4. The read weight (change #2)

Edit `intra.broker.disk.io.read.weight` in `cc/overlay-pr.properties`, restart
Cruise Control, wait 100 s, repeat step 2.

- `1.0` — reads counted equally with writes (the default).
- `0.0` — writes only. Broker 1 becomes `d1` 6144, `d2` 768, `d3` 2560 — still
  unbalanced, but a different and smaller proposal set.
  Preview it without restarting: `./diskio.sh 0.0`.
- `-1.0` — Cruise Control must refuse to start:
  `ConfigException … Invalid value -1.0 for configuration intra.broker.disk.io.read.weight: Value must be at least 0`.

### 5. Goal ordering — this changes the result a lot

Three overlays ship, differing only in `intra.broker.goals`:

| overlay | order | what it is for |
|---|---|---|
| `cc/overlay-pr.properties` | Capacity, **IORate**, Usage | the default here: the I/O goal gets priority |
| `cc/overlay-pr-usage-first.properties` | Capacity, Usage, **IORate** | exercises PR change #5 |
| `cc/overlay-pr-io-only.properties` | Capacity, **IORate** | cleanest isolation of the new goal |

Goals run in priority order and a lower-priority goal may not break a
higher-priority one. **With the usage goal first, it wins**: measured on this
lab it reported `FIXED`, moved 4.2 GB to level disk *space*, and left
`IntraBrokerDiskIORateDistributionGoal` at `VIOLATED` with nothing it could
still do — the net proposal was a space rebalance, not an I/O one:

```
IntraBrokerDiskCapacityGoal             NO-ACTION
IntraBrokerDiskUsageDistributionGoal    FIXED       <- won
IntraBrokerDiskIORateDistributionGoal   VIOLATED    <- could not act
  broker 1 space  d1 5456 -> 4396   d3 5456 -> 4341   d2 3114 -> 5289
```

With the I/O goal first, the same cluster gives the result we actually want
(verified; derived per-disk I/O, since CC's output has no per-disk NW columns):

```
IntraBrokerDiskCapacityGoal             NO-ACTION
IntraBrokerDiskIORateDistributionGoal   FIXED       <- won
IntraBrokerDiskUsageDistributionGoal    VIOLATED

broker 1  I/O avg 7293  limits [5324, 9263]
   d1  17700 OVER  ->   8229 ok      d2  1478 under ->  6353 ok
   d3   2702 under ->   7298 ok
moves: hot-0 d1->d2, hot-1 d1->d3, cold-4 d3->d1   (+2 more on broker 3)
```

Two of the three co-located `hot` leaders move off `d1`, and a `cold` follower
moves the other way to keep space level — `hot-1 d1->d3` paired with
`cold-4 d3->d1` is a genuine **swap**, i.e. PR change #4 working.

The cost is real and is just what goal priority means: the usage goal now ends
`VIOLATED`, because the I/O goal pushed 1.5 GB onto broker 3's `d3` and the
lower-priority usage goal cannot undo it without breaking I/O balance
(b3 space ends 520 / 1609 / 3455 MB). You are choosing I/O balance over space
balance.

So put the I/O goal **above** the usage goal when the I/O goal is what you want
to see. The trade-off is that the usage goal is then no longer one of the I/O
goal's `optimizedGoals`, so its `actionAcceptance` is never consulted and
**change #5 is not exercised** — switch to the usage-first overlay for that one
comparison, and read it as "did the usage goal let anything through at all".

Note the usage goal only had work to do because replica sizes had drifted (see
the retention bug in the gotchas). With sizes even, it should report
`NO-ACTION` in either order.

### 5b. Demoting the I/O goal — and why one dry run proves nothing

There is **no request parameter** for goal order. `ParameterUtils.getGoals()` has an
explicit branch for disk mode:

```java
if (isRebalanceDiskMode) {
  if (!goals.isEmpty()) {
    throw new UserRequestException("Rebalance disk mode does not support explicitly specifying goals in request.");
  }
  // Use the simple class names of the configured intra-broker goals in the order of priority.
  return config.getList(AnalyzerConfig.INTRA_BROKER_GOALS_CONFIG).stream()
```

So `goals=` returns **HTTP 400** and the only lever is the order of
`intra.broker.goals`, which needs a CC restart:

```bash
pkill -f KafkaCruiseControlMain
OVERLAY=$PWD/cc/overlay-pr-usage-first.properties ./start-cc.sh > logs/cc-usage-first.out 2>&1 &
# ~6 min: NoopSampleStore rebuilds the whole window history after every restart
```

**The trap.** The goal status in the response is **cluster-wide and binary**, and
`fast` partitions grow ~1 MB/s between retention sweeps, so one marginal disk on
one broker flips a goal between `FIXED` and `VIOLATED`. Two dry runs of the *same*
config, minutes apart, returned opposite verdicts — and in the run that reported
`IntraBrokerDiskUsageDistributionGoal(VIOLATED)`, **all nine disks finished inside
the space band** (b1 1493.9/1466.6/1416.0 against [1065, 1853]; b2 and b3 likewise).

Use **`./trials.sh N label`**, which repeats the dry run and tallies the statuses.
A single run is anecdote; only the distribution means anything:

| goal order | both `FIXED` | notes |
|---|---|---|
| `Capacity, IORate, Usage` | **4 of 4** clean runs | runs 5–6 overlapped a live execution, so they are not comparable |
| `Capacity, Usage, IORate` | **4 of 6** | `IORate` `VIOLATED` once, `Usage` `VIOLATED` once — never together |

So on `coexist` the I/O goal **still works when demoted below the usage goal** —
each goal failed once, independently, which is the signature of a marginal disk
rather than of the ordering suppressing a goal. Contrast `hotspot`, where demoting
the I/O goal makes it lose outright (usage `FIXED` with 4.2 GB of space moves, I/O
`VIOLATED`) because there one replica dominates both dimensions at once.

This is the strongest form of the review point already raised on the PR: a
cluster-wide status string is too coarse to act on. Per-broker, per-disk status
would be both stable and actionable.

### 6. Before/after against `origin/main`

The cluster and the load stay up; only the host-side Cruise Control changes.

```bash
pkill -f KafkaCruiseControlMain
BASELINE=1 ./start-cc.sh      # builds from $REPO_MAIN with cc/overlay-main.properties
# wait 100 s, then repeat step 2
```

| | `origin/main` | PR #16 |
|---|---|---|
| `goalSummary` length | **2** (the hardcoded pair; `intra.broker.goals` ignored) | **3** |
| `numIntraBrokerReplicaMovements` | **0** | > 0 |

`cc/overlay-main.properties` drops the new goal and the read-weight config,
because `main` has neither (the class does not exist, and the config is unknown).
Both builds emit identical metrics-reporter bytecode, so the brokers need no
change between runs.

### 7. Executing it for real — verified result

Ran this on the lab (`dryrun=false`) and it behaved exactly as the dry run
predicted. All 5 moves landed, no pending future replicas:

```
hot-0   b1  d1 -> d2        cold-1  b3  d1 -> d3
hot-1   b1  d1 -> d3        hot-1   b3  d2 -> d3
cold-4  b1  d3 -> d1
```

Broker 1, the engineered hotspot:

| disk | I/O before | I/O after |
|---|---|---|
| `d1` | 17975 **OVER** | **8200** ok |
| `d2` | 1533 **under** | **6402** ok |
| `d3` | 2758 **under** | **7308** ok |

…and the three co-located `hot` leaders ended up one per disk
(`d1: hot-2(L)`, `d2: hot-0(L)`, `d3: hot-1(L)`) — the outcome the goal exists to
produce. `hot-1 d1->d3` paired with `cold-4 d3->d1` is a real two-way swap.
Broker 3 was fixed too; broker 2 was already balanced and untouched.

Re-running the dry run afterwards confirms convergence:

```
IntraBrokerDiskIORateDistributionGoal   NO-ACTION
numIntraBrokerReplicaMovements: 0
```

Caveats seen in practice:

- The space goal ends **genuinely violated** on broker 3 (`d1` 564 MB, `d2` 1538,
  `d3` 3457): the I/O goal piled replicas onto `d3` and the lower-priority usage
  goal cannot undo that without breaking I/O balance. Expected given the order.
- The pre-execution dry run said the I/O goal was `VIOLATED` while the execution
  run said `FIXED` for the *same* 5 moves. The difference was broker 3's `d1`,
  which holds `hot-4(L)` (~5700 KB/s) next to internal topics that
  `topics.excluded.from.partition.movement` forbids moving — so whether it fits
  its band is marginal and flips with small rate drift. Because the status is
  cluster-wide, one marginal disk on an unrelated broker masks a complete
  success on the broker you care about.
- **Clear the retention stall first.** `warm-5` had grown to 2330 MB against a
  250 MB cap and pushed broker 1's `d1` over its space limit, which would have
  confounded the result. `./status.sh` shows per-disk MB; restart the offending
  broker and run `./elect.sh`.

Snapshots from that run are kept as `snap-before-*` / `snap-after-*` here.

### 7b. Doing it yourself

```bash
# snapshot first so you can prove what changed
./diskio.sh > before.txt

curl -s -X POST "$CC/rebalance?rebalance_disk=true&dryrun=false&json=true&reason=io-goal-test"

# poll until the state returns to NO_TASK_IN_PROGRESS
curl -s "$CC/state?substates=executor&json=true" | python3 -m json.tool

./diskio.sh > after.txt && diff before.txt after.txt
```

Took well under two minutes here for 3697 MB across 5 moves, with
`num.concurrent.intra.broker.partition.movements=2`. A real execution copies
before deleting, so it transiently needs a few GB more. Shrink the `size_mb`
values in `plan/placement.py` (keeping the per-disk sums even) if you want it
faster or smaller.

## Footprint

Measured on a real run, not estimated:

| | logical (`describeLogDirs`) | on disk (`du`) |
|---|---|---|
| broker 1 (`d1`/`d2`/`d3` ≈ 3360/3106/3072 MB) | 9.5 GB | 12 GB |
| broker 2 | 7.3 GB | 9.2 GB |
| broker 3 | 6.1 GB | 7.7 GB |
| **total under this directory** | **~23 GB** | **~29 GB** |
| `apache/kafka:3.7.2` image + Docker VM disk | | ~2 GB |

Two reasons `du` exceeds the logical size, both expected and stable:

- `retention.bytes` is enforced at **segment** granularity, so each partition
  settles up to one 64 MB segment above its cap — about +12% here;
- index/timeindex files add ~0.4 GB, and APFS block accounting for the
  preallocated ones adds more.

So budget **~30 GB of free space**, not the ~21 GB the logical sizes suggest.
The data does **not** grow from here: `retention.bytes` caps it and
`log.retention.ms=-1` means nothing expires on time, so a manual session is
never disturbed.

To shrink it, halve the `size_mb` values in `plan/placement.py` — but keep the
per-disk sums even on broker 1 (that is what keeps the space goals quiet and
makes change #5 observable), then re-run `./topics.sh`.

Steady load is ~21 MB/s of writes, ~21 MB/s of consumer reads and ~10 MB/s of
replication. `RATE_SCALE=2 ./load.sh` halves every produce rate if the laptop
struggles — the imbalance is scale-invariant, so the scenario still holds. The
other knobs (`PREFILL_THROUGHPUT`, `READ_WEIGHT`) work the same way; defaults
are in `lib.sh`.

## Disk safety — read this before leaving it running

The dataset is not what fills the disk. **Cruise Control's logs are.** On
2026-10-11 a session reached 47 GB, of which 30 GB was a single log directory
nobody was looking at. Three separate faults in the shipped
`config/log4j2.properties` combined:

| | fault | effect |
|---|---|---|
| 1 | `property.filename=./logs` is **relative**, and `start-cc.sh` must `cd $REPO` (the launcher globs its classpath relative to its own directory) | CC's real log files land in `$REPO/logs` — in the *worktree*, outside this gitignored dir, invisible in the editor. `-Dkafka.logs.dir` is passed but the config never reads it. |
| 2 | `TimeBasedTriggeringPolicy` with **no size cap** and **no `DefaultRolloverStrategy max`** | one chatty hour wrote a single **26 GB** `kafkacruisecontrol.log.2026-10-11-14`, and nothing is ever deleted |
| 3 | `logger.cruisecontrol` has its own `appenderRef` to `kafkaCruiseControlFile` *and* `rootLogger` references the same appender, with log4j additivity defaulting to true | every `com.linkedin.kafka.cruisecontrol` line is written **twice** |

The flood itself came from
`org.apache.kafka.clients.admin.internals.AdminMetadataManager`, which logs
`Rebootstrapping with Cluster(...)` at **INFO on every AdminClient retry** with no
backoff. Leave CC running after the brokers are gone — a laptop reboot, a Docker
restart, `docker compose down` without `./stop.sh` — and it writes that line as
fast as the disk accepts it: **99.6%** of all lines in the sample, ~26 GB/hour.

`cc/log4j2-lab.properties` fixes all of it and `start-cc.sh` points CC at it via
`KAFKA_LOG4J_OPTS` (the launcher only picks its own config when that variable is
empty, and prepends `-Dkafka.logs.dir=$LOG_DIR` either way — which is the
`${sys:kafka.logs.dir}` our config reads, so the files land in `logs/` here):

- **size-based** rollover, 20 MB × 4 + 20 MB × 2 + 10 MB × 2 → **~130 MB hard cap**;
- `additivity=false`, so no more double writes;
- `org.apache.kafka` at `warn`, and `AdminMetadataManager` + `NetworkClient` at
  `error` — the two that spin when the cluster is unreachable;
- a `BurstFilter` on every appender (20 events/s for `WARN`-and-below, `ERROR`
  always passes). This is the only thing that can bound **stdout**, which goes
  wherever the launcher redirects it and which log4j cannot rotate.

Container stdout is capped too: Kafka's `rootLogger` includes `stdout`, so
everything in `server.log` is duplicated into Docker's json-file log, which lives
in `Docker.raw` and only ever grows (macOS never shrinks that file).
`docker-compose.yml` and `load.sh` set `max-size=10m, max-file=2` per container.
In-container `server.log` is uncapped but reclaimed on every `./stop.sh`, since
removing a container frees its writable layer.

**`./disk.sh`** reports every sink at once — free space, per-broker/per-disk data,
all three possible CC log directories (flagging the uncapped ones), `Docker.raw`
apparent *and* actual size, and per-container log sizes. `./disk.sh --prune`
empties the log sinks. `start-cc.sh` refuses to start under 8 GB free
(`MIN_FREE_GB=4` overrides), because a real execution copies segments before
deleting them and so transiently needs a few GB on top of the dataset.

## Files

| | |
|---|---|
| `lib.sh` | shared settings; `REPO_PR` / `REPO_MAIN` point at the two checkouts |
| `elect.sh` | preferred-leader election + leadership check |
| `.env` | generated `CLUSTER_ID` only (docker compose reads it too) |
| `docker-compose.yml` | the three brokers |
| `config/bN/server.properties` | broker config, mounted at `/mnt/shared/config` |
| `cc/overlay-pr*.properties` | three goal orderings; appended to the repo's `config/cruisecontrol.properties` |
| `cc/overlay-main.properties` | the `origin/main` baseline |
| `cc/capacity-jbod.json` | per-log-dir DISK capacity (container paths) |
| `plan/placement.py` | the scenario as data, and all the reporting maths; `feasibility` proves a profile exhaustively |
| `libs/` | the metrics-reporter jar the brokers load |
| `cc/log4j2-lab.properties` | **bounded** logging; the shipped config has no size cap — see Disk safety |
| `disk.sh` | where the disk is going, across every sink; `--prune` to reclaim |
| `trials.sh` | repeat the dry run N times and tally goal statuses (the status is noisy) |
| `bench.sh` | restore the start layout, dry-run, **execute**, measure what landed |
| `plan/roles.py` | summarise a `diskio.sh` report by leaders-per-disk |
| `reassign/`, `logs/` | generated artefacts and Cruise Control logs |

### Gotchas worth knowing

- **Never hardcode topic names in the scripts.** `elect.sh` and `status.sh` used
  to list `hot warm cold empty` literally; after switching `PROFILE` those topics
  no longer existed, `kafka-topics.sh --describe --topic <missing>` exited
  non-zero, and `errexit` killed the *calling* script with **no output at all**
  (the loop's stderr was redirected to /dev/null). It looked like `topics.sh` had
  simply stopped. Both now derive the list from
  `plan/placement.py topics`.

- The capacity file's `DISK` keys must be **byte-identical** to the brokers'
  `log.dirs`. Disks in the cluster model come only from that file, while
  replica→disk placement comes from `describeLogDirs`; a mismatch makes
  `ClusterModel.createReplica` throw *"Missing disk information for disk …"*.
- `cruise.control.metrics.reporter.metrics.reporting.interval.ms` is set in
  **both** the broker config and the CC overlay.
  `KafkaCruiseControlConfig.sanityCheckSamplingPeriod()` builds a
  `CruiseControlMetricsReporterConfig` from CC's own properties and throws if it
  exceeds `metric.sampling.interval.ms`.
- `CPU` uses the `num.cores` form in the capacity file.
  `SamplingUtils.skipBuildingPartitionMetricSample()` silently drops *every*
  sample when a broker's core count is unknown.
- `__CruiseControlMetrics` is pinned to brokers 2 and 3.
  `GoalUtils.diskIORate()` sums every replica on a disk, including ones excluded
  from movement, so leaving it on broker 1 would pollute the measurement.
- The new goal belongs **only** in `intra.broker.goals`;
  `sanityCheckGoalNames()` requires the inter- and intra-broker lists to be
  disjoint.
- `sample.store.class` is `NoopSampleStore`, so the 100 s warm-up repeats after
  every Cruise Control restart. Switch to `KafkaSampleStore` (with its topics
  pre-created on brokers 2 and 3) if the repeated waits get tedious.
- **Kafka 3.7.2 stalls log retention after log-dir moves.** Replicas grow far
  past `retention.bytes` and stay there — observed `hot-4` at 2932 MB against a
  500 MB cap, while its sibling on another broker sat at 527 MB. The affected
  broker keeps rolling new segments and logs almost no deletions (it deleted for
  partitions led by one broker and not for the ones it led itself). **A restart
  of that broker clears it** — `hot-4` fell 2932 -> 534 MB within a minute — then
  run `./elect.sh`, because the restart also moves leadership. `./status.sh`
  shows per-disk MB; if one disk is far above the others, this is why. Watch for
  it after `./topics.sh`, since that is when the log-dir moves happen.
  This matters more than it sounds: uneven replica sizes make
  `IntraBrokerDiskUsageDistributionGoal` see a genuine space imbalance, and it
  then outranks the I/O goal and spends the whole optimization moving data to
  level disk space.
- **Cruise Control gives a follower the size its LEADER reports.** So a
  leader/follower size divergence shows up in the model as a per-disk space
  imbalance that `kafka-log-dirs` does not corroborate. Compare
  `./diskio.sh` (real segment bytes) with the `proposals` plaintext output
  (model bytes) if the two disagree.
- **Kafka 3.7.2 has a KRaft-JBOD bug** that bites exactly this setup. With many
  `alterReplicaLogDirs` in flight, the promotion path throws
  `NullPointerException at ReplicaAlterLogDirsThread.updateReassignmentState`
  (`ReplicaAlterLogDirsThread.scala:119`, from `maybePromoteFutureReplica`) and
  the future replica is never promoted: the move sits pending forever and
  re-issuing it does nothing. A **broker restart** completes the pending moves on
  startup, which is what `topics.sh` does automatically — followed by
  `./elect.sh`, since the restart also moves leadership.
- Brokers 2 and 3 are only *approximately* balanced — broker 3's `d3` sits a
  little under its I/O lower limit — so they may contribute a small extra
  proposal. Broker 1 is the engineered subject; `./diskio.sh` shows the truth.
