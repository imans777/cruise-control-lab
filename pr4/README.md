# PR #4 on the JBOD lab -- `destination_broker_ids` honoured by replica swaps

[imans777/cruise-control#4](https://github.com/imans777/cruise-control/pull/4) head `a9ae012e`, base
`b2bea48e` (`builds/cc-pr10-base`). Run 2026-10-26.

## Drive it

```bash
./pr4/run.sh             # the scenarios
./pr4/run.sh N           # N on the PR, then the base (SIDES="pr" for one side); runs prep first
./pr4/run.sh all         # S10, prep, PR 1-9, base 1-9, cleanup (4.5 min on 2026-10-26)
./pr4/run.sh cleanup     # delete the scratch topics, load back, reset_lab
./pr4/cc.sh pr|base      # switch :9090 (needs pr4/capacity-pr4.json from prep)
./pr4/run.sh 11..16      # TIERED brokers (1G/10G), load RUNNING -- see "Tiered brokers" below
./pr4/cc.sh tiers-pr|tiers-base   # those on :9090 (needs pr4/capacity-tiers.json: ./pr4/run.sh tiers)
```

**INTRUSIVE:** the producers and consumer groups are stopped for the whole run (sizes must not drift
past the margins) and come back on exit. Base S9 EXECUTES a 754 MB swap of the two scratch topics.

## The setup

`GoalUtils.eligibleReplicasForSwap` now returns nothing when `destination_broker_ids` is set and
either end of a swap is unlisted. Swaps are a resource-distribution goal's fallback, so the lab is
built so that the ONLY `DiskUsageDistributionGoal` fix is one swap:

* `lab-pr4-a` (625 MB, RF1 on broker 1) and `lab-pr4-b` (125 MB, RF1 on broker 2);
* declared DISK capacities tilted (`pr4/capacity-pr4.json` from `skew.py plan`: b1 43.6 GB, b2 46.8
  GB, b3 40 GB) so broker 1 is over the band, broker 2 under, broker 3 inside, and moving `a`
  anywhere overshoots -- every margin >= 62 MB (`skew.py verify` re-checks it against `/load`
  before each side);
* `goals=DiskUsageDistributionGoal&excluded_topics=^(?!lab-pr4-).*`: only the scratch pair can move.

## Results

| # | scenario | PR `a9ae012e` | base `b2bea48e` |
|---|---|---|---|
| 1 | PREMISE: no destination / `{1,2,3}` / `{1,2}` | the a<->b swap, 2 proposals, 754 MB, 1 swap tried, each | identical |
| 2 | **HEADLINE** `/proposals` `dest=3`, 3 trials | **0 proposals**, 0 swaps tried | the same swap: `a` [1]->[2], `b` [2]->[1] -- **both replicas land on unlisted brokers**, 3/3 |
| 3 | half-listed `{1,3}` / `{2,3}` / `{2}` | 0 proposals each | the swap each time: stray onto 2 / onto 1 / onto 1 |
| 4 | POST `/rebalance` dry run, `dest=3` / `{1,2}` | 0 / the swap (clean) | strays onto [1,2] / the swap (clean) |
| 5 | `goals=KafkaAssignerDiskUsageDistributionGoal&destination_broker_ids=3` | **strays onto [1,2]** | strays onto [1,2] |
| 6 | DEFAULT goals, every topic movable, `dest=3`, 3 trials | 7 proposals: 3 replica moves (181 MB), **all onto 3**; 4 leadership | 11 proposals: 9 moves (306 MB), **4 onto brokers 1/2** (`idle-5`, `idle-2` -> 1; `hot-3`, `hot-8` -> 2) |
| 7 | CONTROL `rebalance_disk=true` + `dest=3` | 5 same-broker (disk) proposals, 0 replica moves | identical |
| 8 | REST error paths | see below | identical |
| 9 | **EXECUTE** `dest=3` (guarded: PR must plan 0, base exactly the swap) | nothing to execute; layout unchanged | **executed in 12 s**: `lab-pr4-a` now on broker 2 (`d1`, 629 MB), `lab-pr4-b` on broker 1 (`d4`, 126 MB); broker 3 untouched |
| 10 | static | `rebalance.yaml` items `string` -> `integer`/`int32` (now = `proposals.yaml`); REST-APIs.md proposals row `boolean` -> `list` | -- |

S6's no-destination control gave different plans per build (PR 10 moves / 437 MB, base 8 moves /
308 MB). The two sides ran on two CC processes' models 70 s apart, and with no destination the PR's
check is skipped (`!requestedDestinationBrokerIds.isEmpty()`); S1's isolated-goal control is the
like-for-like one and is identical. Read it as model drift, not the PR.

S8 on both: `dest=99` -> **500** `IllegalArgumentException: Broker [99] ...` (a user error answered as a
server error; pre-existing); `abc` and empty -> 400 `For input string`; `remove_broker` with
overlapping ids -> 400; `remove_broker brokerid=1&dest=3` -> 500 RackAwareGoal (3 racks, 1
destination); a `goals=` list without the hard goals -> 500 `Missing hard goals`. `kafka_assigner=true`
with destination ids -> 400 `Kafka assigner mode does not support excluding brokers.`

## Verdict: PASS, with one residual gap

Every `GoalUtils` swap path honours the destination set on the PR (S2-S4, S6, S9), and the base's
strays are reproduced as plans and as a real execution. Controls 1, 7, 8 identical.

* **Residual gap (S5).** `KafkaAssignerDiskUsageDistributionGoal` swaps in its own `swapReplicas()`,
  which never reads `requestedDestinationBrokerIds`; asked for by name with `dest=3` it still puts
  both replicas on brokers 1 and 2 on the PR. (`kafka_assigner=true` rejects destination ids, so the
  explicit `goals=` route is the only way in.) Either guard it the same way or reject the
  combination.
* **Unrelated commit.** The PR carries `a9ae012e` "Run AbstractKafkaSampleStoreTest without PowerMock"
  (test-only). Fine on its own, but it belongs in its own PR.
* Behaviour to expect: with a destination set, a distribution goal that could only be fixed by a swap
  now proposes nothing for it (S2) rather than something that ignores the request.

## Tiered brokers (scenarios 11-16, 2026-10-28)

The question: brokers of two capacities, a hot topic on all of them, `destination_broker_ids` = the
big brokers, only the hot topic movable -- is "no hot partition left on the small brokers" what to
expect, and is PR #4 built for it?

`./pr4/run.sh tiers` (load RUNNING, swap scratch topics deleted) + `./pr4/tiers.py plan`: broker 1 is
"1G", brokers 2-3 "10G" = 10x its NW_IN/NW_OUT; DISK/CPU equal. Scaled: the 1G capacity is broker 1's
own measured network load (3030 / 6180 KB/s), i.e. 100% utilised = over the 80% capacity threshold.
Only one 1G broker is possible here: `hot` is RF2. Cells `tiers-pr` / `tiers-base`.

| # | request (only `hot` movable) | PR `a9ae012e` | base `b2bea48e` |
|---|---|---|---|
| 11 | default goals, `dest=2,3`, 2 trials | 4 moves, **2 of 6 hot replicas stay on 1G** (followers), leaders 3->0; b1 NW_IN 100%->33%, NW_OUT ->0%; 0 swaps tried; no stray | identical plan; 16 swaps tried, none applied; no stray |
| 12 | same, no destination | 7 moves incl. a NEW `hot-1` replica onto broker 1 and 2 leaders onto it (NW_OUT 63%) | 4 moves = the S11 plan |
| 13 | network goals only, `dest=2,3` | 5 moves, **1 stays** (b1 16%) | identical |
| 14 | `remove_broker 1`, `dest=2,3` | 500 RackAwareGoal: `__consumer_offsets`/`big` are RF3 on 3 racks | identical |
| 15 | `demote_broker 1` | 8 leadership moves, all topics; hot replicas 6->6, b1 NW_OUT 0%, NW_IN 100% | identical |
| 16 | EXECUTE S11 (guarded) | not run -- left for a manual run | -- |

S12's PR/base difference is run-to-run (the PR's check is inactive without a destination; two CC
processes, two models), as S6 above.

`add_broker?brokerid=2,3` (same exclusion, dry run, PR build, back-to-back with a fresh S11 on one model;
`runs/q3-addbroker.log`) gave the IDENTICAL 4 moves: every move here comes from the hard capacity goals
(FIXED), which ignore new-broker mode; the distribution goals, where the two modes differ, end VIOLATED
in both and contribute nothing. (This time neither plan had leadership moves: 1 hot leader stays on b1.)

**Answer.** `destination_broker_ids` is a filter on where a replica may MOVE TO (`GoalUtils`
`filterOutBrokersExcludedFor*`); it never evicts, and leadership moves ignore it. What leaves the 1G
broker is decided by the goals: the hard `NetworkInboundCapacityGoal` stops once it is under 80%
(FIXED at 33%), the distribution goals balance utilisation PERCENT so the 1G broker keeps a
proportional share (S13 leaves one replica), and the capacity-blind `ReplicaDistributionGoal` runs
before them. So "none left" is not the contract; "nothing ADDED to the 1G broker" is, and both builds
already meet it here -- base's swaps all lose, so this layout does not discriminate the PR (S2-S4, S9
do). Ways to actually reach zero: `remove_broker` (every topic, and impossible with RF3 on 3 brokers),
a manual `kafka-reassign-partitions`, a custom `ReplicaToBrokerSetMappingPolicy` for
`BrokerSetAwareGoal`, or declaring the 1G capacity below one hot replica's load / 0.8 so the HARD
capacity goal must drain it (untested).

## Lab notes

* An inter-broker swap is logged at AbstractGoal TRACE as `(a-0<->b-0, 1<->2, SWAP)` (intra-broker:
  `INTRA_BROKER_SWAP`). The lab log4j's file appender had a `BurstFilter` (level WARN = everything at
  WARN or below, 20/s) that silently DROPPED TRACE lines -- removed in `pr4/log4j2-swaps.properties`.
* Explicit `goals=` plus `ignore_proposal_cache=true` is a 400; a `goals=` request is never cached anyway.
* With the load frozen the model gate passed ~36 s after a fresh start (20 s windows), not 6-8 min.
