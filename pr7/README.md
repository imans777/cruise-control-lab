# PR #7 — an intra-broker disk band of its own

[imans777/cruise-control#7](https://github.com/imans777/cruise-control/pull/7), head
`21cba38d` before the rebase and `c82e67af` after it, base `3cb54bb0` (current
upstream main). Resolves
[cruise-control-for-kafka#2372](https://github.com/cruise-control-for-kafka/cruise-control/issues/2372).

Tested on the `stacked` profile, 2026-10-23, on the **rebased** branch — the PR was
opened against `b2bea48e` and main has moved 19 commits since, so the lab tests what
would actually be submitted.

```bash
./pr7/run.sh          # the scenarios, as a numbered list
./pr7/run.sh 3        # run one -- 3 is the headline
./pr7/run.sh reset    # PR build at the lab defaults, load generators back on
```

Everything here is a **dry run**. The PR changes a threshold the analyzer reads, so
the proposal is the whole story: the layout you start with is the one you end with.

## Two builds

| build | sha | what it is |
|---|---|---|
| `base` | `3cb54bb0` | current upstream main — the exact rebase target |
| `pr` | `c82e67af` | the PR's two commits rebased onto it |

The scenario results below use the historical build in this table. The manifest pins `04fa44bcf`,
which has the same Git tree as `c82e67af`. Upstream PR #2456 at `77d62e91e` later applied the
goal’s 0.9 margin to `numUnbalancedDisks`. These dry runs cover goal behavior on the pinned build.
Verifying the revised statistic requires the newer build and a JVM-level check.

The rebase was clean and the build is green (`:cruise-control:jar`, plus
`IntraBrokerDiskUsageDistributionGoalTest` 5/5 and `AbstractKafkaSampleStoreTest`
4/4). None of main's 19 commits touched the four files the PR edits, which is why
there was no conflict — worth stating, because a clean rebase has produced a
non-compiling branch in this repo before (`Use Admin instead of AdminClient`,
PR #2).

`./apis.sh` answers **no endpoint at all** for this PR: it adds a config key and
changes one goal and `ClusterModelStats`. So the surface to test is
`rebalance?rebalance_disk=true` (the only request that runs the intra-broker goals)
and `rebalance` with `DiskUsageDistributionGoal` for the inter-broker half.

## Why 1.1 and 1.4 are the two values every scenario uses

The band is `avg × (1 ± (threshold − 1) × 0.9)` — `BALANCE_MARGIN = 0.9` — around
the broker's own mean disk utilization. On `stacked` each broker holds 3 `big`
(~554 MB) + 6 `hot` (~65 MB) + internals ≈ 2219 MB over four 10000 MB disks, so the
mean is ~555 MB per disk and

| threshold | band | reachable on this cluster? |
|---|---|---|
| 1.1 | [507, 607] MB | **no** — 3 `big` replicas for 4 disks |
| 1.4 | [357, 758] MB | **yes** — one `big` per disk, the rest on d4 |

so 1.1 is the "strict, cannot be satisfied" end and 1.4 the "loose, 6 moves and
`FIXED`" end. 1.1 happens also to be the shipped default of
`disk.balance.threshold`, which makes the headline scenario the realistic one.

The load generators were **stopped** (`./stop-load.sh`) for the whole session. The
A/B compares plans captured minutes apart on different builds; with producers
running, `hot` replicas drift ~15 MB and the goal's choice of which 65 MB replica to
move can change for reasons that have nothing to do with the PR. `pr7/plan.py diff`
prints a NOTE if the two captures saw different cluster sizes, so a drifted A/B
cannot be read as a finding by accident.

## 1-2. With the key unset, nothing changes

| | base | pr, key unset |
|---|---|---|
| `disk.balance.threshold=1.4` | 6 moves, 3342 MB, `FIXED`, `big-0 big-1` | **identical** |
| `disk.balance.threshold=1.1` | 2 moves, 1104 MB, `VIOLATED`, `big-0` | **identical** |

Identical means all five readings: move count, MB, the partitions chosen, every
per-disk MB figure in `loadAfterOptimization`, and both goal statuses. The fallback
`intraBrokerDiskBalancePercentage == null ? resourceBalancePercentage(DISK) : ...`
does what it says on a real cluster.

## 3-4. The headline: one band moves, the other stays put

| | intra plan | and `disk.balance.threshold` is |
|---|---|---|
| base, `disk=1.4` | 6 moves, 3342 MB, `FIXED` | 1.4 — the inter-broker goal is loose too |
| **pr, `disk=1.1` + `intra=1.4`** | **6 moves, 3342 MB, `FIXED`** | **1.1 — the shipped default** |
| base, `disk=1.1` | 2 moves, 1104 MB, `VIOLATED` | 1.1 |
| **pr, `disk=1.4` + `intra=1.1`** | **2 moves, 1104 MB, `VIOLATED`** | **1.4 — left loose** |

Rows 1 and 2 are byte-identical plans, and so are rows 3 and 4. That is the whole
claim of the PR, measured: the intra-broker plan main can only reach by moving
`disk.balance.threshold` is now reachable with `disk.balance.threshold` left where it
was. Before this change, the second column and the third were the same lever.

## 5. The intra goal no longer reads `disk.balance.threshold` at all

`intra` pinned at 1.4, `disk.balance.threshold` swept **1.1 → 1.4 → 2.0**: one plan,
three times, identical in all five readings. Not "mostly unaffected" — unaffected.

## 6. And the inter-broker goal still reads only `disk.balance.threshold`

The other direction needs an inter-broker imbalance, and `stacked` is symmetric by
design. `pr7/capacity-b1-8000.json` declares broker 1 at 8000 MB per disk instead of
10000 — nothing changes on Kafka's side — which lifts its `DiskPct` to 6.95% against
a cluster mean of 5.98%: outside the 1.1 band [5.44, 6.51] and inside 1.4's
[3.82, 8.13].

| `disk.balance.threshold` | `intra` | `DiskUsageDistributionGoal` |
|---|---|---|
| 1.1 | 1.4 | `FIXED`, 3 moves, 197 MB (`hot-0 hot-6 hot-8`) |
| 1.1 | 1.1 | **identical** — same 3 partitions, same MB |
| 1.4 | 1.1 | `NO-ACTION`, 0 moves |

So the new key is inert for the inter-broker goal and `disk.balance.threshold` still
governs it. Independence in both directions, which is more than the unit tests claim.

## 7. The validator

| value | result |
|---|---|
| `0.9` | `ConfigException: Invalid value 0.9 for configuration intra.broker.disk.balance.threshold: Value must be at least 1` |
| `0` | same, `Invalid value 0.0` |
| `-1` | same, `Invalid value -1.0` |
| `abc` | `ConfigException: ... Not a number of type DOUBLE` |
| `1.0` | **accepted**, CC starts |

Every rejection is a startup `ConfigException` that names the key, which is the right
failure mode — an operator cannot run for a week on a threshold Cruise Control
quietly ignored. `1.0` is allowed by `atLeast(1)` and makes the band `avg × (1 ± 0)`:
a disk is unbalanced unless it is exactly at its broker's mean, so the goal will
churn and then report `VIOLATED` forever. That is consistent with what
`disk.balance.threshold=1.0` already does, so it is a pre-existing sharp edge rather
than one this PR adds.

## 8. What an operator can see

Nothing, at runtime. The value appears only in the properties file CC was started
with: `/state?substates=analyzer` reports goal readiness and no threshold at all, and
`BalancingConstraint.toString()` — which this PR extends with
`intraBrokerDiskBalancePercentage` — has **no caller anywhere in `src/main`**, so the
field it adds is never logged and never returned.

That is not a regression; `disk.balance.threshold` was never exposed either. But it is
**new ambiguity**, because now two keys can decide the same band, and a cluster whose
intra-broker rebalances look too timid gives an operator no way to tell whether the
new key is in force or the fallback is. The cheapest fix would be an INFO line at
startup for the resolved value — one line, no API change. Worth raising on the PR.

## 9. The knob's resolution — where this cluster flips

`disk.balance.threshold` pinned at the shipped **1.1** for every row:

| `intra` | moves | MB | status | d4 after (b1/b2/b3) |
|---|---|---|---|---|
| 1.1 | 2 | 1104 | `VIOLATED` | 59 / 605 / 605 |
| 1.2 | 4 | 2233 | `VIOLATED` | 621 / 614 / 614 |
| 1.3 | 6 | 3342 | `VIOLATED` | 621 / 614 / 614 |
| 1.35 | 6 | 3342 | **`FIXED`** | 621 / 614 / 614 |
| 1.4 | 6 | 3342 | `FIXED` | 621 / 614 / 614 |

Monotone, and the interesting row is 1.3: **the same six moves and the same final
layout as 1.4, reported `VIOLATED`**. The status is a statement about whether the
final layout sits inside the band, not about whether the goal did everything it
could.

The disk that decides it is **d2, not d1**. Broker 1's mean is 553.6 MB, so the band
is [404.1, 702.9] at 1.3 and [379.2, 728.1] at 1.35, and the six `hot` replicas on
d2 total 389.5 MB — below the floor at 1.3, inside it at 1.35. `d1` (548), `d3` (656)
and `d4` (621) are inside at both. So on this cluster the binding constraint on the
intra-broker band is the **lower** bound on the disk nobody was worried about, which
is a good argument for the config existing: 1.35 is not a number anyone would reach
for, and on main you could only get there by also setting the inter-broker disk band
to 1.35.

## What this run says about the PR

It does what it claims, in both directions, and the fallback is exact. Two things to
raise, neither a blocker:

1. **The resolved value is invisible at runtime** (scenario 8). `toString()` gains the
   field and nothing calls `toString()`.
2. **`ClusterModelStats.numUnbalancedDisks` is not in `getJsonStructure()`**, so the
   stat the PR re-points at the new threshold cannot be read through the API either —
   its only consumer is `IntraBrokerDiskUsageDistributionGoal`'s own
   `ClusterModelStatsComparator`. Changing it is right (it keeps the stat and the goal
   on the same threshold) but nothing observable from outside depends on it, so the
   PR description's claim that "the stats match what the goal optimizes for" is only
   checkable from inside the JVM. Note this matters for
   [PR #3](https://github.com/imans777/cruise-control/pull/3), which *does* surface a
   disk-balance count — the PR body's integration note already says to switch
   `DiskBalanceStats` to `intraBrokerDiskBalancePercentage()`, and scenario 9 is the
   reason: at `intra=1.3` a user-visible "unbalanced disks" count computed from
   `disk.balance.threshold=1.1` would disagree with the `VIOLATED` the goal reports.

## Files

```
pr7/run.sh                  the scenarios, numbered
pr7/cc.sh                   put base|pr on :9090 with a chosen (disk, intra) pair
pr7/plan.py                 capture | show | diff a dry run's plan
pr7/overlays/overlay-pr7.template.properties   one template, two thresholds substituted
pr7/runs/overlay-<side>-<disk>-<intra>-<cap>.properties   the rendered cell, one per cell
pr7/capacity-b1-8000.json   broker 1 declared 20% smaller, for the inter-broker half
pr7/runs/<label>.json       every capture, with the build and thresholds recorded in it
```
