# PR #20 on the JBOD lab -- brokers and their disks in ONE rebalance

[imans777/cruise-control#20](https://github.com/imans777/cruise-control/pull/20) head `b32d49d5`, base
`b2bea48e` (`builds/cc-pr10-base`). Run 2026-10-26, 18:23-19:17 (`all` -> stopped at S2 by the
model gate, `resume`, stopped at S8 by the same gate, `finish`; see "lab notes").

## Drive it

```bash
./pr20/run.sh                 # the scenarios
./pr20/run.sh N               # N on the PR, then the base (SIDES="pr" for one side); needs prep once
./pr20/run.sh all             # prep, PR plain 2-6, base plain 2-6, PR phantom 8, defaultgoals 9, scalar 10, S1, reset
./pr20/run.sh reset           # pads deleted, back to START
./pr20/cc.sh pr|base plain|phantom|defaultgoals|scalar
```

**INTRUSIVE:** S6 EXECUTES a real inter + intra-broker rebalance (moves `hot`/`idle` replicas between
brokers and `big` replicas between disks) on each side; S8 executes against a phantom `d5`; S1
reassigns three `hot` partitions; prep displaces three `hot` replicas off broker 3. `reset_lab`
(with `topics.sh --no-prefill`) restores START after each side.

## The setup

`goals=` (or `default.goals`) may now END with intra-broker goals: the request builds a disk-aware
model, inter-broker goals run first, intra-broker goals then balance the disks on the same model, and
ONE execution runs brokers, then disks, then leaders. A replica moved to another broker is created
directly in the dir the plan chose (`alterReplicaLogDirs` before the reassignment).
**Making "planned dir" observable:** `pr20/pads.py` adds one-record RF1 pad partitions so that `d1` is
the dir with the fewest logs on every broker -- Kafka's own default -- while `d1` holds `big`, so a
plan never chooses it. A moved replica on `d1` means Kafka chose; elsewhere, the PR's request held.

## Results

| # | scenario | PR `b32d49d5` | base `b2bea48e` |
|---|---|---|---|
| 1 | Kafka-only control: `alterReplicaLogDirs` BEFORE the replica exists, then the reassignment | `ReplicaNotAvailableException` -- yet all 3 new `hot` replicas were created on the recorded `d2`, not on `d1`: Kafka 3.7.2 remembers it | (Kafka only) |
| 2 | goal-ORDER guard and validation | inter goal after an intra goal -> 500 `Inter-broker goal X cannot be prioritized after intra-broker goals` (also with `dryrun=false`, executor untouched); `rebalance_disk` + `goals` -> 400 | the same mixed lists: a silent 200 with the intra goals NO-ACTION, or a 500 `IntraBrokerDiskUsageDistributionGoal does not support balancing action ...` |
| 3 | a MIXED goal list | **one plan: 3 inter (60 MB) + 6 intra (2851 MB)**, `DiskState` in the response, per-broker disk bookkeeping consistent | 3 inter, **0 intra** (intra goals NO-ACTION) |
| 4 | equivalences | inter half identical with and without the intra goals; `goals=<intra>` == `rebalance_disk=true` (5 moves, 2299 MB each); `remove_disks` unchanged (500 `IntraBrokerDiskCapacityGoal`, d4 at 78 %) | `goals=<intra>` -> **0** moves, `rebalance_disk` -> 6 |
| 5 | `destination_broker_ids=3` + mixed list | inter 0 (destination blocks the broker moves), **intra 6 on all three brokers** -- the disk half is not scoped | no intra at all |
| 6 | **EXECUTE** the mixed plan (C=1 inter, 1 intra) | ONE user task: `Starting 3 inter-broker` -> `6 intra-broker` -> `1 leadership`; 18 `ALTER_REPLICA_LOG_DIRS`; the 3 new replicas created in their **planned dirs** (`hot-1@b3:d2`, `idle-0@b3:d4`, `idle-3@b3:d4`), **none on d1**; a follow-up disk plan finds 1 move (547 MB) left | 3 inter moves only, 0 `ALTER_REPLICA_LOG_DIRS`; **2 of 3 new replicas on d1** (Kafka's choice); a follow-up disk plan finds **8 moves (3464 MB)** -- a second rebalance |
| 8 | phantom `d5` in the capacity file (the plan picks a dir the broker does not have) | `WARN Failed to set the logdir of replica idle-0-3 to /var/lib/kafka/d5, the broker will pick the logdir.` x3; the moves still complete (39 s) | -- |
| 9 | `default.goals` ending with the intra goals | requests without `goals=` become disk-aware (4 inter + 6 intra, `DiskState`), two in a row identical; `topic_configuration` unaffected | intra goals NO-ACTION, inter only |
| 10 | NON-JBOD (scalar DISK) capacity + intra goals in `default.goals` | **every default-goal request is a 500** `Missing disk capacity information for logDirs on broker 2`, including plain `GET /proposals` | silent no-op; `GET /proposals` 200 (only `rebalance_disk=true` 500s) |

## Verdict: PASS, with two review notes

What the PR promises is there and measurable: one plan and one execution for both halves, moved
replicas born in the planned dir (S6: 0 of 3 on Kafka's default vs 2 of 3 on the base), a clear
ordering guard instead of the base's silent no-op or opaque 500, and a best-effort fallback when the
broker refuses the dir (S8).

* **`destination_broker_ids` does not scope the disk half (S5).** With `dest=3` the inter moves are
  blocked as before, but the intra goals reshuffle disks on brokers 1 and 2 too. Either restrict the
  intra half to the listed brokers or document that the parameter applies to broker moves only.
* **Upgrade note (S10).** A deployment that put intra goals into `default.goals` on a non-JBOD
  capacity config had a harmless no-op; after this PR every default request -- `GET /proposals`, and
  so the proposal precompute and anything polling it -- fails with a 500. The message is clear, but
  it deserves a release note (or a startup check that fails fast on the config instead).
* Housekeeping: the branch carries `8b8e4087` "Run AbstractKafkaSampleStoreTest without PowerMock",
  the same unrelated change as PRs #4 and #11.

## Lab notes

* **Order matters in `all`**: S1 moves three `hot` replicas onto the broker missing the most `hot`
  partitions -- after prep's displacement that is broker 3, and S1 undid it (replica counts back
  inside the band, so the first PR S3-S6 had 0 inter moves). `all` now runs S1 last; the PR plain
  S3-S6 above are the redo (`./pr20/run.sh finish`) with a fresh displacement.
* **`modelcheck.sh` false positives, fixed**: the one-record pad partitions read DISK = 0 (now exempt,
  like `idle` and `__*`), and the phantom cell's declared-only, empty `d5` is now reported as
  `(declared only, empty)`, not a disagreement.
* `topics.sh --no-prefill` needed broker restarts to finish pending log-dir moves after S6/S8 (the
  Kafka 3.7.2 JBOD bug); it handles that itself.

## Round 2 (2026-10-29): the review fixes, `v2` = branch `pr20-fixes` (`builds/cc-pr20-v2`, head `4fcc64ec`)

Rebased onto fork main `09c8f928` and pushed to the PR branch; the issues are review comments on the PR (review
5703033355), each answered with its commit. New cells: `./pr20/cc.sh v2 <cell>`, and `tight` (b3:d1 declared at 1700 MB
via `capacity-tight-b3d1.json`, `disk.balance.threshold=2.0`). New scenarios: 11 (stale plan, `GuardCheck.java`) and 13
(over-full disk, `LogdirWatch.java` samples what Kafka reports for b3:d1 every 0.5 s; host `du` over-reports by ~25%).

| # | scenario | `pr` (b32d49d5) | `v2` |
|---|---|---|---|
| 11 | planned dir for a replica that already exists (`idle-2`, b3:d3 -> d4) | moved it to d4 -- untracked (undone) | returns `[]`, nothing moves |
| 13 | b3:d1 1700 MB declared, 1663 MB of big; the plan moves the 3 big off and a ~70 MB hot onto it | **peak 1729 MB** (hot-5's copy started with all 3 big still there) | **peak 1663 MB**; run 1: `hot-5 ... waits for space: ... can hold 36 MB more, the replica needs 70 MB`; run 2: the task order needed no wait |
| 13 | `/state` while it runs | one phase only | `phases: INTER IN_PROGRESS 0/7 \| INTRA PENDING 0/8 \| LEADER PENDING 0/5` -> ... -> `LEADER IN_PROGRESS 4/5` |
| 2-6 | regression on the plain cell | -- | unchanged answers; S4 inter half identical, goals=<intra> == rebalance_disk (7, 2922 MB); S6 7 inter -> 10 intra -> 6 leaders, 4/4 new replicas in the dir the executor requested |

Notes:
* In every `tight` plan the replica landing on b3:d1 was a NATIVE of broker 3 (hot-5, from d2), not an immigrant, so the
  broker-phase fallback (`moveReplicasOffBlockedLogdirs`) never fired in the lab; the real-broker `ExecutorTest` case
  covers it. The check that fired is the same one applied to disk moves of a mixed execution.
* **S6's old oracle ("a plan never picks d1") is wrong for some plans**: on 2026-10-29 the v2 plan emptied d1 of big
  and pulled all 4 immigrants into it. S6 now compares each new replica with the dir the executor REQUESTED
  (`netclient.log`), which is what the PR promises.
* The v2 side of the A/B first stopped at the model gate: after `topics.sh` restarted the brokers, big-1 read DISK = 0
  (stale size metric, Kafka 3.7). Restarting its leader (kafka2) fixed it within 45 s.
* `prep` refused to run because of `lab-pr30-slow`'s leftover throttle (`99:2`); it now ignores `lab-pr30-*` throttles,
  and `EXCL` excludes `lab-pr30-*` topics. The first `reset_lab` of the A/B removed that leftover throttle config.
* Not run in the lab: the re-execution fix (needs a lost reassignment + a broker restart).
