# PR #11 on the JBOD lab -- `OneReplicaPerPartitionMovementStrategy`

[imans777/cruise-control#11](https://github.com/imans777/cruise-control/pull/11) head `cc150296`, base
`b2bea48e` (`builds/cc-pr10-base`). Run 2026-10-26, 17:06-18:10 (PR S1-S3 from `all`, the rest from
`runs/chain.sh` after two driver fixes -- see "lab notes").

## Drive it

```bash
./pr11/run.sh             # the scenarios
./pr11/run.sh N           # N on the PR, then the base (SIDES="pr" for one side); needs prep once
OPT=1 ./pr11/run.sh all   # prep, PR 1-10, 11 (prdef), base 1-3 5-10, cleanup; OPT=1 adds S9 (stops kafka3)
./pr11/run.sh cleanup     # delete lab-pr11-*, clean throttles, back to START
./pr11/cc.sh pr|prdef|base
```

**INTRUSIVE:** every execution changes only `lab-pr11-*` RF; S9 stops `kafka3` (~1 min); S10 kill -9s
Cruise Control (it is NOT restarted afterwards).

## The change

With the strategy, an inter-broker proposal that ADDS k >= 2 replicas is split into k sequential
reassignments, one new replica each; step n+1 of a partition becomes executable once step n is no
longer "remaining" and its partition is not in progress. On 3 brokers the only such proposal is an
RF1 -> RF3 `topic_configuration` (`goals=RackAwareGoal`), so that is the vehicle. `pr11/watch.py` reads
Kafka's side every second (`LabReassign.java`: replicas, adding, removing, ISR) and reports, per
partition, the replica sets it passed through and the max number of replicas being added at once.

## Results

| # | scenario | PR `cc150296` | base `b2bea48e` |
|---|---|---|---|
| 1 | strategy name through the parser | listed in `Supported: [...]`; the lowercase name is accepted too (names match case-insensitively) | 400 `Strategy OneReplicaPerPartitionMovementStrategy is not supported` |
| 2 | CONTROL dry-run plan with / without the parameter | identical (the strategy is never parsed in a dry run) | identical |
| 3 | **CORE** RF1->RF3 of 3 x 150 MB at 8 MB/s | every partition `[x] -> [x,y] -> [x,y,z]`, **max adding = 1**, one replica catching up at a time; 182 s | `[x] -> [x,y,z]`, **max adding = 2**; 121 s |
| 4 | CONTROL: PR build without the parameter | = base: max adding = 2, 131 s | -- |
| 5 | chained `PrioritizeLarge,OneReplica...`, C=1, mixed plan (3 x `a` 150 MB RF1->3, 3 x `d` 220 MB RF2->3) | dispatch: the three `d` moves FIRST, then each `a` partition's two steps -- **order flipped**: a step carries 150 MB, less than a `d` move | the three `a` moves first (300 MB each), then `d` |
| 6 | one unthrottled 500 MB partition `[1] -> [1,2,3]` | `[1] -> [1,3] -> [1,3,2]`: 2 s + gap + 2 s, ~7 s end to end, 1 replica catching up | both at once, done in 3 s, 2 catching up |
| 7 | **STOP** during a step 2 | `a-0` rolled back only its in-flight step 2: **`[1,3]`**; `a-1`, `a-2` stayed at their completed step 1 (`[2,1]`, `[3,1]`); re-run adds one replica each | all 3 tasks DEAD, **every partition back to RF1**; the re-run re-copies both replicas (121 s) |
| 8 | topic DELETED during step 1 | step-1 tasks ABORTED (17:42:19) -- and their **step-2 tasks were then dispatched** and ABORTED too (17:43:29); idle ~150 s after the POST | 3 tasks ABORTED; idle 70 s after the POST |
| 9 | (OPT=1) `kafka3` stopped mid-move, 500 MB partition | step 1 (adding b3) finished in 2 s, so `kafka3` stopped during step 2: `DEAD ... because the new replica {Broker: 3} is down`, `1 tasks dead, 1 tasks completed`; partition left at **`[1,3]`** | DEAD, back to `[1]` |
| 10 | kill -9 Cruise Control mid step 1 | Kafka finished each in-flight step 1 (`[1,3]`, `[2,1]`, `[3,1]`); **no step 2 ever ran**; 8 MB/s rates + `lab-pr11-a` throttled replicas left behind | Kafka finished the whole move (`[x,y,z]`); same throttles left behind |
| 11 | `default.replica.movement.strategies=OneReplica...,Base` (cell `prdef`) | a request with no strategy is split (max adding = 1); a request naming `PrioritizeLargeReplicaMovementStrategy` alone is **not** (max adding = 2) | -- |

## Verdict: PASS, with review notes

The strategy does what it says, live: one new replica per partition at a time (S3, S5, S6, S11), and
an interrupted execution keeps every completed step instead of losing the whole move (S7, S9).

* **An ABORTED step still releases its successor (S8).** `hasRemainingPrecedingStep` only asks
  whether step n is still *remaining*, so after an ABORTED step n the next step is dispatched anyway.
  With a deleted topic that is harmless (it aborts too; ~80 s longer than the base). A DEAD step does
  not get that far: it stops the whole execution (`Stop the execution due to 1 dead tasks`, S9). If
  any ABORTED path exists for a partition that still exists, step n+1's target would add every
  remaining replica in one reassignment -- the thing the strategy exists to prevent. None was found
  here; a cheap guard is to drop the remaining steps of a partition whose earlier step did not
  complete.
* **Cost.** ~40-50 % longer wall clock here (182 s vs 121-131 s): each extra batch pays another
  throttle set/verify round on 3.7.2 (~10 s per broker read-back), and step n+1 waits for the next
  progress check.
* **Order semantics change when chained (S5).** With PrioritizeLarge, "large" ranks steps (one
  replica's worth), so a 2-replica proposal now ranks below a 1-replica proposal of a bigger
  partition. Worth a sentence in Pluggable-Components.md.
* **Defaults are replaced, not merged (S11).** Configuring it in `default.replica.movement.strategies`
  as a safety net is silently lost on any request that names another strategy (CC's existing rule).
* **Same unrelated commit as PR #4.** `cc150296` "Run AbstractKafkaSampleStoreTest without PowerMock"
  is also on PR #4 (`a9ae012e`); whichever merges second will conflict or duplicate.

## Lab notes

* **`max.active.user.tasks`** (default 5) counts recently COMPLETED tasks: S1's six requests plus the
  preflights turned S4's POST into a 500 `There are already 5 active user tasks`. Both PR #11 overlays
  now set 30, like every other playground's.
* **Per-scenario runs exposed two pipefail traps** that `all` hid (it calls `"s$n" || ...`, which
  disables errexit inside): `execute()` counting `dryrun=false` in `/user_tasks` of a FRESH CC (grep
  finds nothing -> the script dies silently right after the preflight), and `$(cell)` evaluated after
  scenario 10's kill -9 (`none`). Both fixed; `run_one` no longer exits 1 for every scenario but 10.
* S9's design throttled broker 2, but this plan adds broker 3 first; to hit "destination dies DURING
  step 1", throttle the FIRST added broker (read it from the preflight).
* A kill -9'd CC leaves its throttles (S10, both builds) -- PR #30's crash gap; `cleanup` clears them.
