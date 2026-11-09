# PR #35 on the JBOD lab -- defer replica movements until the destination log dir can hold the replica

[imans777/cruise-control#35](https://github.com/imans777/cruise-control/pull/35) head `6d8f856c` (`builds/cc-pr35`, branch
`lab/pr35-head`), base = its merge base `f63d19c3` (`builds/cc-pr35-base`, branch `lab/pr35-base`). Run 2026-10-30 04:20-05:17.

## Drive it

```bash
./pr35/run.sh               # the scenarios
./pr35/run.sh N [pr|base]   # run one; it puts the cell it needs on :9090
./pr35/run.sh restore       # lab-pr35-x deleted, mini cluster down, :9090 back to PR #20's v2-plain
./pr35/cc.sh pr|base lab|mini-true|mini-over
./pr35/mini.sh up|down|reset|status       # the tmpfs mini cluster
./pr35/mini.py layouts                    # what scenarios 3-6 build
java -cp '<cc>/cruise-control/build/dependant-libs/*' pr35/DirSpace.java localhost:19092   # what the tracker reads
```

Every scenario EXECUTES, but only scratch data moves: `lab-pr35-x` (20 MB) on the lab, the mini cluster's own topics there.

## Two clusters, and why

**The JBOD lab cannot exercise this PR.** Its log dirs are bind mounts of the host's disk, so `describeLogDirs` reports the same
APFS volume for all twelve (`DirSpace.java`): total 471,482 MB, usable 73,767 MB. The tracker takes a dir's usage as
`max(replica bytes, total - usable)` = **397,714 MB** and its capacity as `min(total, capacity config)` = **10,000 MB**, so every
dir has "0 MB free" and every movement is refused (scenarios 1-2).

**The mini cluster** (`pr35/mini/compose.yml`, project `cclab35`, ports 29092-29094): 3 x `apache/kafka:4.3.2`, 3 log dirs each,
**every log dir its own 250 MB tmpfs** -- a separate filesystem per dir, as production JBOD has, so the numbers the tracker reads
describe that dir alone, and a dir that really fills up fails with ENOSPC. Heaps 320 MB, ~210 MB RSS per broker idle. tmpfs is
wiped when a container stops; `mini.sh reset` rebuilds in seconds. Cells: `mini-true` (dirs declared at their real 250 MB),
`mini-over` (declared at 2000 MB -- the misconfigured operator of the PR's Troubleshooting entry).

## Results

| # | scenario | PR `6d8f856c` | base `f63d19c3` |
|---|---|---|---|
| 1 | lab: RF1 -> RF2 of the 20 MB `lab-pr35-x` | **fails in 36 ms**: `it needs 20 MB on log dir /var/lib/kafka/d4 of broker 2, which has 0 MB free of 10000 MB` (b2:d4 holds 93 MB); user task `CompletedWithError` | done in 10 s, `Replicas: 1,2` |
| 2 | lab: `rebalance_disk` that can only move `lab-pr35-x` (one intra move) | **fails in 21 ms**: `needs 20 MB on log dir /var/lib/kafka/d3 of broker 1, which has 0 MB free of 10000 MB` (b1:d3 holds 187 MB) | (an intra move of 20 MB; the base executes these) |
| 3 | mini, OVERSTATED capacity: RF1 -> RF3 of t0 (100 MB) + t1 (20 MB); broker 3's dirs at 202 of 250 MB | t1 starts and completes (10 s); t0 `needs 100 MB on log dir /var/lib/kafka/d1 of broker 3, which has 48 MB free of 250 MB` -> describes again -> **stops at 19.3 s with the new error**; b3 peak 222 MB; t1 keeps RF3, t0 stays RF1 | both start; t0's copy fills b3:d1 to 250/250: `No space left on device` -> **`f1-0,t0-0 are offline`** -- f1 (RF1, 200 MB, not in the request) leaderless; executor stuck IN_PROGRESS until stopped, then logs **`Execution succeeded`** |
| 4 | mini: the PR's own example -- plan = B (190 MB) b3:d1 -> d3 and m3 (60 MB) b3:d2 -> d1; d1 at 207 of 250 | m3 deferred (`needs 60 MB ... 43 MB free`); B done; `wait for the replicas replaced ... to be deleted`; m3 starts one tick later; **succeeded in 30 s, b3:d1 never above 207 MB** | both start: m3's future fills d1: ENOSPC -> **B-0 and s-0 offline**, B's future orphaned on d3 at 46 MB; the executor dies on the known NPE (`getCurrentReplicaLogDir()` is null, `ExecutionUtils.isIntraBrokerReplicaActionDone`) |
| 5 | 4 with `log.segment.delete.delay.ms=60000` (dynamic cluster default) | read via `describeConfigs`: Kafka deleted B's old copy at +66.6 s (swap +6.2 s), the tracker released it at CC's completion time + 60 s = **8 s after the real deletion**, m3 started then; succeeded in 80 s; d1 never above 207 MB | -- |
| 6 | 5, `stop_proposal_execution` during the 60 s wait | **idle 4 s after the stop**; m3 never started; B's move kept | -- |

## Verdict: the mechanism works; one accounting flaw blocks it on shared filesystems

Where each log dir is its own filesystem (scenarios 3-6) the PR does what it says, against a real broker: the movement that
would overflow a dir is held back, everything else starts in the first planning round as on the base (t1 and B: 10 s on both
sides), the deferred one starts once Kafka has really deleted the replaced replica, the "describe again, then fail" path fires
with a clear message, completed movements stay, and a stop is honoured while waiting. On the same inputs the base fills the dir,
**takes partitions that were not part of the request offline**, and either hangs (inter) or crashes (intra).

Review notes:

1. **Filesystem usage is compared against the CONFIGURED capacity** (scenarios 1-2). `used = max(replicas, total - usable)` and
   `capacity = min(total, config)` mix two scales: when the filesystem under a log dir holds more than the declared capacity of
   anything else -- other log dirs on the same filesystem, the OS, a bind mount, a disk declared smaller than it is to keep
   headroom -- every movement to it is refused and the execution stops at once. On this lab: 20 MB into a dir with 93 MB of
   replicas, declared at 10 GB, with 72 GB free on the disk -> "0 MB free". Suggestion: check the two limits separately --
   `replica bytes + charges <= configured capacity` and `charges <= usable bytes` -- i.e. free = `min(config - replicas, usable)`.
   The converse is not run here: several log dirs on ONE filesystem each see the whole `usable`, so two concurrent movements into
   two of them can each fit and together overflow it.
2. **No way to turn it off.** "Always on, no config" means a deployment hit by note 1 can only lie in its capacity file
   (>= the filesystem size), which also changes every plan. A switch -- or at least one that ignores the filesystem numbers --
   would make the upgrade safe.
3. **A deferral costs an extra progress tick.** The release is timed from when the executor NOTICES the completion (+ the delay),
   and `WAIT_FOR_DELETIONS` then sleeps a full `execution.progress.check.interval.ms`: with a 1 s delay m3 started 17 s after Kafka
   had freed d1 (two 10 s ticks, scenario 4). Always conservative, never early -- a nit: sleep until the earliest due release.
4. **The refusal names one dir when Kafka may pick several.** Scenario 3 checked all three tied dirs of broker 3 but the message
   says `on log dir /var/lib/kafka/d1`. "on any of d1, d2, d3" would match what was checked. (Kafka did pick d1 on the base.)
5. `/state` shows nothing during a deferral (60 s of plain `INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS` in scenario 5) --
   already listed in the PR as not included; the log repeats `wait for the replicas replaced ...` every tick.

Base behaviour seen on the way, not this PR's: a stopped execution with a DEAD task ends `Execution succeeded`; the intra-broker
NPE once a source dir is offline.

Not run: an inter-broker deferral that later proceeds (scenario 3 covers fit / defer / fail for inter-broker), the charge moving
to the dir `describeReplicaLogDirs` reports, dead destination brokers, partitions growing during a move, the PR #15 restart case
(INTEGRATION: #35's tracker misses moves #15 adopts).

## Lab notes

* `mini.py layout` deletes the previous topics first and must wait for their `-delete` dirs: with the 60 s delay the old data
  still occupies the tmpfs, and the first rebuild of scenario 6 filled b3:d1 on its own (ENOSPC during the FILL, no CC involved).
* Kafka 4.3's docker image formats empty tmpfs dirs at every start, so a reset cluster is a fresh cluster (new directory ids).
* Watch a dir with `./pr35/mini.py watch <broker> <dir> <stop-file>`: `df` on the tmpfs every 0.5 s -- the filesystem's truth,
  including `-future` and `-delete` dirs that `describeLogDirs` reports differently or not at all.
