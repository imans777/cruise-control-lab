# PR #15 v2 -- the fixes of 2026-10-28 on the JBOD lab

[imans777/cruise-control#15](https://github.com/imans777/cruise-control/pull/15), rebased on main `09c8f928` plus the
fix commit (resume guards, the cleanup as a visible/stoppable/bounded execution, value-matched throttle removal, `/state`
recovery block, fsync + streamed JSON). Build: `builds/cc-pr15-v2`, branch `pr15-fixes`. Run 2026-10-28, Kafka 3.7.2,
3 brokers. Design and the gaps that stay open: `../pr15/INTEGRATION.md`.

## Drive it

```bash
./pr15v2/run.sh            # the scenarios, numbered
./pr15v2/run.sh 5          # one scenario on its cell (v = resume off, vr = resume on, vt = cleanup timeout 60 s)
./pr15v2/cc.sh             # which cell serves :9090, and the state file
./pr15v2/run.sh resetpair  # the pair back at [1,2], only the marker, no state file
PR15_REPO=builds/cc-pr15-v2 ./pr15/run.sh 4   # a scenario of the first pr15 lab, on the v2 build
```

The rig is pr30's/pr15x30's: `topic_configuration` adds a replica on broker 3 to `lab-pr30-fast` (done at once) and
`lab-pr30-slow` (~146 MB, still moving when Cruise Control is killed). Every scenario ends on one VERDICT: executor idle,
nothing in flight, no throttle but slow's foreign `99:2` marker, no state file.

## Results

| # | scenario | cell | what happened | VERDICT |
|---|---|---|---|---|
| 1 | CONTROL: ordinary throttled execution | v | v2 state file with the outside fingerprint (`{1: 18, 2: 18, 3: 16}`), deleted at the end | clean |
| 2 | kill -9 mid-move, resume off | v | `RECOVERING_INTERRUPTED_EXECUTION` + `WAITING_FOR_IN_FLIGHT_MOVEMENTS` right after the restart; a new execution -> 500 "...(Cruise Control is cleaning up the execution 62216885... that was interrupted by a restart)"; slow finished, throttles removed, 166 s | clean |
| 3 | kill -9 mid-move, resume on, cluster unchanged | vr | `RESUMED`, slow adopted (not resubmitted); a new execution -> 500 "...(the ongoing execution ... is resumed after a Cruise Control restart)"; 166 s | clean |
| 4 | SIGTERM mid-move, resume on | vr | exit cut at 30.5 s (pre-existing shutdown deadlock), slow still in flight -> adopted after the restart; 127 s | clean |
| 5 | **the cluster diverged**: an operator moved `lab-pr15v2-other-0` [1,2] -> [1,3] while CC was down; resume on | vr | NOT resumed: "the cluster has changed since the execution was interrupted (2 difference(s), e.g. broker 2: 19 -> 18 replicas outside the execution)", divergences `broker 2: 19 -> 18`, `broker 3: 16 -> 17` in `/state`; cleanup waited for slow, removed the throttles | clean |
| 6 | an operator set broker 1's rates to 10 MB/s while CC was down; resume off | v | b1's 10 MB/s KEPT (`keptThrottles` in `/state`, "Keeping the throttled rate ... which is not the throttle of the interrupted execution"), the execution's 1 MB/s removed elsewhere | clean (b1 = operator's) |
| 7 | an operator's cluster-wide DEFAULT 2 MB/s at recovery (first #15 build: wedged forever) | v | cleanup done 85 s after the restart (45 s waiting for slow), default intact | clean |
| 8 | slow at 100 KB/s in flight during the cleanup; a new execution; then `stop_proposal_execution` | v | `inFlightPartitionMovements: [lab-pr30-slow-0]`; new execution -> 500; stop -> "Cancelling 1 in-flight partition reassignment(s) because the cleanup was stopped", idle 29 s after the stop; slow back on [1,2] | clean |
| 9 | the same with `interrupted.execution.cleanup.timeout.ms=60000` | vt | "Cancelling ... because the cleanup timed out" at +60 s; clean 117 s after the restart | clean |
| 10 | the state is 2 h old, resume on | vr | NOT resumed: "it last made progress 7206 seconds ago, more than resume.interrupted.execution.max.age.ms (3600000 ms)"; cleaned up | clean |
| 11 | `stop_proposal_execution` on a RESUMED execution (slow adopted at 100 KB/s) | vr | the resumed run stopped like any execution: slow rolled back to [1,2], idle 37 s after the stop, file deleted | clean |
| 12 | kill -9; Kafka finishes slow; kafka3 DOWN at the restart | v | brokers 1, 2 + topics cleaned; "Throttled rates that were not removed: [broker 3: not alive -- ...]" as an ALERT and in `keptThrottles`; b3's rate still there when kafka3 is back | **DANGLING b3** -- expected: the known limit (needs a persisted record, #30) |

Reruns of the first pr15 lab's scenarios on the v2 build (`PR15_REPO=builds/cc-pr15-v2 ./pr15/run.sh N`):

| pr15 # | scenario | result |
|---|---|---|
| 2 | `demote_broker 1` killed -9 in its leadership phase, resume on (all guards on) | PASS: every divergence check passed, `Recovered task states: {COMPLETED=16, PENDING=10}`, the 10 leader movements done in 98 s, broker 1 leads 0, `recentlyDemotedBrokers=[1]`, file deleted |
| 4 | `remove_disks b1 /var/lib/kafka/d1` killed -9 mid-copy (1 move done, `big-2`'s future at 150 MB), 90 s on the base build, then resume on | PASS: logdir fingerprint, foreign-future and free-space checks passed; the future ADOPTED (`Adopted 1 in-progress task ... INTRA_BROKER_REPLICA_ACTION(1) big-2`), only the 2 pending moves started; d1 empty, no futures, file deleted |

The first attempt of pr15 #4 stopped at the lab's own modelcheck gate: scenario 5's empty scratch topic had DISK = 0 in
the model. Scenario 5 now deletes its scratch topic.

## Notes

* A lab trap found on the way (not a PR finding): `kafka-reassign-partitions --execute` refuses a new reassignment while
  ANY other is in flight unless `--additional` is given -- scenario 5's operator move needs it.
* Scenario 12 is the one gap that stays on #15 alone: a broker that is down while the cleanup runs keeps its rate. It is
  reported now (alert + `/state`); removing it later needs the throttles still to remove persisted beyond the execution
  state -- #30's `AppliedThrottles` persisted, as in the pr15x30 wiring.
* Overhead: `../pr15/bench.sh` (new) vs `../pr15/bench.sh old` -- see `../pr15/runs/bench-*`. Streaming the JSON cuts the
  garbage per write ~7x and halves the write time of 50k-100k partition plans; syncing the file and directory adds
  ~10-20 ms per write on this SSD, which dominates small plans (1k partitions: 5 -> 25 ms).

## 2026-10-30: the adopted log-dir move (fork #15 comment 6503515803)

`./pr15/run.sh 12` (new): `remove_disks` b1 d1 killed -9 once nothing is PENDING (2 COMPLETED, `big-1`'s future at
~200 MB), log-dir throttle held at 2 MB/s through the resume. Run with `PR15_REPO=<build>`.

| build | what happened | VERDICT |
|---|---|---|
| `builds/cc-pr15-v2` (c5ad7193) | inter phase logs `Finished tasks: [... INTRA ... big-1 ... COMPLETED]` 5 s after the resume, `Starting 0 intra-broker`, "resumed execution is finished" at 03:38:50, state file deleted; Kafka copied `big-1` alone until ~03:41:45 | BUG |
| `builds/cc-pr15-v3` (branch `pr15-adopted-intra`, the fix: each phase only looks at its own task type) | `Starting 1 intra-broker`, `big-1` IN_PROGRESS for 3 min, COMPLETED at 03:49:16 when the future was gone, then finished | fixed |

Logs: `../pr15/runs/s12-cc-pr15-v2*`, `../pr15/runs/s12-cc-pr15-v3*`. Cosmetic leftover: the progress line says `562/0 MB`
(the MB total excludes adopted moves; the inter phase has the same).
