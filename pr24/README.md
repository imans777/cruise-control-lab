# PR #24 on the JBOD lab -- execution-progress and per-anomaly-type self-healing metrics

[imans777/cruise-control#24](https://github.com/imans777/cruise-control/pull/24) head `75ceca6b`, base
`fc85868e` (the fork's main, `builds/cc-pr30-base`). Run 2026-10-26, 19:19-20:30 (`all` for the PR
side; it stopped at the base switch because of S11's parked log-dir move, so the base side ran via
`./pr24/run.sh base`).

## Drive it

```bash
./pr24/cc.sh pr|base      # JMX on 9099; a restart resets every counter and runtime self-healing toggle
./pr24/run.sh N           # scenario N on the side serving :9090
./pr24/run.sh all         # PR 1-11, then base 1, 2, 3, 5, 7, reset
./pr24/run.sh base        # just the base side + reset
./pr24/run.sh reset       # scratch topics, throttles, self-healing off, START
```

**INTRUSIVE:** S3-S5 displace three `hot` replicas and run throttled rebalances of `hot`; S6-S8 turn
self-healing on at runtime for ONE anomaly type at a time (scratch topics, or `hot` -- `big` and
`idle` are excluded from movement in this overlay); S10 starts and cancels a 2 MB/s log-dir move of
`big-0`; S11 runs a 20 MB/s disk rebalance.

## What is measured

The PR adds 9 Executor gauges (`ongoing-execution-duration-ms`, and for inter- and intra-broker
`...-data-movement-{total,finished,in-execution,remaining}-MB`) and 18 AnomalyDetector sensors
(`num-of-self-healing-{started,ended}-for-<type>`, `ongoing-self-healing-duration-ms-for-<type>`).
`pr24/watch.py` samples them over JMX (`pr24/jmx/Pr24Jmx.java`, every 250-1000 ms) next to `/state`
(every 2 s) and checks: total constant; finished + in-execution + remaining == total; a constant
implied start; zero once idle; remaining > 0 while `/state` lists pending tasks.

## Results

| # | scenario | PR `75ceca6b` | base `fc85868e` |
|---|---|---|---|
| 1 | MBean inventory, `Sensors.md` vs live | all 27 new names live; Sensors.md 111 documented = 111 live, no diff either way | the new MBeans do not exist |
| 2 | CONTROL dry run | no gauge moves | -- |
| 3 | throttled inter-broker rebalance, 4 moves / 252 MB | total constant 252; sum holds in every sample; start constant; zero at idle. The gauges count a task "in-execution" ~5 s before `/state` does (the throttle set/verify window on 3.7.2) | -- |
| 4 | stop MID-task, rejected 2nd POST, `stop_ongoing_execution=true` | 2nd POST 500 `Cannot start a new execution...`; with the flag -> 202, a new execution after the stop. During the stop: `remaining` -> 0 at once and the stopped in-flight task counts as `finished` (62 MB), so the sum drops to 62 of 189 for 40 s -- **as Sensors.md documents** ("finished (completed, aborted or dead)", "remaining ... 0 once a stop is requested"); CC's own log for the same stop says `1 tasks dead, 0 tasks completed, 127 remaining data to move` | -- |
| 5 | **an IDLE `stop_proposal_execution`, then a normal execution** | the execution runs normally (3 tasks COMPLETED, finished 63 -> 124 -> 187 MB) but **`remaining-MB` reads 0 from the first sample to the last** while `/state` lists pending tasks (221/221 samples); the pre-existing `Executor.replica-action-pending` reads 0 too | the pre-existing `replica-action-pending` reads **0 in 217/217** samples with pending tasks -- the same flag |
| 6 | TOPIC_ANOMALY whose fix cannot start (target RF 4 > 3 brokers) | detected, the fix fails (`Unable to change replication factor ... only 3 alive brokers`), `started` stays 0 -- a failed start is not counted | -- |
| 7 | TOPIC_ANOMALY self-healing: frozen, stopped, then success | (started, ended): (0,0) -> (1,0) -> (1,1) [`completed with error`, 65 s] -> (2,1) -> (2,2) [success]; ongoing duration peaked 65.3 s = CC's `Total time: 65498 ms` | same flow, no sensors |
| 8 | GOAL_VIOLATION self-healing | its own counters (0,0) -> (1,0) -> (1,1), independent of TOPIC_ANOMALY's; executor gauges consistent on a self-healing execution | -- |
| 9 | leadership-only execution | duration counts (4.9 s); every data gauge stays 0 | -- |
| 10 | an execution that fails at start (ongoing log-dir move) | 500 `OngoingExecutionException`; no gauge moved, nothing stale | -- |
| 11 | intra-broker `rebalance_disk`, 11 moves / 3668 MB, C=1 | intra total constant, sum holds, remaining > 0 while pending (S5's flag was reset by then); one move (`big-1` b1 d1->d2) parked at lag 0 (Kafka 3.7.2) -- the gauges kept it "in-execution" for the 15 min it hung | -- |

## Verdict: works as documented; one bug inherited and made more visible

All 27 sensors exist, are documented exactly, count per anomaly type, and keep their invariants on
ordinary, self-healing, leadership-only and failed-start executions.

* **An idle stop poisons the next execution's `remaining-MB` (S5).** `stop_proposal_execution` with
  nothing running sets the tracker's `_stopRequested`; the next execution resets the executor's stop
  *signal* but not that flag, which is only cleared by `ExecutionTaskTracker.clear()` at the END of an
  execution. The PR's gauge is `_stopRequested ? 0 : remaining`, so for that whole execution remaining
  reads 0 -- progress 0 %-left, ETA 0. The pre-existing `replica-action-pending` gauge has the same
  bug on the base (217/217 samples), so the root cause is upstream; the PR extends it to the gauge most
  likely to drive a progress bar. One fix covers both: reset `_stopRequested` when an execution starts
  (or don't set it when no execution is ongoing).
* **`finished` includes dead/aborted work (S4).** After a stop, a rolled-back task shows as 62 MB
  "finished" while CC logs 0 completed and 127 MB remaining. Documented, but a dashboard reading
  finished/total as progress reports progress that did not happen. Consider separate completed vs
  dead/aborted gauges.
* Housekeeping: the branch also carries `751cc557` "Avoid class-mocking KafkaFuture in
  AbstractKafkaSampleStoreTest" -- the fourth PR touching that test (#4, #11, #20 too).

## Lab notes

* **Kafka 3.7.2 parked a finished log-dir move** (`big-1`, future at lag 0, never promoted): CC sat in
  `INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS`, a stop hung in `STOPPING_EXECUTION`, and the
  `alterReplicaLogDirs`-to-current-dir cancel cleared the future only for ~5 s before it reappeared.
  `docker compose restart kafka1` completed it and the executor went idle in 10 s. `pr24/run.sh` S11
  now calls `unstick` (stop + restart the brokers holding futures) so `all` cannot strand there.
* `watch.py`'s sum/start checks assume one execution and no stop; S4 and S7 run two executions, so
  their "FAIL" lines there are expected, not findings. The idle-zero check allows 1 sample; at 250 ms
  sampling ~1 s of skew shows as 3-4.
