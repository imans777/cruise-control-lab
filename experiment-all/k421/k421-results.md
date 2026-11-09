# K421 results (experiment-all 8eac0099 on apache/kafka:4.2.1, fresh cluster MV 4.2-IV1, ELR on)

| item | feature | 4.2.1 | vs 3.7.2 | note |
|---|---|---|---|---|
| 1 | #3 stats capture+verify | 128/21 FAIL | same FAIL set as 3.7.2 ref (stale verifier) + remove_disks 500 NotEnoughValidWindows | remove_disks: #40 needs 5 valid windows, run ~85 s after restart; check with pr40 + 3.7.2 same-build |
| 2 | #8 phantom disk | PASS | same | |
| 3 | #8 failed log dir | PASS | same | 4.2.1 marks dir offline, broker stays up |
| 4 | #10 busy loop | PASS | same | 6000 ms -> 1 ms |
| 5 | #10 two-way swap | PASS | same | |
| 6,7,8 | #7 bands | PASS | same | |
| 10,11 | #1 scope / by-broker legality | PASS | same | |
| 12,13 | #4 swaps | PASS | identical | |
| 14,15 | #6 included_topics | PASS 11/11 | same | |
| 62,63,64 | #37 / #37x#34 | PASS | v2 behaviour (ref predates v2) | driver fix pr37 (grep under pipefail) |
| sA a,b | #16 I/O goal | PASS | same | |
| 16 | #30 operator default | PASS | same | |
| 17 | #30 kafka3 down | PASS | same | |
| 18 | #13 adjuster off | PASS | same | driver fix pr13 EXCL lab-pr.* |
| 22 | #17 repl throttle raise | PASS, 0 x 202 | same | |
| 23 | #17 logdir throttle raise | PASS | BETTER (3.7.2 hung 5/6 on parked future) | |
| 19 | #2 rollback | PASS | same (33.4 s / 8.1 s) | |
| 20 | #26 detection | PASS | same | |
| 21 | #26 self-heal | PASS | same | restores operator's pre-existing 5 MB/s (pr2 knob) |
| 27 | #24 intra gauges | PASS 4/4 | same | |
| 28 | #29 in-flight progress | PASS | same | |
| 29 | #29 stall alert 10 s | PASS | identical | |
| 31 | #29 JMX | PASS | same MBean set | |
| 24,25,26,30 | #24/#29 inter-broker | rerun E | precondition: RD plan needs scratch-free dataset | |

Harness changes: kver.sh, KAFKA_IMAGE in compose/lib.sh/stop.sh, setup.sh reporter glob, run.sh -k<ver> log names, pr37 grep fix, pr13 EXCL.
Harness traps found: __consumer_offsets missing on a fresh cluster (drivers count 23); scratch topics left by earlier items change plans;
pr2 leaves 5 MB/s log-dir throttle -> retention held during moves -> modelcheck disagrees for ~30 min; self-healing cell alive during a layout restore.

## batch E/F (2026-11-07 21:50 -> )

| 24 | #24 MBean inventory | PASS | identical (111/121) | |
| 25 | #24 inter gauges | PASS 4/4 | same | scratch-free dataset |
| 26 | #24 stop mid-task | same as 3.7.2 | same 2 FAIL invariants (stop/replace) | |
| 30 | #29 inter-broker under 1 MB/s | DID NOT FINISH (first move 51 min, stalled) | 3.7.2 finished in 870 s | leader-side throttle incl. kept in-sync follower (fix 2); A/B on 3.7.2 same build TODO |
| 56 | #1 bug 1 offline dir | PASS | same | |
| 57 | #38 control | rerun (lab-pr38-x missing -> prep done) | | |
| 58 | #38 limit 1 | PASS | identical | logdir pre-pinning works on 4.2.1 |
| 59 | #39 queued disk | PASS | 42 s vs 690 s | |
| 60,61,65 | #39 | PASS | same | |
| sD2 | D2 | 5/6, check 1 FAIL (b1 L 1358538 != X) | ref c33cffbd predates adjuster v3 need floor | A/B on 3.7.2 same build TODO |
| sE | #24x#26, #29x#2 | PASS 5/5 | same | |
| sD6 | D6 | INVALID (my pre-start served cc-pr26 alone) | | rerun with EA env |
Observation: 4.2.1 also holds retention while log-dir moves run (hot 97-110 MB, cap 60); cleared by itself once moves end (seen at 20:4x), and by restart.
| 57 | #38 control | PASS (control) | same shape (Kafka stacks up to 3/logdir; 3.7.2 up to 5) | after ./pr38/run.sh prep |
| 32-48 | #15 v2 / #15x30 recovery | all VERDICT "nothing dangling" | SAME as 3.7.2 (k421/verdicts.sh) | batch F2, after ./pr30/run.sh prep |
| 49-54 | #15x30 | SAME (nothing dangling) | same | |
| 55 | #15x30 writer fights b1's rate | DIFF: b1=4 MB/s left (state none = the writer's) | 3.7.2 nothing left | NOT a CC defect: the fighter relies on 3.7.2's stale read-back of a broker-rate DELETE (fighter.sh header); on 4.2.1 CC's clear verified in 10 s, then the writer re-added. 4.2.1 also reads a just-deleted rate back once as its old value with source DEFAULT_CONFIG; #25's retry handles it |
| sF 1,2 | #15x26, #15x13 across kill -9 | PASS 4/4, 3/3 | same | |
| sD6 (rerun, EA env) | D6 self-heal scoped | PASS 4/4 | identical | first run INVALID (my pre-start served cc-pr26 alone) |
| pr2/outage.sh 1 | #2 no-response fix | PASS: 0 DEAD, <=1 move per broker | same as 2026-11-07 3.7.2 lab | |
| pr41 all | #41 RF-change load before | PASS 3/3 | same | |
| pr40 1-5 | #40 remove_disks via intra goals | pr cell: HTTP 500 NotEnoughValidWindows (1, then 4 of 5) on every call; base 200 | SAME on 3.7.2 (2026-11-04 03:53:41: first call 500 "only 1 valid windows", later 200) | NOT Kafka: #40 adds intra.broker.goals (Usage/IO goals need num.partition.metrics.windows valid windows; Capacity goal needs 1) -> remove_disks needs 5 valid windows after a CC start; pr40's need() waits for numMonitoredWindows (counts invalid ones). Also explains item 1's remove_disks 500s. Rerun pr40 later with a longer warm-up for the substance. |
| pr5 1-8 (SIDES=pr) | #5 RF decrease offline/lagging | PASS: HTTP codes per scenario identical to 3.7.2; expect.py: every decrease follows the PR rule (s5 PR 12 both 28, s6 PR 2, s8 PR 2 both 1, no NEITHER) | ref = cc-pr5 alone 2026-10-26 (s8 had 1 NEITHER) | counts differ with the data set only |
| prdemote 1-12 (CELL ea18 -> cc-ea-lab) | #18 demote a disk with lagging followers | dry runs 3-6,12 expect.py PASS; item 7 (default) demoted only fully in-sync partitions, skipped URPs and RF1 (WARN), 10 s; item 8 (skip_urp=false): leaders only to in-sync replicas, the reorder reassignments waited for the lagging b3 replicas and completed right after item 9 lifted their throttle (succeeded, 932 s, 0 dead) | build (item 1) FAIL: urp-3's b2 follower rejoined the ISR despite the 0-rate throttle (README: the 0 quota only blocks while the quota sensor > 0) -> case (3) "no follower in ISR" not exercised on 4.2.1 | NOTE: items 7/8 were never run on 3.7.2 (README: executions are run by hand); I ran them on the 4.2.1 test cluster only |
| pr40 rerun (settle 120 s) | #40 | scenarios 1,2 PASS on pr (200, removed disk empty, only its replicas, only its broker; Capacity/IO/Usage goals reported); 3,4 still 500 (4 of 5 windows right after scenario 3's execution) -> execute() now also settles 120 s; rerun 3-5 | | |
| pr40 3-5 (settle after execute too) | #40 | PASS: 3 = after a real disk rebalance remove_disks meets all goals; 4 = the removal EXECUTED, d2 empty per kafka-log-dirs, only its replicas, only broker 2 (31 s); 5 reset | 3.7.2 2026-11-04 same | pr40 fully PASS on 4.2.1 |
| item 1 on 3.7.2, same build | #3 | 128/21, the same FAIL set as 4.2.1 (incl. remove_disks 500s) | SAME | settled: not Kafka |
| sD2 on 3.7.2, same build | D2 | check 1 FAIL the same way (b1 L 1.52 MB/s vs X 1 MB/s), 2-4 PASS | SAME | settled: adjuster v3 need floor (D2 allows the override), not Kafka |
| pr13x9 both on 3.7.2, same build | C6 | 7/7 moves of 1 MB (scratch topics), 5 admitted at first call | not comparable | both versions' plans moved scratch partitions (driver EXCL lacked lab-pr.*; 4.2.1 moved lab-pr38-x, no writes -> admitting 5 is right). EXCL fixed; C6 against hot partitions: rerun |
| item 30 on 3.7.2, same build | #29 | precondition FAIL (the lab's leftover scratch topics keep ReplicaDistributionGoal balanced; not deleted) | | replaced by the Kafka-level A/B below |
| k421/throttle_ab.sh on 3.7.2 | item 30's mechanism, no CC | 1 MB/s: NEVER catches up (24-38 of 62 MB at 240 s, cancelled); 2 MB/s: COMPLETE in 89 s | | => item 30's stall is NOT 4.2.1-specific: in-sync kept follower counted on the leader quota (T - 2W ~ 0 at T=1 MB/s, W=0.5 MB/s) = fix 2 |
| k421/throttle_ab.sh on 4.2.1 | item 30's mechanism, no CC | 1 MB/s: NEVER catches up (cancelled at 240 s); 2 MB/s: COMPLETE in 65 s | SAME as 3.7.2 (never / 89 s) | item 30 SETTLED: not 4.2.1 |
| C6 pr13x9 both (scratch-free 4.2.1) | #9 x #13 | admissions 2,1,0,1; 4/4 moves, succeeded 423 s; adjuster F on b3 2.0->2.36->1.33->1.05 MB/s; b3 12% above capacity, 41% above 0.8 target | no same-build 3.7.2 A/B (needs a scratch-free data set) | works; README's older #9 run (6 MB/s) had 4% |
