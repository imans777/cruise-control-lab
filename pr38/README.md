# PR #38: limit concurrent partition movements per logdir (BUGS-TO-FIX feature 4)

Build: `builds/cc-f4` (branch `logdir-movement-limit`, head `db4c8412`, on main `f63d19c3`). One build, two cells:
`./pr38/cc.sh off` (`num.concurrent.partition.movements.per.logdir=0`, the default) and `./pr38/cc.sh on` (`=1`).

Vehicle: `lab-pr38-x`, 8 partitions RF1 on broker 1, two in each of its logdirs d1..d4, ~31 MB each
(`./pr38/run.sh prep`). Each scenario changes it RF1 -> RF3 at `replication_throttle=8 MB/s`, so broker 1 is the read
side of every movement, and brokers 2 and 3 create 8 new replicas each. `pr38/watch.py` polls Kafka once a second
(host-side Admin for leaders and adding replicas, the host bind mounts for the logdir of each replica) and counts the
movements on each logdir: a movement reads the leader's logdir and writes the adding replica's logdir.

## Results, 2026-11-03 (Kafka 3.7.2, 3 brokers x 4 logdirs)

| | off (Kafka picks the logdir) | on (limit 1) |
|---|---|---|
| movements in flight at once | 8 | 4 (one per source logdir) |
| most movements on one logdir at once | **5** (broker 2 d1) | **1** (every logdir of every broker) |
| per-logdir peaks, broker 1 / 2 / 3 | 2,2,2,2 / 5,1,0,2 / 3,1,2,2 | 1,1,1,1 / 1,1,1,1 / 1,1,1,1 |
| new replicas per logdir (d1/d2/d3/d4, both brokers) | 8 / 2 / 2 / 4 | 4 / 4 / 4 / 4 |
| waves | 1 | 2 (4 tasks each; 4 "waits for a logdir" INFO lines) |
| data phase (Kafka reassigning) | 58 s | 28 s + 28 s |
| wall clock, POST to finished | 133 s | 211 s |

- Pinning held on 3.7.2: no "created on its destination broker before" and no "Failed to set the logdir" line; every new
  replica was born in the logdir the executor picked.
- The wall-clock difference is not the limit: on main, `ReplicationThrottleHelper` takes ~30-40 s to set and again to
  clear the throttles on this 3.7.2 lab (its read-after-write verification), and it does so per wave. The data phases
  sum to the same 56-58 s, because the 8 MB/s throttle on broker 1 is the bottleneck either way.

Logs: `runs/s1-*.log`, `runs/s2-*.log`, `runs/watch-s1-off.jsonl`, `runs/watch-s2-on.jsonl`, `runs/logs/cc-*.out`.

## On experiment-all `df2570c3` (`./experiment-all/run.sh 57`, `58`)

Same per-logdir result: off, up to 5 movements on one logdir (broker 2's d1) and new replicas 8/2/2/4; on, at most 1 on every
logdir of every broker and 4/4/4/4, with 4 "waits for a logdir" lines. Wall clock 90 s off vs 111 s on: experiment-all's batched
throttle helper (#25/#30) takes far less per wave than main's (133 s vs 211 s above).
