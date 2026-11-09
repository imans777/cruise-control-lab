# PR #41: topic_configuration reports the load before the RF change

Fork PR #41 / upstream #2492, issue #2491. In experiment-all as (PR#41), right after (PR#5): tip 9c54f088.

`./pr41/cc.sh base|pr|main` puts a cell on :9090; `./pr41/run.sh 1|2|3|all|ab` runs dry runs only
(1 = hot RF 2->1, 2 = hot RF 2->3, 3 = big RF 3->2). Results in `runs/dry/` (`normal/`: the runs below,
`first/`: the first base run, `hash2/`: the identity-hash experiment).

| Cell | Build | 1: hot 2->1 | 2: hot 2->3 | 3: big 3->2 |
|---|---|---|---|---|
| base | experiment-all 9aa7e46d | before == after, both already RF 1: FAIL | before already counts the new replicas: FAIL | FAIL |
| main | main f63d19c3 + 41b0149d | PASS | PASS | PASS |
| pr | experiment-all 9c54f088 | PASS | PASS | PASS |

"PASS" = loadBeforeOptimization equals GET /load on every broker, and loadAfterOptimization has the replicas of the
new RF. Example, cell pr, hot 2->1: broker 2 goes 30 -> 27 replicas, 2681 -> 2487 MB, follower NW in 1533 -> 0 KB/s.

Proposal counts differ between runs (base 14 for item 1; pr 9, then 14 after a restart). That is NOT this change:
with `KAFKA_OPTS="-XX:+UnlockExperimentalVMOptions -XX:hashCode=2"` (every identity hash the same) base and pr
give the same 14 proposals for items 1 and 2. The extra proposals are leadership-only reorders of other topics,
and which ones the goals pick depends on the iteration order of identity-hashed model objects (Partition, Host,
Rack and Load have no hashCode), which changes with anything that hashes objects in another order.

Lab resources (2026-11-06, made lighter so the host stays responsive): VM 4 cpus / 4608 MiB (was 6 / 7168), brokers 0.6 cpu /
1000m / heap 512m (was 1.0 / 1500m / 1g), producer only (no consumer groups), Cruise Control heap 512m (this
driver; other drivers still start it with 1g).
