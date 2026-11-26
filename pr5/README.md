# PR #5 on the JBOD lab -- RF decrease with offline replicas or lagging followers

[imans777/cruise-control#5](https://github.com/imans777/cruise-control/pull/5) head `be83a9ce`, base
`b2bea48e` (`builds/cc-pr10-base`). Run 2026-10-26, 16:21-16:53 (31 min, `./pr5/run.sh all`).

## Drive it

```bash
./pr5/run.sh             # the scenarios
./pr5/run.sh N           # N on the base, then the PR (SIDES="pr" for one side); needs prep once
./pr5/run.sh all         # prep, base 1-7 + 8's dry runs, PR 8 (dry + EXECUTE) + 1-7, clean
./pr5/run.sh clean       # scratch topics, throttles, failed disk, layout back to START
./pr5/cc.sh base|pr
```

**INTRUSIVE:** S5 pauses `kafka3` (~1 min here), S6 pauses `kafka2` for 20 s behind a 0 replication
quota on one scratch topic, S8 evacuates b1/d3 to d4, FAILS b1/d3 and restores it (restarts `kafka1`).
Executions (S3, S4, S7, S8 R4) change only `lab-pr5-*` replica sets -- but see "lab notes" on the
leadership reorders `topic_configuration` adds.

## The change

All on `topic_configuration?replication_factor=`:
* the offline-replica pre-check no longer rejects a decrease that REMOVES every offline replica;
* a decrease keeps, in order: the online leader, online in-sync, online out-of-sync, offline (base:
  the leader plus the first RF-1 others in list order);
* a proposal that adds no replica is neither throttled nor un-throttled.

Each side executes on its own copy of a topic (`lab-pr5-<x>-base` / `-pr`). `pr5/expect.py`
predicts the retained replica SET under both rules from Kafka's live ISR.

## Results

| # | scenario | PR `be83a9ce` | base `b2bea48e` |
|---|---|---|---|
| 1 | CONTROL healthy RF3->2, RF3->1, RF2->3 plans | both rules agree, 3/3 and 3/3 | identical |
| 2 | CONTROL error paths (no topic, already RF3, RF4 > 3 brokers) | identical messages (all HTTP 500) | identical |
| 3 | REMOVAL-ONLY execution, `replication_throttle=10 MB/s`, operator's 3 MB/s broker rate planted | `Skip setting a rebalance throttle, because none of the proposals adds a replica to a broker.`; **0** config RPCs; idle in **6 s**; operator's 3 MB/s **intact** | sets 10 MB/s on brokers 1-3 + topic lists, then **deletes the operator's 3 MB/s**; 39 describeConfigs + 14 incrementalAlterConfigs; idle in **122 s** |
| 4 | MIXED batch: `mix` 3->2 + `inc` 2->3 (~30 MB copy), 2 MB/s | only `lab-pr5-inc-pr` ever carries `throttled.replicas`; idle 102 s | **8 topics** throttled -- the removal-only `mix`, reorder-only `hot`, `lab-pr5-ctl`, ...; idle 206 s |
| 5 | DEAD broker (`kafka3` paused) | single-topic decrease: rejected (`big-0 has offline replicas on brokers [3], which would not be removed ...`); wide body without internal topics: rejected at **`__consumer_offsets-1`**; wide body WITH `__consumer_offsets`: **200, 36 removals, all by the PR rule** (8 where the rules differ) | everything rejected: `big-0 has offline replicas on brokers [3]` |
| 6 | LAGGING follower (b2, ISR [1,3], 25 MB behind), dry run | drops **b2, the laggard**, keeps [3,1] | keeps {1,2} -- **drops in-sync b3, keeps the laggard** (and the leadership goals then put b2 first) |
| 7 | ... EXECUTED with `replication_throttle=1 MB/s` over an operator's 0 quota | `Skip setting a rebalance throttle`; done in **10 s**; operator's 0 quota intact | overwrote the 0 quota with 1 MB/s, waited for the laggard to catch up (**145 s**), then deleted the rates |
| 8 | FAILED log dir b1/d3 (3 scratch replicas on it) | R0 no topic -> `There is no topic ... matching`; R1 (`off`->2) and R2 (+`off2`->3) rejected, naming `lab-pr5-off2-0` and pointing at `fix_offline_replicas`; **R3 (`off`->2, `off2`->1) planned; R4 EXECUTED in 10 s, no throttle**, then `fix_offline_replicas` -> `Cluster has no offline replica` | R0-R3 all rejected: `lab-pr5-off-0 has offline replicas on brokers [1]` |

## Verdict: PASS, with one usability limit

Every behaviour the PR claims shows up live and is absent on the base: the removal order (S6, S8),
the offline pre-check (S5, S8), and the no-throttle path that also stops the base from deleting an
operator's rate (S3, S7). The S8 execution recovered a broken-disk cluster in 10 s, end to end.

* **The pre-check is still CLUSTER-WIDE (S5).** It scans every topic, so with a dead broker a
  decrease passes only if the request also decreases every other topic with a replica on that
  broker -- `__consumer_offsets` included. The single-topic case in the PR's own description does not
  pass on a cluster where anything else has a replica on the dead broker. Either restrict the scan to
  the requested topics (a partition outside the request is not changed by it) or say in the docs that
  the request must cover every affected topic.
* **Check the offline count per partition in `kafka_cluster_state`.** With RF 3 and two offline replicas,
  decreasing RF to 2 leaves one offline and the request fails. A partition with no online replicas
  anywhere in the cluster blocks every decrease on this build, even if it belongs to an internal topic.
  The check runs before goal selection, so changing goals cannot bypass it.
* Nits: the removal-only path logs `Removing replica movement throttles from brokers in the cluster:
  []`; every user error here is an HTTP 500 `IllegalStateException` (pre-existing, both builds).

## Lab notes

* `topic_configuration` runs the default goals: on a healthy cluster an RF change also proposes (and
  executes) zero-data leadership reorders of UNRELATED topics (`hot-1`, `hot-4`, ... here) whenever the
  leader goals are violated. Pre-existing, both builds; it differs run to run with the model.
* A failed log dir restored with replicas removed from it meanwhile comes back with
  `<tp>.<uuid>-stray` directories that Kafka 3.7.2 never deletes; `reset_lab` now removes
  `lab-pr*-stray` ones and `baseline_report` checks for them.
* Pausing `kafka3` makes CC report it `broker_dead` (`kafka_cluster_state`) within a minute; the whole
  dead-broker scenario took ~45 s per side.
