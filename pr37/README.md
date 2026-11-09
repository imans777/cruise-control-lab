# PR #37: MinTopicLeadersPerBrokerGoal holds topics a request cannot move (BUGS-TO-FIX feature 3)

Builds: `base` = main `f63d19c3` (`builds/cc-pr35-base`), `pr` = `builds/cc-f3` (`c5c3bc90` since 2026-11-04; was `d3ff99fc`), `pin` = the same with
`TopicPatternBrokerSetMappingPolicy` pinning `lab-pr37-z` to brokers 2,3 (only meaningful on experiment-all, which has #34:
`./experiment-all/run.sh 64`). Overlay = the lab's pr1 overlay + the remote cluster's min-leaders config:
`topics.with.min.leaders.per.broker=.*`, `min.topic.leaders.per.broker=0`, no config exclusion, and the goal added to `goals`.
Every scenario is a dry run. `./pr37/run.sh prep` creates the scratch topics (y: 3 leaders on broker 1; x: RF1 [2],[3],[1];
z: [1,2],[1,3],[2,1]; w: RF1 [1],[1],[1], added 2026-11-04); `./pr37/run.sh delete` removes them.

## Results, 2026-11-03

| # | request | base `f63d19c3` | pr | experiment-all `df2570c3` |
|---|---|---|---|---|
| 1 | `rebalance&excluded_topics=lab-pr37-y` | 500 "Topics that must have a minimum number of leaders per broker cannot be excluded" | 200, 6 proposals, none on y; VIOLATED | same as pr |
| 2 | `topic_configuration` x 1 -> 2 | 500 "Cannot make broker 1 have at least 1 leaders from topic __consumer_offsets" | 200, x's 3 new replicas; VIOLATED | same as pr |
| 3 | plain `rebalance` (control) | -- | 200, FIXED: y gets a leader on 2 and 3 | -- |
| 4 | pinned z under `.*` (pin cell) | -- | -- | before (`218dc09f`): BrokerSetAwareGoal NO-ACTION, z stays on broker 1, WARN "mapped to a broker set but are excluded"; after: z only on 2,3, both goals FIXED, no WARN |

Logs: `runs/ab1-*.log`, `runs/ab2-*.log`, `../experiment-all/runs/62-*.log` .. `64-*.log`.

## 2026-11-04: destination brokers held, and nothing held makes the goal VIOLATED (`d3ff99fc` -> `c5c3bc90`)

Two things found on a production cluster and in this lab:

- **`destination_broker_ids` failed the request** (production, experiment-all df2570c3, 2026-11-03: 500 "Cannot make broker <id>
  have at least 5 leaders from topic <topic>"). A broker outside the list may get leadership (its followers promoted) but no
  replica, and when promotion was not enough the goal threw. Same on main.
- **Scenarios 1 and 2 reported VIOLATED** although the request did all it could: in 2 the goal satisfied x (leaders 2, 3, 1);
  the VIOLATED came only from untouched topics (`__consumer_offsets`, w, y, z), in 1 only from the excluded y. The expectation: "an
  excluded topic should not get VIOLATED"; the RF change should be satisfied.

Fix (folded into the PR commit): a broker outside the requested destinations is brought to the minimum by promotions only, then
held; held topics and held brokers no longer set `optimize()` to false -- one INFO line lists what stays below the minimum
(like RackAwareGoal, which does not check excluded topics). `actionAcceptance` unchanged, so nothing held is made worse.

| # | request | `d3ff99fc` | `c5c3bc90` (pr cell) |
|---|---|---|---|
| 1 | `excluded_topics=lab-pr37-y` | 200, VIOLATED | 200, **FIXED**; logged: y=[2, 3] |
| 2 | RF change x 1 -> 2 | 200, VIOLATED | 200, **NO-ACTION**, x's 3 new replicas; logged: offsets=[1, 3], w=[2, 3], y=[2, 3], z=[3] |
| 3 | plain rebalance | 200, FIXED, 7 proposals | same |
| 5 | `destination_broker_ids=2` | 500 "Cannot make broker 1 ... __consumer_offsets" | 200, **FIXED**, 5 proposals (w-0 to 2, promotions); logged: offsets=[1], w=[3] |
| 6 | `destination_broker_ids=1` | 500 "Cannot make broker 2 ... lab-pr37-w" | 200, **FIXED**, promotions only; logged: w=[2, 3] |
| 7 | `destination_broker_ids=1,2,3` | 200, FIXED | same |

Unit tests: `MinTopicLeadersPerBrokerGoalTest` 5 (two new for destinations; 4 of 5 fail on `d3ff99fc`), `ExcludedTopicsTest`,
`ReplicationFactorChangeTest`, `ExcludedBrokersFor{Leadership,ReplicaMove}Test`, `DeterministicClusterTest`: 402 pass, checkstyle
clean. Logs: `runs/pr-1104-*.log` (d3ff99fc), `runs/pr-c5c3bc90-*.log`.
