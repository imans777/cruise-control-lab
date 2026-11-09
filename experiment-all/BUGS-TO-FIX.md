
# Notes

1- check how all these features and scenarios work in kafka 4.2.1. It should all work with 4.2.1.
    **DONE (2026-11-08):** `k421/REPORT.md`. Every scenario behaves as on 3.7.2 (experiment-all 8eac0099); no change needed for 4.2.1.
    Two findings that 3.7.2 shares, with proposals there: F1 a move never finishes when replication_throttle is at or below ~2x the
    partition's write rate; F2 remove_disks needs 5 valid windows after a CC start (#40). Switch the lab with `./kver.sh 4.2.1|3.7.2`.
    **min ISR 2 + ELR (2026-11-09):** `minisr/REPORT.md`. Nothing differs on either version; CC reads min ISR per topic (cached
    12 h). F3 the MinISR brake is blind and F4 upstream's MinISR cancel is random when RF == min ISR (both versions).

2- Do the above check for kafka 2.7.2 but go in faster mode because that's not really important and I just want to check.

## NEW

### Backend

1- intra-broker movement marked as DEAD with intra.broker.concurrent=2 because it couldn't fetch logdir info, maybe increase timeout/retry? I checked that the dead movement might still continue to finish but cruise-control marks it as dead which to an operator is ambigous. The reason might be connection lost from a cc instance to kafka that takes to long to reconnect and cause cc to mark them DEAD, so maybe with more retry/timeout it can track them back. Also check inter-broker to see if that has the same problem.
    **DONE (2026-11-07):** fork PR #2 / upstream #2453, 4th commit `f6794cee` (also in experiment-all `8eac0099`, inside (PR#2)). A logdir
    request without a response no longer kills a movement: it stays in progress and keeps its slot; DEAD only if the broker is down
    (not in the metadata) or answers without an online logdir. A start request without a response is checked and re-sent if needed;
    a stop waits up to 3 checks for the broker. Lab: `./pr2/outage.sh` (2 = the bug, 1 = the fix). Inter-broker: in-flight moves are
    not affected (the metadata is kept during an outage); a submit timeout fails the whole execution and a leader move is dead after
    3 min -- not changed, never seen in the runs.

### UI

## OLD

## Bugs

Here's the list of items that I'm gathering from real environment. After enough items are gathered, I will make a session to resolve them all.

**Status (2026-11-03):** analysis and designs in `BUGS-TO-FIX-DESIGN.md` (with a status table at the top).
- Bug 1 **DONE**: in PR #1 (fork commit `3fa43697`, upstream #2440), refused with an error naming the broker and its offline logdirs; lab `./pr1/run.sh 11`.
- Bug 2 **DONE** (2026-11-07, as #15 gap 6): one field `replicationThrottleAdjuster` (ON / TURNED_OFF / OFF), recorded at the start; the old pair is still read. In experiment-all `0b0b6b84`, (Integration PR#15 -> PR#17); lab `./pr15gaps/run.sh 7`.
- Bug 3 and feature 1: left as designed, not implemented (maintainer: "OK for now").
- Feature 2 **DONE**: fork #39 / upstream #2483 (issue #2482); lab `./pr39/run.sh`. Follow-ups 2a-2d (parameter scope, goals, self-healing) listed under feature 2, not implemented; 2e (restart) **DONE** 2026-11-07 as #15 gap 9, in experiment-all's (Integration PR#39 -> PR#15); lab `./pr15gaps/run.sh 9`, `10`.
- Feature 3 **DONE**: fork #37 / upstream #2480 (issue #2479); with #34 in experiment-all, pinned min-leaders topics stay in their broker set; lab `./pr37/run.sh`.
- Feature 4 **DONE**: fork #38 / upstream #2481 (relates to #2382, as #9); lab `./pr38/run.sh`.

1- If a broker having offline disk is set for rebalance_disk, on dryrun=false, it should error that first resolve those offline disks (fix it or remove from offline log.dirs) before running actual rebalance. Currently it runs, but tasks will be marked as dead because kafka errors on `describeLogDirs`.

2- Why in saved execution state file, there are two similar fields:
    "replicationThrottleAdjustmentDisabled": false,
    "replicationThrottleAdjusted": true
If they're redundant, remove one!

3- If cc is restarted and a recovery execution should be made, but mistakenly the resume config is false, is it possible to set it to true and restart again so the recovery takes effect? Is it a good design to do this?

## UI Bugs (New)

1- admin demote actions don't support skip_urp_demotion or exclude_follower_demotion flags

2- when in brokers of partition load, a button at the end of each disk which takes us to (demote/remove)?

## UI Bugs (Done)

**DONE:** 1-11 (2026-11-03), 12-15 (2026-11-04) and 16-17 (2026-11-07, from NEW) in the glass UI, `experiment-all-glass` `11406da` (fork PR imans777/cruise-control-ui#3). Screenshots of the item-1 summary: `ui-screenshots/`.
With 12-15, from the review on :9095: Partition Load shows the logdirs inside the Leader / Followers cells, table headers are readable (no more "FollowerNwInRate"), and the queued disk rebalance has its own option group. Later reviews: the leadership tile counts reordered replicas, Fix buttons on the Cluster Load summary, the Targets table folds, Remove Disks and a partial disk rebalance show only their brokers' load difference, no Movement Type column, Partition Load sorts with a segmented control.

1- Show a summary of limit-passed items in the broker load page, so we know what are wrong in a glance.

2- The filter on broker doesn't work as we type, it works only after the broker id is typed completely. This should be as we type, like topic name.

3- show pending movements above completed in the execution tab when there's an ongoing execution.

4- the active panel is not highlighted.

5- in partition load, instead of "Resource", write sort by resource, so it's more obvious what that field means.

6- in anomaly rates, it has two columns: meanTimeBetweenAnomaliesMs and Mean Time Between Anomalies, how do they differ and are they both needed? the first column is written all words together so it's hard to read.

7- in disks proposal, the broker list goes behind inter broker replica movements section!

8- when we type a broker or topic name in the filter, it should highlight that broker in the list of replicas, etc. so it has better visibility.

9- I don't think the floating tab should be the header, it should be the panel that we're using. for example in a table, the header should be floating when scrolled below it, or the refresh button should be floating in the execution tab because we may want to keep refreshing. Where there's broker/etc. filtering, that should be floating so it's accessible through long scroll of table. But I'm not sure how it looks.

10- is it possible in partition load page to select some brokers and show all replicas on them in the granularity of disk?

11- the leader movement doesn't seem to be right. although there are leaders moved by looking at the completed movements, but it still shows 0/0. Is it a backend error or frontend?

12- ability to clear selections in exclude/include topics

13- make cpu utilization goal grey. Also if we select a goal and then selected "all" goals, it should add goals after the selected goals, not clearing that out. for example, currently BrokerSetAwareGoal is not selected when selecting "all". If I want that in, I have to manually select all goals. But better approach is I select BrokerSetAwareGoal first, and then select all, so other goals are appended to it. the "none" still unselects all goals even manually selected ones.

14- in topic replication factor change, the included/excluded topic doesn't do anything. If you agree, let's remove them. (I'm not sure why the backend supports this field!)

15- the bugs/features listed in this file that are fixed and added to backend experiment-all branch (read the status section)

16- DEAD movements should not be counted as completed and should have different meaning and color in the execution progress bar.
    Done: completed (green), dead (red), aborted (amber) and in progress in the partition bars, counted from the movement lists (CC's finished count adds all three); the Dead / Aborted flags count those lists (they read keys CC never sends, always 0). The Data bars say "finished" and note the dead movements in it: CC counts their whole size, and `/state` has no size per movement.

17- In filter bar, it is written that rack is also searchable, but in reality it's not!
    Done: a production cluster's racks are numbers, and a number only matched broker ids. A number now also matches a rack equal to it (`<rack>` -> every broker of that rack); the rack cell is marked.

## Features (New PRs for themselves)

1- ability to cancel a specific movement (In the UI by clicking on cross button) be it in progress or pending, because sometimes we know that some partitions have become bottleneck and we want to only cancel them but not cancel the whole execution.

2- Can we make a mirror implementation for PR#20 issue that it just queues the disk rebalance after the normal rebalance is finished? this way the logics, APIs and implementations don't need to change, and there would be just a new field indicating that after current execution, there's also a rebalance disk planned for execution so operator knows that. The proposal can be generated exactly after the the normal rebalance is finished so it's data is fresh and not out-dated. It should be a much simpler PR than #20.
    Follow-ups for PR #39 (`queue_rebalance_disk`), from the 2026-11-03 questions. **Not implemented.**
    - 2a. How the request parameters reach the disk phase today:
        - Same meaning in both phases: `excluded_topics`, `included_topics`, `fast_mode`, `execution_progress_check_interval_ms`, `reason`.
        - Used only by the disk phase: `concurrent_intra_broker_partition_movements`, `log_dir_throttle`, `rebalance_disk_broker_by_broker`. The rebalance has no movements between disks.
        - Used only by the rebalance: `goals` (the disk phase uses `intra.broker.goals`), `skip_hard_goal_check`, `concurrent_partition_movements_per_broker`, `concurrent_leader_movements`, `max_partition_movements_in_cluster`, `replica_movement_strategies`, `kafka_assigner`. `replication_throttle` is passed on, but the disk phase has no movements between brokers for it to throttle. `exclude_recently_demoted_brokers` and `exclude_recently_removed_brokers` are passed on too, but the disk goals never read them.
        - **`destination_broker_ids` is used by both phases, with two different meanings:**
            - In the rebalance, it is where replicas may land. Any broker can give replicas away, leadership can still move to any broker, and a swap needs both brokers in the list.
            - In the disk phase, it is whose disks get balanced. Only those brokers are balanced.
        - Example: brokers 1-4 plus a new broker 5, with `rebalance?destination_broker_ids=5&queue_rebalance_disk=true&dryrun=false`. Replicas move from 1-4 to 5, then the disk phase balances only broker 5's disks. Brokers 1-4 lose replicas from whichever disks held them, and their disks are not balanced.
        - The reverse case is impossible too. You cannot narrow the disk phase without also narrowing where the rebalance may move replicas. For example, leaving out a broker with an offline disk, which bug 1 refuses.
    - 2b. A separate broker scope for the disk phase, e.g. `queued_rebalance_disk_broker_ids`.
        - When it is not given and `destination_broker_ids` is, the disk phase covers the brokers that the rebalance moved replicas into or out of. When neither is given, it covers every broker, as today.
        - A broker with an offline log dir still fails the disk phase, per bug 1's "fail, don't skip". With this parameter it can be left out of the disk phase only.
        - Size S-M: the parameter, the scope computed from the finished execution, docs and tests.
    - 2c. Goals for the disk phase, e.g. `queued_rebalance_disk_goals`, validated as intra-broker goals like `rebalance_disk=true&goals=...`. Today the request's `goals` apply to the rebalance only. Size S.
    - 2d. Self-healing queues a disk rebalance after its own rebalance. Today it never queues one; only `POST rebalance` does.
        - A config, default off, e.g. `self.healing.queue.rebalance.disk`, plus a scope.
        - After a disk failure, the broker with the dead disk is refused by bug 1's check, so the disk phase must leave out brokers with offline log dirs, otherwise the whole phase fails.
        - Check how it overlaps with PR #26's intra-broker self-healing, which may heal the same disks on its own anyway.
        - Size M.
    - 2e. Re-queue the disk phase after a Cruise Control restart (PR #15). **DONE 2026-11-07** (experiment-all `0b0b6b84`, (Integration PR#39 -> PR#15)): the parameters below are persisted with the rebalance; a resumed rebalance queues the disk phase again, and a restart between the two phases starts it.
        - Today a restart reports it as not resumed: an alert, the operation log, and `queuedExecutionNotResumed` in the recovery part of `/state`. The interrupted rebalance is recovered and the disk phase is not.
        - Re-queuing needs every request parameter of 2a persisted with the execution state.
        - Size M.

3- min topic leader per broker doesn't have a good design. For example when trying to change topic replication factor of a topic, it errors that another topic which is not in the list of selected topic doesn't satisfy so it can't run. I believe in replication factor change or in other requests that use exclude/include topics, this should not error and should allow the movement. Another scenario: if a topic is limited to a set of brokers using BrokerSetAwareGoal, does min topic leader goal mistakenly errors because that goal prevents that topic from putting its partition to all brokers?

4- limit movements per disk: no log dir of any broker should start more than one movement at a time, so the side effects of movements on a single disk stay at minimum.
    Notes from the 2026-11-01 analysis:
    - Today CC limits movements only per broker and cluster-wide, and Kafka picks the disk of each new replica (the one with the fewest partitions, not the least busy or emptiest): CC sends only broker ids.
    - Needed: source disk = the disk of the leader's replica (from Kafka's log-dir listing; changes if leadership moves); destination disk = picked by CC (free of movements, enough space) and pinned before the movement starts (Kafka 3.7 supports it, like `log_dirs` in `kafka-reassign-partitions`); the planner starts a movement only when both disks are free, on top of the per-broker limit. Config defaults to off.
    - Limits: one movement alone can still saturate an HDD, since the throttle is per broker, not per disk. On a large production run the destinations weren't crowded (1-2 movements per broker, 12 disks each); the hot spot was the read side (one broker led 11 movements), which the per-broker limit already counts. JBOD in Kafka 3.7 is early access: test destination pinning in the lab first.
    - Estimate: ~150-250 main + ~200 test lines; touches the task planner, which #9 and #11 also change.
