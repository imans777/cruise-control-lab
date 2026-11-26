# Demoting a disk whose leaders have lagging followers

Build: experiment-all `0f8bfdd8` (`./prdemote/cc.sh ea` = `builds/cc-ea-lab`). Driver: `./prdemote/run.sh` (menu).
Built and dry-run 2026-11-04.

## The question

Demote one disk (`demote_broker?brokerid_and_logdirs=1-/var/lib/kafka/d3`) whose leaders are under pressure. Some of
their followers have fallen out of the ISR. Does Cruise Control move the leaders it can and leave the rest, or fail?

## The scenario (item 1)

`lab-prdemote-urp`, RF 3, every b1 replica on b1:d3:

| p | case | replicas | ISR |
| --- | --- | --- | --- |
| 0 | (1) leader, 2 followers in ISR | [1,2,3] | {1,2,3} |
| 1 | (2) leader, 1 follower in ISR, the in-sync one NEXT in the list | [1,2,3] | {1,2} |
| 2 | (2b) leader, 1 follower in ISR, the in-sync one LAST in the list | [1,3,2] | {1,2} |
| 3 | (3) leader, no follower in ISR | [1,2,3] | {1} |
| 4 | (4) follower (leader 2) | [2,1,3] | {1,2,3} |

Lag on demand: `follower.replication.throttled.rate=0` on brokers 2 and 3, and the topic's follower throttled-replica
list names only the replicas that must lag (`1:3,2:3,3:3,3:2`). Each broker is paused for 20 s in turn, so it drops out
of every ISR. The unlisted replicas catch up and the listed ones cannot. Measured after the build: the lagging replicas
stayed at 3.3-9.0 MB against 14.4-14.7 MB on the leader, flat over 30 s.

A zero quota only blocks while the broker's follower quota sensor reads above 0. This is reasoned from Kafka's
`Sensor.checkQuotas` (0 <= 0 is "acceptable"), not measured. So `lab-prdemote-pace` (b1-led, followers on 3 and 2,
listed only after they rejoined) and the `cclab-prdemote-trickle` container (20 KB/s) keep in-sync throttled bytes
flowing on both brokers. A listed follower with zero fetch lag can continue fetching even after the quota is exceeded.

## Dry runs (items 3-6), all HTTP 200, status FIXED, pr18/expect.py PASS

| case | default | skip_urp_demotion=false | exclude_follower_demotion=false |
| --- | --- | --- | --- |
| (1) | leader 1 -> 2 | leader 1 -> 2 | leader 1 -> 2 |
| (2) | left alone (URP) | leader 1 -> 2 (in ISR) | left alone (URP) |
| (2b) | left alone (URP) | leader 1 -> **3, NOT in ISR** | left alone (URP) |
| (3) | left alone (URP) | leader 1 -> **2, NOT in ISR** | left alone (URP) |
| (4) | untouched | untouched | reordered [2,1,3] -> [2,3,1], leader stays 2 |

Also on b1:d3: `lab-pr37-y-1` (RF2, ISR {1,3}) is demoted to 3 in every run. The RF1 partitions and the followers that
are already last are left alone.

* **The default never errors and never demotes an under-replicated partition**, whether or not it has an in-sync
  follower. Case (2) is skipped too.
* **`skip_urp_demotion=false` ignores the ISR.** It moves the demoted replica to the end and elects whichever replica
  is now first. That is right for (2), wrong for (2b), and wrong for (3), which should be left alone. The plan still says
  FIXED.
* What an EXECUTION of the `false` plan does with the two refused elections is items 7/8, not run here (an
  operator's scenario: its executions are run by hand). From the code: Kafka answers `PREFERRED_LEADER_NOT_AVAILABLE`, CC logs it at
  DEBUG, re-submits, and marks the task dead after `leader.movement.timeout.ms` (default 3 min).

## Why (2b) fails: Kafka's preferred election has no fallback (measured 2026-11-04, by hand, p2 only)

For p2 (ISR {1,2}, b3 lagging) the replicas were reordered with a zero-data reassignment, then
`kafka-leader-election --election-type PREFERRED` was run:

* `[3,2,1]` (CC's `skip_urp_demotion=false` plan): `PreferredLeaderNotAvailableException`. The leader stays b1. Kafka
  does NOT fall back to the next in-sync replica (b2). That fallback happens only when the leader itself fails.
* `[2,3,1]` (the in-sync follower first): succeeds at once, and the leader is b2.
* Put back to `[1,3,2]`, leader b1; `snap.py diff` reports 0 changes.

With CC's plan the reorder is still applied, so Kafka's auto leader rebalance gives b3 the leadership once b3 rejoins
the ISR. Until then b1, the disk being relieved, keeps leading.

Side note: b3's three lagging replicas each gained exactly 1.0 MB in the ~15 min after the build (b2's did not). That
is one leaked fetch (`replica.fetch.max.bytes`) at a moment broker 3's quota sensor read 0. The lag decays slowly, so
rebuild (items 11 then 1) if b3 gets close to its leaders.

## The fix: fork PR #18 `d224ce5f` (cell `pr18isr`, `CELL=pr18isr ./prdemote/run.sh N`), 2026-11-04

A demotion moves the leadership only to a replica Kafka can elect: in sync, online, not demoted, on an alive broker
not excluded for leadership. That replica is swapped to the front; a partition without one is left alone. Upstream
as cruise-control-for-kafka#2489. Dry runs on the same scenario, all HTTP 200 FIXED, `expect.py --isr` PASS:

| case | default | skip_urp_demotion=false |
| --- | --- | --- |
| (1) | leader 1 -> 2 | leader 1 -> 2 |
| (2) | left alone (URP) | [1,2,3] -> [2,3,1], leader 2 (in ISR) |
| (2b) | left alone (URP) | [1,3,2] -> **[2,3,1], leader 2 (in ISR)**; was the lagging 3 |
| (3) | left alone (URP) | **left alone**: "Skipped demotion of partition ... none of its other replicas can take over" |
| (4) | untouched | untouched |

The default still skips every URP, so the UI (which sends no `skip_urp_demotion`) gets the old result.

## Cleaning up

Item 10 undoes a demotion: zero-data reorder back to the post-build snapshot, then elect. Item 11 removes everything:
both topics, the trickle container, and the broker quotas.
