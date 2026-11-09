# PR #13 — draft review notes (from the lab, 2026-10-25)

Head `761497cb`. Every number below is in `pr13/README.md` with the run that produced it.
Not posted anywhere.

1- **The additive increase can never fire on a real cluster, because
`REPLICATION_BYTES_IN_RATE` / `REPLICATION_BYTES_OUT_RATE` are always 0 in the broker
metrics.** `BrokerLoad.prepareBrokerMetrics` overwrites `ALL_TOPIC_REPLICATION_BYTES_IN/OUT`
with the sum of the per-topic values (`HolderUtils.METRIC_TYPES_TO_SUM`), and Kafka only
registers `ReplicationBytesIn/OutPerSec` for all topics (`BrokerTopicMetrics`, `if
(name.isEmpty())`, still true in 4.3.1). On a 3-broker cluster the adjuster read
`RBI=0.0 RBO=0.0` on every broker at every check while the reporter was sending 550–3300
KB/s. So `replicationBytesRate >= currentThrottle` is `0 >= T`, the throttle never moves
towards the headroom, and the "other traffic" estimate leaves out all replication traffic.
The unit tests mock non-zero values, so they pass. Removing the two
`TOPIC_REPLICATION_*` entries from `METRIC_TYPES_TO_SUM` made the inputs real and the
adjuster rescued a stalled move at the second metric check. This is an upstream bug the
PR depends on; it needs fixing in (or before) this PR, and a test that goes through
`BrokerLoad` rather than mocking the broker sample.

2- **The "raise at once to the need" branch returns before the additive branch, so it can
raise less than a normal step.** With the throttle at 500 KB/s and a need of 593 KB/s the
destination's follower throttle and the leader's leader throttle went to 593 KB/s while the
directions that do not gate the copy went up by 10 MB/s. The stall cleared one metric check
later than additive increase alone would have done (6 min by default). Suggest returning
`max(needWithinHeadroom, additiveCandidate)`.

3- **(1 + 0.2) × the write rate does not un-stall a partition that sits at its retention
cap.** Measured: 560, 593, 636 KB/s and 1 MB/s (~2 × W) all left a 500 KB/s partition's
move stalled for 5–14 min; 6 MB/s finished it in seconds. A follower that falls behind the
leader's log start is truncated and starts over, so it needs an achieved rate of more than
~2 × W, and the achieved rate is below the configured one. The description's "a
throttle-induced stall then clears ... at the next metric-based adjustment" did not hold.
A larger default margin, or raising again while a task makes no progress, would cover it.

4- **The MinISR brake fires permanently for RF=1 topics (and any topic with RF ==
minISR).** ISR == minISR there by construction, so the broker is "AtMinISR" forever. The
brake is on by default with the adjuster, runs every adjuster run and is checked before the
metric branch, so the throttle goes to `concurrency.adjuster.min.replication.throttle` and
stays there: one RF=1 topic took a 6 MB/s execution to 1 MB/s in under 3 min (lab cadence)
and stalled it. Suggest ignoring partitions whose replica count is <= minISR.

5- Smaller:
   - when the current throttle is already below the minimum, the brake / over-limit branch is
     a silent no-op (`min(current, max(min, current / 2))`); a DEBUG line would help;
   - every change does alter + verify per broker under the helper's lock, so a check over N
     brokers takes N × the verification time and blocks `setThrottles`/`clearThrottles`
     meanwhile (~10 s per broker on Kafka 3.7.2). Worth batching (cf. #25);
   - the branch conflicts with the fork's `main` in `ReplicationThrottleHelper.java`.

What held: remembered per-broker rates are re-applied every round, nothing was left behind
after any execution or stop, and an execution without `replication_throttle` was never
throttled.
