<!-- DRAFT -- not filed. Target: cruise-control-for-kafka/cruise-control. Title below. -->

# Broker-level REPLICATION_BYTES_IN_RATE / REPLICATION_BYTES_OUT_RATE are always 0

Hi

While testing a change that reads the broker-level replication metrics, I noticed that Cruise Control's `REPLICATION_BYTES_IN_RATE` and `REPLICATION_BYTES_OUT_RATE` in the broker metric samples are always 0, on every broker, even though the brokers report them fine. On a 3-broker cluster (Kafka 3.7.2, `CruiseControlMetricsReporter`), the reporter sent 550 to 3300 KB/s of `ReplicationBytesInPerSec` per broker into `__CruiseControlMetrics`, and the broker samples read 0.0 every time.

The cause is in `BrokerLoad#prepareBrokerMetrics`. For every type in `HolderUtils.METRIC_TYPES_TO_SUM`, it overwrites the broker-level `ALL_TOPIC_*` value with the sum of the matching topic-level values. This includes `TOPIC_REPLICATION_BYTES_IN` -> `ALL_TOPIC_REPLICATION_BYTES_IN` and `TOPIC_REPLICATION_BYTES_OUT` -> `ALL_TOPIC_REPLICATION_BYTES_OUT`. But Kafka never reports `ReplicationBytesInPerSec` / `ReplicationBytesOutPerSec` per topic: `BrokerTopicMetrics` only registers them for all topics (`if (name.isEmpty())`, still the case in kafka-storage 4.3.1). In 60 seconds of `__CruiseControlMetrics` I counted 0 `TOPIC_REPLICATION_BYTES_IN/OUT` records, against 18 of each `ALL_TOPIC_REPLICATION_BYTES_IN/OUT`. So the sum is always 0, and it replaces the correct broker-level value.

This matters in three places that I know of:

1- The static CPU model, which is the default. `SamplingUtils#estimateLeaderCpuUtil` runs after `prepareBrokerMetrics`. It gives the leaders of a broker a share of the broker's measured CPU: `0.7 * bytes in + 0.15 * bytes out` over the same plus `0.15 * follower bytes in`. It uses `ALL_TOPIC_REPLICATION_BYTES_IN` as the broker's follower bytes in, and `ALL_TOPIC_REPLICATION_BYTES_OUT` as part of its bytes out. Both are 0, so the leaders get all of the broker's CPU, and the CPU that `ModelUtils#getFollowerCpuUtilFromLeaderLoad` then charges the followers comes on top. I measured it on the same cluster, the same layout and load a few minutes apart, with and without the sum, comparing `/load`'s `CpuPct` and the leader CPU from `/partition_load` against the `BROKER_CPU_UTIL` the brokers reported:

   | | leaders' CPU / measured CPU | model's broker CPU / measured CPU |
   |---|---|---|
   | as is (replication rates = 0) | 0.98 | 1.10 |
   | broker-level replication rates kept | 0.80 | 0.89 |

   So every replica's CPU is inflated by about 1.23x here (RF=2, 3 consumer groups per topic). From the same formula, it is about 1.5x to 1.7x for RF=3 with one to three consumer groups, because follower traffic is then twice the leader traffic. `CpuCapacityGoal` therefore sees brokers busier than they are and reaches `cpu.capacity.threshold` early, and leadership moves look like they free more CPU than they do. Note that with the rates kept, the model reads *below* the measured CPU. The follower charge does not match the share the leaders give up, so this needs more than removing the sum.

2- `SlowBrokerFinder`, if enabled, normalizes log flush time by `LEADER_BYTES_IN + REPLICATION_BYTES_IN_RATE`. Without the replication part, brokers that mostly host followers look slower per byte than they are (I did not test this one).

3- Anything new that reads the broker-level replication rates gets 0 without noticing it, because unit tests mock the broker samples and don't go through `BrokerLoad`. We hit this with a throttle adjuster, which waited forever for replication traffic to show up.

Removing the two `TOPIC_REPLICATION_*` entries from `METRIC_TYPES_TO_SUM` keeps the value the broker reported. I tried it, and the broker samples then carried the same values as the reporter. A safer version would only replace a broker-level value when at least one topic actually reported the topic-level metric.

Thanks
