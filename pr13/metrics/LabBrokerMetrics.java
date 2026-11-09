/*
 * What broker-level network metrics does Cruise Control actually receive?
 *
 * PR #13's adjuster decides every throttle from four broker metrics of the CURRENT
 * window -- LEADER_BYTES_IN/OUT and REPLICATION_BYTES_IN/OUT_RATE -- and its additive
 * increase only fires when "replication traffic >= current throttle". None of those
 * values is visible anywhere in Cruise Control's output, so read them at the source:
 * the CruiseControlMetricsReporter's raw records in __CruiseControlMetrics, decoded
 * with Cruise Control's own MetricSerde.
 *
 *   java -cp '<cc dependant-libs>/*' pr13/metrics/LabBrokerMetrics.java <bootstrap> <seconds back>
 *
 * One row per (report time, broker), in KB/s (the unit the adjuster uses: raw bytes/s
 * divided by 1024, as HolderUtils.convertUnit does).
 */
import com.linkedin.kafka.cruisecontrol.metricsreporter.metric.CruiseControlMetric;
import com.linkedin.kafka.cruisecontrol.metricsreporter.metric.MetricSerde;
import com.linkedin.kafka.cruisecontrol.metricsreporter.metric.RawMetricType;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

public class LabBrokerMetrics {
  // How many records of each raw type arrived in the window -- a type with no records
  // is a metric the broker never reports (e.g. a per-topic metric Kafka only defines
  // for all topics).
  private static final Map<RawMetricType, Integer> COUNTS = new TreeMap<>();
  private static final EnumSet<RawMetricType> WANTED = EnumSet.of(
      RawMetricType.BROKER_CPU_UTIL, RawMetricType.ALL_TOPIC_BYTES_IN, RawMetricType.ALL_TOPIC_BYTES_OUT,
      RawMetricType.ALL_TOPIC_REPLICATION_BYTES_IN, RawMetricType.ALL_TOPIC_REPLICATION_BYTES_OUT);

  public static void main(String[] args) throws Exception {
    String bootstrap = args.length > 0 ? args[0] : "localhost:19092";
    long back = args.length > 1 ? Long.parseLong(args[1]) : 120;
    Properties p = new Properties();
    p.put("bootstrap.servers", bootstrap);
    p.put("key.deserializer", ByteArrayDeserializer.class.getName());
    p.put("value.deserializer", ByteArrayDeserializer.class.getName());
    p.put("enable.auto.commit", "false");
    // time -> broker -> type -> KB/s
    Map<Long, Map<Integer, Map<RawMetricType, Double>>> rows = new TreeMap<>();
    try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(p)) {
      List<TopicPartition> tps = new ArrayList<>();
      c.partitionsFor("__CruiseControlMetrics").forEach(pi -> tps.add(new TopicPartition(pi.topic(), pi.partition())));
      c.assign(tps);
      long from = System.currentTimeMillis() - back * 1000;
      Map<TopicPartition, Long> query = new TreeMap<>((a, b) -> Integer.compare(a.partition(), b.partition()));
      tps.forEach(tp -> query.put(tp, from));
      Map<TopicPartition, OffsetAndTimestamp> offs = c.offsetsForTimes(query);
      Map<TopicPartition, Long> ends = c.endOffsets(tps);
      for (TopicPartition tp : tps) {
        OffsetAndTimestamp o = offs.get(tp);
        c.seek(tp, o == null ? ends.get(tp) : o.offset());
      }
      int idle = 0;
      while (idle < 3) {
        var recs = c.poll(Duration.ofMillis(1000));
        if (recs.isEmpty()) {
          idle++;
          continue;
        }
        idle = 0;
        for (ConsumerRecord<byte[], byte[]> r : recs) {
          CruiseControlMetric m = MetricSerde.fromBytes(r.value());
          COUNTS.merge(m.rawMetricType(), 1, Integer::sum);
          if (!WANTED.contains(m.rawMetricType())) {
            continue;
          }
          rows.computeIfAbsent(m.time(), t -> new TreeMap<>()).computeIfAbsent(m.brokerId(), b -> new TreeMap<>())
              .put(m.rawMetricType(), m.rawMetricType() == RawMetricType.BROKER_CPU_UTIL ? m.value() : m.value() / 1024.0);
        }
      }
    }
    if (System.getenv("COUNTS") != null) {
      System.out.println("  raw metric records by type in the window:");
      for (RawMetricType t : RawMetricType.values()) {
        System.out.printf("    %-45s %6d%n", t, COUNTS.getOrDefault(t, 0));
      }
    }
    DateTimeFormatter f = DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());
    System.out.println("  time      broker  bytesIn  bytesOut  replIn  replOut   cpu%   (KB/s; cpu% = BROKER_CPU_UTIL as reported)");
    rows.forEach((t, byBroker) -> byBroker.forEach((b, v) -> System.out.printf("  %s  b%d   %8.1f %8.1f %7.1f %7.1f  %5.2f%n",
        f.format(Instant.ofEpochMilli(t)), b,
        v.getOrDefault(RawMetricType.ALL_TOPIC_BYTES_IN, Double.NaN), v.getOrDefault(RawMetricType.ALL_TOPIC_BYTES_OUT, Double.NaN),
        v.getOrDefault(RawMetricType.ALL_TOPIC_REPLICATION_BYTES_IN, Double.NaN),
        v.getOrDefault(RawMetricType.ALL_TOPIC_REPLICATION_BYTES_OUT, Double.NaN),
        v.getOrDefault(RawMetricType.BROKER_CPU_UTIL, Double.NaN))));
  }
}
