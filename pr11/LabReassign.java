/*
 * Kafka's own view of a reassignment, once a second, from the HOST -- for PR #11's
 * "one replica per partition at a time".
 *
 *   java -cp '$BUILDS_DIR/cc-pr11/cruise-control/build/dependant-libs/*' pr11/LabReassign.java \
 *        <bootstrap> <topic-regex> <interval-ms> [seconds]
 *
 * One JSON line per tick:
 *   {"t": <epoch ms>, "p": {"lab-pr11-a-0": {"r": [1,2], "add": [2], "rm": [], "isr": [1], "l": 1}, ...}}
 *
 * Why a host-side poller: `kafka-reassign-partitions --list` + `kafka-topics --describe` through
 * docker exec start two JVMs INSIDE a broker container capped at 1 CPU -- the very container whose
 * replication is being timed -- and cap the cadence at ~4-5 s. Admin.listPartitionReassignments
 * gives addingReplicas directly, which is the one number the PR is about: max |adding| per partition.
 */
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.PartitionReassignment;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

public class LabReassign {
  public static void main(String[] args) throws Exception {
    Properties p = new Properties();
    p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
    p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
    p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "8000");
    Pattern topics = Pattern.compile(args[1]);
    long interval = Long.parseLong(args[2]);
    long end = args.length > 3 ? System.currentTimeMillis() + 1000L * Long.parseLong(args[3]) : Long.MAX_VALUE;
    try (Admin admin = Admin.create(p)) {
      while (System.currentTimeMillis() < end) {
        long t0 = System.currentTimeMillis();
        try {
          Set<String> names = admin.listTopics().names().get().stream()
              .filter(n -> topics.matcher(n).matches()).collect(Collectors.toSet());
          Map<TopicPartition, PartitionReassignment> ra = admin.listPartitionReassignments().reassignments().get();
          Map<String, TopicDescription> desc = names.isEmpty() ? Map.of() : admin.describeTopics(names).allTopicNames().get();
          Map<String, String> out = new TreeMap<>();
          for (TopicDescription d : desc.values()) {
            for (TopicPartitionInfo i : d.partitions()) {
              TopicPartition tp = new TopicPartition(d.name(), i.partition());
              PartitionReassignment r = ra.get(tp);
              out.put(tp.toString(), String.format("{\"r\": %s, \"add\": %s, \"rm\": %s, \"isr\": %s, \"l\": %d}",
                  ids(i.replicas().stream().map(n -> n.id()).collect(Collectors.toList())),
                  ids(r == null ? List.of() : r.addingReplicas()), ids(r == null ? List.of() : r.removingReplicas()),
                  ids(i.isr().stream().map(n -> n.id()).collect(Collectors.toList())), i.leader() == null ? -1 : i.leader().id()));
            }
          }
          List<String> parts = new ArrayList<>();
          out.forEach((k, v) -> parts.add("\"" + k + "\": " + v));
          System.out.println("{\"t\": " + t0 + ", \"p\": {" + String.join(", ", parts) + "}}");
        } catch (Exception e) {
          System.out.println("{\"t\": " + t0 + ", \"error\": \"" + e.getClass().getSimpleName() + "\"}");
        }
        System.out.flush();
        long sleep = interval - (System.currentTimeMillis() - t0);
        if (sleep > 0) {
          Thread.sleep(sleep);
        }
      }
    }
  }

  private static String ids(List<Integer> l) {
    return l.toString();
  }
}
