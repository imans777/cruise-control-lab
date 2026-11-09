import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.common.TopicPartition;

/**
 * Samples the bytes Kafka reports in one log dir of one broker (describeLogDirs: current + future replicas), every 500 ms,
 * until the stop file exists. Prints the peak and every change of the replica set in that dir.
 *
 *   java -cp '<cc>/cruise-control/build/dependant-libs/*' pr20/LogdirWatch.java <bootstrap> <broker> <logdir> <stop-file>
 */
public class LogdirWatch {
  public static void main(String[] args) throws Exception {
    Properties props = new Properties();
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
    int broker = Integer.parseInt(args[1]);
    String logdir = args[2];
    java.io.File stop = new java.io.File(args[3]);
    long peak = 0;
    String peakAt = "";
    String lastReplicas = "";
    long start = System.currentTimeMillis();
    try (Admin admin = Admin.create(props)) {
      while (!stop.exists()) {
        Map<String, LogDirDescription> dirs = admin.describeLogDirs(List.of(broker)).allDescriptions().get().get(broker);
        LogDirDescription d = dirs.get(logdir);
        long bytes = 0;
        StringBuilder replicas = new StringBuilder();
        java.util.TreeMap<TopicPartition, ReplicaInfo> sorted = new java.util.TreeMap<>(java.util.Comparator.comparing(TopicPartition::toString));
        sorted.putAll(d.replicaInfos());
        for (Map.Entry<TopicPartition, ReplicaInfo> e : sorted.entrySet()) {
          bytes += e.getValue().size();
          if (!e.getKey().topic().startsWith("__") && !e.getKey().topic().startsWith("lab-")) {
            replicas.append(e.getKey()).append(e.getValue().isFuture() ? "(future)" : "").append(' ');
          }
        }
        String t = String.format("%6.1fs", (System.currentTimeMillis() - start) / 1000.0);
        if (bytes > peak) {
          peak = bytes;
          peakAt = t;
        }
        if (!replicas.toString().equals(lastReplicas)) {
          System.out.printf("%s %6d MB  %s%n", t, bytes >> 20, replicas);
          lastReplicas = replicas.toString();
        }
        Thread.sleep(500);
      }
    }
    System.out.printf("PEAK %d MB at %s%n", peak >> 20, peakAt);
  }
}
