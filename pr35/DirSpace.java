import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;

/**
 * What PR #35's DiskCapacityTracker sees for each log dir: describeLogDirs' totalBytes / usableBytes (KIP-827) and the sum of
 * the replica sizes (current + future), and the "used" the tracker derives from them = max(replicas, total - usable).
 *
 *   java -cp '<cc>/cruise-control/build/dependant-libs/*' pr35/DirSpace.java <bootstrap> [broker ...]
 */
public class DirSpace {
  public static void main(String[] args) throws Exception {
    Properties props = new Properties();
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
    List<Integer> brokers = args.length > 1
        ? java.util.Arrays.stream(args, 1, args.length).map(Integer::parseInt).toList() : List.of(1, 2, 3);
    try (Admin admin = Admin.create(props)) {
      Map<Integer, Map<String, LogDirDescription>> all = admin.describeLogDirs(brokers).allDescriptions().get();
      System.out.printf("%-3s %-18s %10s %10s %10s %10s %8s%n", "b", "logdir", "total MB", "usable MB", "tot-use MB", "replicas MB", "n");
      for (int b : new java.util.TreeSet<>(all.keySet())) {
        for (Map.Entry<String, LogDirDescription> e : new TreeMap<>(all.get(b)).entrySet()) {
          LogDirDescription d = e.getValue();
          long rep = 0;
          for (ReplicaInfo r : d.replicaInfos().values()) {
            rep += r.size();
          }
          long tot = d.totalBytes().orElse(-1);
          long use = d.usableBytes().orElse(-1);
          System.out.printf("%-3d %-18s %10d %10d %10d %10d %8d%s%n", b, e.getKey(), tot >> 20, use >> 20,
                            tot >= 0 && use >= 0 ? (tot - use) >> 20 : -1, rep >> 20, d.replicaInfos().size(),
                            d.error() != null ? "  ERROR " + d.error() : "");
        }
      }
    }
  }
}
