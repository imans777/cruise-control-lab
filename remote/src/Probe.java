import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.config.ConfigResource;

/**
 * Read-only look at the remote cluster (describeCluster, describeLogDirs, describeConfigs), and Cruise Control's capacity
 * file built from the real log-dir sizes (JBOD format: one DISK entry per log dir, in MB).
 *
 *   java Probe <bootstrap> <capacity.json to write> <NW_IN/NW_OUT KB/s>
 */
public class Probe {
  public static void main(String[] args) throws Exception {
    Properties props = new Properties();
    props.put("bootstrap.servers", args[0]);
    props.put("request.timeout.ms", "60000");
    props.put("default.api.timeout.ms", "120000");
    String nwKBps = args[2];
    try (Admin admin = Admin.create(props)) {
      DescribeClusterResult cluster = admin.describeCluster();
      Collection<Node> nodes = cluster.nodes().get();
      System.out.printf("cluster %s, controller %d, %d brokers%n", cluster.clusterId().get(), cluster.controller().get().id(),
                        nodes.size());
      List<Integer> ids = new ArrayList<>();
      List<ConfigResource> resources = new ArrayList<>();
      for (Node n : nodes) {
        ids.add(n.id());
        resources.add(new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(n.id())));
      }
      ids.sort(null);
      Map<ConfigResource, Config> configs = admin.describeConfigs(resources).all().get();
      Map<Integer, Map<String, LogDirDescription>> dirs = admin.describeLogDirs(ids).allDescriptions().get();

      StringBuilder json = new StringBuilder("{\n  \"brokerCapacities\": [\n");
      String first = null;
      for (int id : ids) {
        Config c = configs.get(new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(id)));
        System.out.printf("broker %d  rack=%s  metric.reporters=%s%n", id, value(c, "broker.rack"), value(c, "metric.reporters"));
        StringBuilder disk = new StringBuilder();
        for (Map.Entry<String, LogDirDescription> e : new TreeMap<>(dirs.get(id)).entrySet()) {
          LogDirDescription d = e.getValue();
          long used = 0;
          for (ReplicaInfo r : d.replicaInfos().values()) {
            used += r.size();
          }
          long total = d.totalBytes().orElse(-1);
          System.out.printf("  %-40s total=%s  usable=%s  replicas=%d  replica bytes=%s%s%n", e.getKey(), gb(total),
                            gb(d.usableBytes().orElse(-1)), d.replicaInfos().size(), gb(used),
                            d.error() == null ? "" : "  ERROR " + d.error());
          if (total > 0) {
            disk.append(disk.length() == 0 ? "" : ", ").append(String.format("\"%s\": \"%d\"", e.getKey(), total / (1024 * 1024)));
          }
        }
        String capacity = String.format("{\"DISK\": {%s}, \"CPU\": \"100\", \"NW_IN\": \"%s\", \"NW_OUT\": \"%s\"}", disk, nwKBps,
                                        nwKBps);
        first = first == null ? capacity : first;
        json.append(String.format("    {\"brokerId\": \"%d\", \"capacity\": %s, \"doc\": \"probed log dirs\"},%n", id, capacity));
      }
      json.append(String.format("    {\"brokerId\": \"-1\", \"capacity\": %s, \"doc\": \"default = first broker\"}%n  ]%n}%n",
                                first));
      try (PrintWriter w = new PrintWriter(args[1])) {
        w.print(json);
      }
      System.out.println("wrote " + args[1]);
    }
  }

  private static String value(Config c, String name) {
    return c == null || c.get(name) == null ? "-" : c.get(name).value();
  }

  private static String gb(long bytes) {
    return bytes < 0 ? "?" : String.format("%.1fG", bytes / 1e9);
  }
}
