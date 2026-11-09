/*
 * Reassign a partition with the NEW replica's log dir chosen BEFORE it exists -- what PR #20's executor
 * does (ExecutorAdminUtils.setLogdirsOfReplicasToAdd: alterReplicaLogDirs for the replicas-to-add,
 * then alterPartitionReassignments). Run it by hand to see what Kafka 3.7.2 KRaft JBOD does with a
 * pre-recorded dir, with no Cruise Control involved.
 *
 *   java -cp '$BUILDS_DIR/cc-pr20/cruise-control/build/dependant-libs/*' pr20/PreDir.java \
 *        <bootstrap> <topic> <partition> <replicas e.g. 1,3> [<broker>:<dir> ...]
 *
 * Prints each alterReplicaLogDirs future's outcome (ReplicaNotAvailableException is the expected answer
 * for a replica that does not exist yet -- the broker records the dir as "preferred"), then waits until
 * the reassignment is done and prints the dir the replica actually landed in.
 */
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewPartitionReassignment;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionReplica;

public class PreDir {
  public static void main(String[] a) throws Exception {
    Properties p = new Properties();
    p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, a[0]);
    TopicPartition tp = new TopicPartition(a[1], Integer.parseInt(a[2]));
    List<Integer> reps = new ArrayList<>();
    for (String s : a[3].split(",")) {
      reps.add(Integer.parseInt(s));
    }
    Map<TopicPartitionReplica, String> dirs = new HashMap<>();
    for (int i = 4; i < a.length; i++) {
      String[] bd = a[i].split(":", 2);
      dirs.put(new TopicPartitionReplica(tp.topic(), tp.partition(), Integer.parseInt(bd[0])), bd[1]);
    }
    try (Admin admin = Admin.create(p)) {
      long t0 = System.currentTimeMillis();
      if (!dirs.isEmpty()) {
        admin.alterReplicaLogDirs(dirs).values().forEach((r, f) -> {
          try {
            f.get();
            System.out.println("  alterReplicaLogDirs " + r + " -> " + dirs.get(r) + ": OK");
          } catch (Exception e) {
            System.out.println("  alterReplicaLogDirs " + r + " -> " + dirs.get(r) + ": " + e.getCause().getClass().getSimpleName());
          }
        });
      }
      admin.alterPartitionReassignments(Map.of(tp, Optional.of(new NewPartitionReassignment(reps)))).all().get();
      System.out.println("  alterPartitionReassignments " + tp + " -> " + reps + " sent " + (System.currentTimeMillis() - t0) + " ms after the first call");
      while (!admin.listPartitionReassignments().reassignments().get().isEmpty()) {
        Thread.sleep(500);
      }
      Map<Integer, String> where = new HashMap<>();
      admin.describeLogDirs(reps).allDescriptions().get().forEach((b, m) -> m.forEach((dir, d) -> {
        if (d.replicaInfos().containsKey(tp)) {
          where.put(b, dir + (d.replicaInfos().get(tp).isFuture() ? " (future)" : ""));
        }
      }));
      System.out.println("  done in " + (System.currentTimeMillis() - t0) + " ms; " + tp + " now on " + where);
    }
  }
}
