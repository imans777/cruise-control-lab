import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.executor.ExecutionProposal;
import com.linkedin.kafka.cruisecontrol.executor.ExecutionTask;
import com.linkedin.kafka.cruisecontrol.model.ReplicaPlacementInfo;
import java.io.FileInputStream;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeReplicaLogDirsResult.ReplicaLogDirInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionReplica;

/**
 * Calls the build's own ExecutorAdminUtils.setLogdirsOfReplicasToAdd (package private, hence by reflection) with a proposal
 * whose "replica to add" ALREADY EXISTS on its destination broker -- the stale-plan case -- and reports whether Kafka started
 * a log-dir move for it. Any move it starts is cancelled at once (alterReplicaLogDirs back to the current dir).
 *
 *   java -cp '<cc>/cruise-control/build/libs/*:<cc>/cruise-control/build/dependant-libs/*' pr20/GuardCheck.java \
 *        <bootstrap> <cc properties> <topic> <partition> <broker> <dir to request>
 */
public class GuardCheck {
  public static void main(String[] args) throws Exception {
    Properties props = new Properties();
    try (FileInputStream in = new FileInputStream(args[1])) {
      props.load(in);
    }
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
    KafkaCruiseControlConfig config = new KafkaCruiseControlConfig(props);
    TopicPartition tp = new TopicPartition(args[2], Integer.parseInt(args[3]));
    int broker = Integer.parseInt(args[4]);
    String dir = args[5];
    TopicPartitionReplica replica = new TopicPartitionReplica(tp.topic(), tp.partition(), broker);
    Properties adminProps = new Properties();
    adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
    try (Admin admin = Admin.create(adminProps)) {
      ReplicaLogDirInfo before = admin.describeReplicaLogDirs(Set.of(replica)).all().get().get(replica);
      System.out.printf("  before: %s is in %s (future: %s)%n", replica, before.getCurrentReplicaLogDir(), before.getFutureReplicaLogDir());
      // A proposal that "adds" the replica to the broker that already hosts it, planned in another dir: the plan is older than
      // the cluster (e.g. the partition was reassigned by hand after the proposals were generated).
      ExecutionProposal proposal = new ExecutionProposal(tp, 0, new ReplicaPlacementInfo(-1), List.of(new ReplicaPlacementInfo(-1)),
                                                         List.of(new ReplicaPlacementInfo(broker, dir)));
      ExecutionTask task = new ExecutionTask(0L, proposal, ExecutionTask.TaskType.INTER_BROKER_REPLICA_ACTION, 60000L);
      Class<?> utils = Class.forName("com.linkedin.kafka.cruisecontrol.executor.ExecutorAdminUtils");
      Method set = null;
      for (Method m : utils.getDeclaredMethods()) {
        if (m.getName().equals("setLogdirsOfReplicasToAdd")) {
          set = m;
        }
      }
      set.setAccessible(true);
      Object recorded = set.invoke(null, List.of(task), admin, config);
      System.out.printf("  setLogdirsOfReplicasToAdd returned: %s%n", recorded == null ? "(void)" : recorded);
      Thread.sleep(1500);
      ReplicaLogDirInfo after = admin.describeReplicaLogDirs(Set.of(replica)).all().get().get(replica);
      boolean moveStarted = dir.equals(after.getFutureReplicaLogDir()) || dir.equals(after.getCurrentReplicaLogDir());
      System.out.printf("  after:  %s is in %s (future: %s) -> %s%n", replica, after.getCurrentReplicaLogDir(),
                        after.getFutureReplicaLogDir(), moveStarted ? "AN UNTRACKED LOG-DIR MOVE STARTED" : "no log-dir move");
      if (moveStarted) {
        // Undo: back to the original dir (cancels a move in flight, or moves a finished one back).
        admin.alterReplicaLogDirs(Map.of(replica, before.getCurrentReplicaLogDir())).all().get();
        System.out.printf("  undone: requested %s back in %s%n", replica, before.getCurrentReplicaLogDir());
      }
    }
  }
}
