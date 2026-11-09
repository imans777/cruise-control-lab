/*
 * What does AdminClient.describeReplicaLogDirs() return for a replica whose log
 * dir is OFFLINE?
 *
 * The question decides two things about PR #2 that no amount of reading the PR
 * can settle, because the answer lives in kafka-clients, not in Cruise Control:
 *
 *  1. `ExecutorAdminUtils.getLogdirInfoForExecutionTask` only drops a task from
 *     its map when the per-replica future throws. If instead the future COMPLETES
 *     with a ReplicaLogDirInfo whose currentReplicaLogDir is null, the task stays
 *     in the map -- and `ExecutionUtils.isIntraBrokerReplicaActionDone` then does
 *          logdirInfoByTask.get(task).getCurrentReplicaLogDir().equals(...)
 *     on a null, i.e. an NPE inside the executor's progress loop, BEFORE PR #2's
 *     new stop branch is ever evaluated.
 *  2. PR #2 guards exactly that case in `cancelIntraBrokerReplicaMovements`
 *     ("Skip cancelling task {} because the current logdir of the replica is
 *     unknown"). Whether that guard is reachable, or dead code shadowed by the
 *     NPE above, is the same question.
 *
 * So ask Kafka directly, with no execution and no Cruise Control in the picture.
 *
 *   java -cp <cc dependant-libs>/* LabReplicaDirs <bootstrap> <topic> <partition> <brokerId> [...]
 *
 * Prints, per replica: whether the future completed or threw, and the current /
 * future log dir and offset lag -- with `null` spelled out rather than hidden.
 */
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeReplicaLogDirsResult;
import org.apache.kafka.common.TopicPartitionReplica;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public final class LabReplicaDirs {
  private LabReplicaDirs() {
  }

  public static void main(String[] args) throws Exception {
    if (args.length < 4 || (args.length - 1) % 3 != 0) {
      System.err.println("usage: LabReplicaDirs <bootstrap> <topic> <partition> <brokerId> [<topic> <partition> <brokerId> ...]");
      System.exit(2);
    }
    Properties props = new Properties();
    props.put("bootstrap.servers", args[0]);
    props.put("request.timeout.ms", "20000");

    Set<TopicPartitionReplica> replicas = new HashSet<>();
    List<String> order = new ArrayList<>();
    for (int i = 1; i < args.length; i += 3) {
      TopicPartitionReplica r = new TopicPartitionReplica(args[i], Integer.parseInt(args[i + 1]), Integer.parseInt(args[i + 2]));
      replicas.add(r);
      order.add(r.toString());
    }

    try (Admin admin = Admin.create(props)) {
      DescribeReplicaLogDirsResult result = admin.describeReplicaLogDirs(replicas);
      for (Map.Entry<TopicPartitionReplica, org.apache.kafka.common.KafkaFuture<DescribeReplicaLogDirsResult.ReplicaLogDirInfo>> e
           : result.values().entrySet()) {
        String key = e.getKey().toString();
        try {
          DescribeReplicaLogDirsResult.ReplicaLogDirInfo info = e.getValue().get(20, TimeUnit.SECONDS);
          System.out.printf("%-28s COMPLETED  current=%s (lag %s)  future=%s (lag %s)%n",
                            key,
                            String.valueOf(info.getCurrentReplicaLogDir()),
                            String.valueOf(info.getCurrentReplicaOffsetLag()),
                            String.valueOf(info.getFutureReplicaLogDir()),
                            String.valueOf(info.getFutureReplicaOffsetLag()));
        } catch (Exception ex) {
          System.out.printf("%-28s THREW      %s: %s%n", key, ex.getClass().getName(), ex.getMessage());
        }
      }
    }
  }
}
