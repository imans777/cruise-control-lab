import com.linkedin.kafka.cruisecontrol.executor.ExecutionProposal;
import com.linkedin.kafka.cruisecontrol.executor.ExecutionTask;
import com.linkedin.kafka.cruisecontrol.executor.ExecutorState;
import com.linkedin.kafka.cruisecontrol.executor.persistence.*;
import com.linkedin.kafka.cruisecontrol.model.ReplicaPlacementInfo;
import org.apache.kafka.common.TopicPartition;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;

// Times PR #15's checkpoint path (collect tasks -> proposals map -> PersistedTask.of -> build -> FileExecutionStateStore.save)
// for a synthetic rebalance of N partitions (RF 3, one replica moved, JBOD logdirs, half with a leader move).
public class Bench {
  public static void main(String[] args) throws Exception {
    Path dir = Paths.get(args[0]);
    int[] sizes = {1_000, 10_000, 50_000, 100_000};
    for (int n : sizes) {
      List<ExecutionTask> tasks = new ArrayList<>();
      long id = 0;
      for (int i = 0; i < n; i++) {
        TopicPartition tp = new TopicPartition("orders-events-" + (i % 500), i / 500);
        int a = i % 30, b = (i + 1) % 30, c = (i + 2) % 30, d = (i + 3) % 30;
        List<ReplicaPlacementInfo> oldR = List.of(new ReplicaPlacementInfo(a, "/var/lib/kafka/d1"),
            new ReplicaPlacementInfo(b, "/var/lib/kafka/d2"), new ReplicaPlacementInfo(c, "/var/lib/kafka/d3"));
        List<ReplicaPlacementInfo> newR = (i % 2 == 0)
            ? List.of(new ReplicaPlacementInfo(b, "/var/lib/kafka/d2"), new ReplicaPlacementInfo(a, "/var/lib/kafka/d1"), new ReplicaPlacementInfo(d, "/var/lib/kafka/d4"))
            : List.of(new ReplicaPlacementInfo(a, "/var/lib/kafka/d1"), new ReplicaPlacementInfo(b, "/var/lib/kafka/d2"), new ReplicaPlacementInfo(d, "/var/lib/kafka/d4"));
        ExecutionProposal p = new ExecutionProposal(tp, 1024L * (i % 97 + 1), oldR.get(0), oldR, newR);
        ExecutionTask t = new ExecutionTask(id++, p, ExecutionTask.TaskType.INTER_BROKER_REPLICA_ACTION, 60_000L);
        if (i % 3 == 0) { t.inProgress(1L); }
        if (i % 6 == 0) { t.completed(2L); }
        tasks.add(t);
        if (i % 2 == 0) { tasks.add(new ExecutionTask(id++, p, ExecutionTask.TaskType.LEADER_ACTION, 60_000L)); }
      }
      FileExecutionStateStore store = new FileExecutionStateStore();
      Path file = dir.resolve("state-" + n + ".json");
      store.configure(Map.of("executor.state.file.path", file.toString()));
      PersistedExecutionState base = new PersistedExecutionState.Builder("uuid-" + n, PersistedExecutionState.Operation.EXECUTE_PROPOSALS)
          .reason("bench").triggeredByUserRequest(true).startTimeMs(1L).replicationThrottle(10_000_000L).build();
      int iters = n >= 50_000 ? 8 : 25;
      long[] save = new long[iters], build = new long[iters], fsync = new long[iters], load = new long[iters], alloc = new long[iters];
      com.sun.management.ThreadMXBean mx = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
      for (int k = -3; k < iters; k++) {   // 3 warm-up rounds
        long a0 = mx.getCurrentThreadAllocatedBytes();
        long t0 = System.nanoTime();
        Map<TopicPartition, ExecutionProposal> proposals = new LinkedHashMap<>();
        List<PersistedTask> pts = new ArrayList<>(tasks.size());
        for (ExecutionTask t : tasks) { proposals.putIfAbsent(t.proposal().topicPartition(), t.proposal()); pts.add(PersistedTask.of(t)); }
        PersistedExecutionState s = base.toBuilder().executorState(ExecutorState.State.INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS)
            .lastUpdateTimeMs(System.currentTimeMillis()).proposals(proposals.values()).tasks(pts).build();
        long t1 = System.nanoTime();
        store.save(s);
        long t2 = System.nanoTime();
        long a1 = mx.getCurrentThreadAllocatedBytes();
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) { ch.force(true); }
        long t3 = System.nanoTime();
        store.load();
        long t4 = System.nanoTime();
        if (k >= 0) { build[k] = t1 - t0; save[k] = t2 - t1; fsync[k] = t3 - t2; load[k] = t4 - t3; alloc[k] = a1 - a0; }
      }
      System.out.printf("N=%,7d partitions, %,7d tasks | file %6.1f MB | collect+build %6.1f ms | save (JSON+write+rename) %7.1f ms | fsync %5.1f ms | load+parse %7.1f ms | allocated per checkpoint %6.0f MB%n",
          n, tasks.size(), Files.size(file) / 1e6, med(build), med(save), med(fsync), med(load), med(alloc));
      store.delete();
    }
  }
  static double med(long[] a) { long[] b = a.clone(); Arrays.sort(b); return b[b.length / 2] / 1e6; }
}
