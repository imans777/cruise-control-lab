/*
 * JMX for PR #24 -- the new execution-progress gauges and per-anomaly-type self-healing sensors
 * exist ONLY over JMX (KafkaCruiseControlApp's JmxReporter, domain kafka.cruisecontrol; cc.sh starts
 * Cruise Control with JMX_PORT=9099).
 *
 *   java pr24/jmx/Pr24Jmx.java dump [port]          every kafka.cruisecontrol MBean: name, attribute, value
 *   java pr24/jmx/Pr24Jmx.java watch <ms> [port]    ONE connection, a TSV row per sample of the sensors below;
 *                                                   '-' for an MBean that does not exist (the base build);
 *                                                   reconnects after a Cruise Control restart
 *
 * Built on pr29/jmx/LabJmx.java. A Gauge reads attribute Value, a Counter attribute Count.
 */
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import javax.management.MBeanAttributeInfo;
import javax.management.MBeanServerConnection;
import javax.management.ObjectName;
import javax.management.remote.JMXConnector;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;

public final class Pr24Jmx {
  private static final String[] TYPES = {"broker_failure", "maintenance_event", "disk_failure", "metric_anomaly", "goal_violation", "topic_anomaly"};

  private Pr24Jmx() {
  }

  static List<String[]> watched() {
    List<String[]> w = new ArrayList<>();   // {short column name, mbean name, attribute}
    w.add(new String[]{"dur", "Executor.ongoing-execution-duration-ms", "Value"});
    for (String k : new String[]{"inter", "intra"}) {
      for (String f : new String[]{"total", "finished", "in-execution", "remaining"}) {
        w.add(new String[]{k + "." + f, "Executor.ongoing-execution-" + k + "-broker-data-movement-" + f + "-MB", "Value"});
      }
    }
    for (String t : TYPES) {
      w.add(new String[]{t + ".started", "AnomalyDetector.num-of-self-healing-started-for-" + t, "Count"});
      w.add(new String[]{t + ".ended", "AnomalyDetector.num-of-self-healing-ended-for-" + t, "Count"});
      w.add(new String[]{t + ".dur", "AnomalyDetector.ongoing-self-healing-duration-ms-for-" + t, "Value"});
    }
    // ground truth that exists on both builds
    w.add(new String[]{"pending", "Executor.replica-action-pending", "Value"});
    w.add(new String[]{"inprog", "Executor.replica-action-in-progress", "Value"});
    w.add(new String[]{"dead", "Executor.replica-action-dead", "Value"});
    w.add(new String[]{"intra.pending", "Executor.intra-broker-replica-action-pending", "Value"});
    w.add(new String[]{"stopped", "Executor.execution-stopped", "Value"});
    w.add(new String[]{"stoppedByUser", "Executor.execution-stopped-by-user", "Value"});
    w.add(new String[]{"mbps", "Executor.partition-movement-MB-per-second", "Value"});
    w.add(new String[]{"execTime.max", "Executor.proposal-execution-time", "Max"});
    w.add(new String[]{"sh.started", "AnomalyDetector.number-of-self-healing-started", "Value"});
    w.add(new String[]{"sh.failedToStart", "AnomalyDetector.number-of-self-healing-failed-to-start", "Value"});
    w.add(new String[]{"anomalyDur", "AnomalyDetector.ongoing-anomaly-duration-ms", "Value"});
    w.add(new String[]{"topic.timer", "AnomalyDetector.topic_anomaly-detect-to-fix-complete-timer", "Count"});
    w.add(new String[]{"goal.timer", "AnomalyDetector.goal_violation-detect-to-fix-complete-timer", "Count"});
    return w;
  }

  static MBeanServerConnection connect(String port) throws Exception {
    JMXConnector c = JMXConnectorFactory.connect(new JMXServiceURL("service:jmx:rmi:///jndi/rmi://localhost:" + port + "/jmxrmi"));
    return c.getMBeanServerConnection();
  }

  public static void main(String[] args) throws Exception {
    String mode = args.length > 0 ? args[0] : "dump";
    if (mode.equals("dump")) {
      String port = args.length > 1 ? args[1] : "9099";
      MBeanServerConnection conn = connect(port);
      Set<ObjectName> names = new TreeSet<>(conn.queryNames(new ObjectName("kafka.cruisecontrol:*"), null));
      for (ObjectName on : names) {
        for (MBeanAttributeInfo ai : conn.getMBeanInfo(on).getAttributes()) {
          Object v;
          try {
            v = conn.getAttribute(on, ai.getName());
          } catch (Exception e) {
            continue;
          }
          System.out.printf("%s\t%s\t%s\t%s%n", on.getKeyProperty("name"), ai.getName(), ai.getType(), v);
        }
      }
      return;
    }
    long every = Long.parseLong(args[1]);
    String port = args.length > 2 ? args[2] : "9099";
    List<String[]> w = watched();
    StringBuilder h = new StringBuilder("epochMs");
    for (String[] x : w) {
      h.append('\t').append(x[0]);
    }
    System.out.println(h);
    MBeanServerConnection conn = null;
    while (true) {
      long t0 = System.currentTimeMillis();
      try {
        if (conn == null) {
          conn = connect(port);
        }
        StringBuilder row = new StringBuilder(Long.toString(t0));
        for (String[] x : w) {
          Object v;
          try {
            v = conn.getAttribute(new ObjectName("kafka.cruisecontrol:name=" + x[1]), x[2]);
          } catch (javax.management.InstanceNotFoundException e) {
            v = "-";
          }
          row.append('\t').append(v instanceof Double ? String.format("%.2f", (Double) v) : v);
        }
        System.out.println(row);
      } catch (Exception e) {
        System.out.println(t0 + "\tDISCONNECTED " + e.getClass().getSimpleName());
        conn = null;
      }
      System.out.flush();
      long sl = every - (System.currentTimeMillis() - t0);
      if (sl > 0) {
        Thread.sleep(sl);
      }
    }
  }
}
