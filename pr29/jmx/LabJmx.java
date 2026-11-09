/*
 * Minimal JMX reader for the lab. PR #29's fourth commit changes two EXECUTOR
 * METRICS -- partition-data-movement-rate-MB (a Meter, now marked as data is
 * moved instead of in one lump when a partition movement finishes) and
 * partition-movement-MB-per-second (a Gauge, now refreshed at every execution
 * progress check) -- and neither is reachable over HTTP: KafkaCruiseControlApp
 * exports the dropwizard registry through JmxReporter in the domain
 * "kafka.cruisecontrol" and nothing else. cc.sh starts CC with JMX_PORT=9099
 * (kafka-cruise-control-start.sh turns that into the jmxremote flags).
 *
 *   java LabJmx <port> [substring]     print every matching mbean attribute
 */
import javax.management.MBeanAttributeInfo;
import javax.management.MBeanServerConnection;
import javax.management.ObjectName;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;
import java.util.Set;
import java.util.TreeSet;

public final class LabJmx {
  private LabJmx() {
  }

  public static void main(String[] args) throws Exception {
    String port = args.length > 0 ? args[0] : "9099";
    String filter = args.length > 1 ? args[1] : "";
    MBeanServerConnection conn = JMXConnectorFactory
        .connect(new JMXServiceURL("service:jmx:rmi:///jndi/rmi://localhost:" + port + "/jmxrmi"))
        .getMBeanServerConnection();
    Set<ObjectName> names = new TreeSet<>(conn.queryNames(new ObjectName("kafka.cruisecontrol:*"), null));
    for (ObjectName on : names) {
      if (!on.toString().contains(filter)) {
        continue;
      }
      for (MBeanAttributeInfo ai : conn.getMBeanInfo(on).getAttributes()) {
        Object v;
        try {
          v = conn.getAttribute(on, ai.getName());
        } catch (Exception e) {
          continue;
        }
        if (v instanceof Double) {
          System.out.printf("%s\t%s\t%.4f%n", on.getKeyProperty("name"), ai.getName(), (Double) v);
        } else {
          System.out.printf("%s\t%s\t%s%n", on.getKeyProperty("name"), ai.getName(), v);
        }
      }
    }
  }
}
