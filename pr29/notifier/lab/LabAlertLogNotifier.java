/*
 * Lab-only ExecutorNotifier. NOT part of any PR -- it exists because the default
 * executor.notifier.class is ExecutorNoopNotifier, whose sendAlert() body is
 * literally empty, so the slow/stuck-task alert that PR #29 rewrites is
 * UNOBSERVABLE on a stock build: Executor.sendSlowExecutionAlert() builds the
 * message and hands it to the notifier, and nothing else logs it.
 *
 * Compiled by pr29/run.sh into pr29/notifier/classes and prepended to CLASSPATH
 * by pr29/cc.sh (kafka-cruise-control-start.sh appends to $CLASSPATH if set), so
 * no tracked file and no worktree is touched.
 */
package lab;

import com.linkedin.kafka.cruisecontrol.executor.ExecutorNotifier;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LabAlertLogNotifier implements ExecutorNotifier {
  private static final Logger LOG = LoggerFactory.getLogger(LabAlertLogNotifier.class);

  @Override
  public void sendNotification(String message) {
    LOG.warn("LAB-EXECUTOR-NOTIFICATION {}", message.replace("\n", " | "));
  }

  @Override
  public void sendAlert(String alertMessage) {
    LOG.warn("LAB-EXECUTOR-ALERT {}", alertMessage.replace("\n", " | "));
  }

  @Override
  public void configure(Map<String, ?> configs) {
  }
}
