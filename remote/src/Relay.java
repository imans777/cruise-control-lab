import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Makes the remote brokers' advertised addresses work inside this container: for every ip:port given, listen on that exact
 * ip:port (the ip is a /32 alias on lo, added by remote.sh) and pipe each connection to the same ip:port through the SOCKS
 * proxy (ssh -D on the host, reached as host.docker.internal). Kafka clients ignore Java's SOCKS settings, so they cannot
 * use the proxy themselves.
 *
 *   java Relay host.docker.internal:11111 10.0.0.1:9092 10.0.0.2:9092 ...
 */
public class Relay {
  // At most one line per target and kind of failure per minute: while the proxy is down, the Kafka clients reconnect to
  // every broker non-stop, and a line per failed connection grows the log by hundreds of MB an hour.
  private static final Map<String, long[]> FAILURES = new ConcurrentHashMap<>();

  public static void main(String[] args) throws Exception {
    String[] p = args[0].split(":");
    Proxy proxy = new Proxy(Proxy.Type.SOCKS, new InetSocketAddress(p[0], Integer.parseInt(p[1])));
    for (int i = 1; i < args.length; i++) {
      String[] t = args[i].split(":");
      InetSocketAddress target = new InetSocketAddress(t[0], Integer.parseInt(t[1]));
      ServerSocket server = new ServerSocket();
      server.setReuseAddress(true);
      server.bind(new InetSocketAddress(InetAddress.getByName(t[0]), target.getPort()), 128);
      System.out.println("relay " + args[i] + " -> socks " + args[0]);
      new Thread(() -> {
        while (true) {
          try {
            Socket client = server.accept();
            new Thread(() -> connect(client, proxy, target)).start();
          } catch (Exception e) {
            logFailure("accept", target, e);
          }
        }
      }, "accept-" + args[i]).start();
    }
  }

  private static void connect(Socket client, Proxy proxy, InetSocketAddress target) {
    Socket upstream = new Socket(proxy);
    try {
      upstream.connect(target, 15000);
      client.setTcpNoDelay(true);
      upstream.setTcpNoDelay(true);
      Thread up = new Thread(() -> pipe(client, upstream));
      up.start();
      pipe(upstream, client);
      up.join();
    } catch (Exception e) {
      logFailure("connect", target, e);
    } finally {
      close(client);
      close(upstream);
    }
  }

  // Copies until EOF, then half-closes the other side so the reverse direction can drain; closes both on error.
  // (Never close a socket's stream here: that closes the whole socket, the other direction included.)
  private static void pipe(Socket from, Socket to) {
    byte[] buf = new byte[64 * 1024];
    try {
      InputStream in = from.getInputStream();
      OutputStream out = to.getOutputStream();
      int n;
      while ((n = in.read(buf)) >= 0) {
        out.write(buf, 0, n);
      }
      to.shutdownOutput();
    } catch (Exception e) {
      close(from);
      close(to);
    }
  }

  private static void logFailure(String what, InetSocketAddress target, Exception e) {
    long[] s = FAILURES.computeIfAbsent(what + " " + target, k -> new long[] {0, 0});
    synchronized (s) {
      s[1]++;
      long now = System.currentTimeMillis();
      if (now - s[0] < 60_000) {
        return;
      }
      System.out.println(what + " " + target + ": " + e + (s[1] > 1 ? " (" + s[1] + " failures since the last line)" : ""));
      s[0] = now;
      s[1] = 0;
    }
  }

  private static void close(Socket s) {
    try {
      s.close();
    } catch (Exception ignored) {
      // Nothing to do.
    }
  }
}
