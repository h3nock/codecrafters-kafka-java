import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/** The few settings this broker needs, read from a standard Kafka server.properties file. */
public record BrokerConfig(int nodeId, String host, int port, Path logDir) {

  public static BrokerConfig defaults() {
    return from(new Properties());
  }

  public static BrokerConfig load(Path file) throws IOException {
    Properties properties = new Properties();
    try (Reader reader = Files.newBufferedReader(file)) {
      properties.load(reader);
    }
    return from(properties);
  }

  private static BrokerConfig from(Properties properties) {
    int nodeId = Integer.parseInt(properties.getProperty("node.id", "1").trim());
    String logDir = properties.getProperty("log.dirs", "/tmp/kraft-combined-logs").split(",")[0].trim();
    String listener = clientListener(properties.getProperty("listeners", "PLAINTEXT://localhost:9092"));

    // A listener looks like PLAINTEXT://host:port, and an empty host means "all interfaces".
    String address = listener.substring(listener.indexOf("://") + 3);
    int colon = address.lastIndexOf(':');
    String host = address.substring(0, colon);
    int port = Integer.parseInt(address.substring(colon + 1));
    if (host.isEmpty() || host.equals("0.0.0.0")) {
      host = "localhost";
    }
    return new BrokerConfig(nodeId, host, port, Path.of(logDir));
  }

  private static String clientListener(String listeners) {
    for (String listener : listeners.split(",")) {
      if (!listener.trim().startsWith("CONTROLLER")) {
        return listener.trim();
      }
    }
    throw new IllegalArgumentException("No client listener in: " + listeners);
  }
}
