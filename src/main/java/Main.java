import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;

public class Main {
  /** Usage: Main [path to server.properties] */
  public static void main(String[] args) throws IOException {
    BrokerConfig config = args.length > 0 ? BrokerConfig.load(Path.of(args[0])) : BrokerConfig.defaults();
    LogDirectory logDirectory = new LogDirectory(config.logDir());

    try (ServerSocket serverSocket = new ServerSocket()) {
      // Must be set before bind, otherwise a quick restart fails with "Address already in use".
      serverSocket.setReuseAddress(true);
      serverSocket.bind(new java.net.InetSocketAddress(config.port()));
      System.err.println("Listening on port " + config.port() + ", reading logs from " + config.logDir());

      while (true) {
        Socket client = serverSocket.accept();
        // One thread per connection, so a fetch that waits for data only holds up its own client.
        Thread thread = new Thread(new ClientConnection(client, config, logDirectory));
        thread.setDaemon(true);
        thread.start();
      }
    }
  }
}
