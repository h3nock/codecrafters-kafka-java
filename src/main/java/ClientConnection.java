import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;

/** Reads requests from one client, one at a time, and answers them in order. */
public class ClientConnection implements Runnable {
  // Same limit as Kafka's socket.request.max.bytes default.
  private static final int MAX_REQUEST_SIZE = 100 * 1024 * 1024;

  private final Socket socket;
  private final BrokerConfig config;
  private final LogDirectory logDirectory;

  public ClientConnection(Socket socket, BrokerConfig config, LogDirectory logDirectory) {
    this.socket = socket;
    this.config = config;
    this.logDirectory = logDirectory;
  }

  @Override
  public void run() {
    try (socket) {
      DataInputStream in = new DataInputStream(socket.getInputStream());
      OutputStream out = socket.getOutputStream();
      while (true) {
        int size = in.readInt();
        if (size < 0 || size > MAX_REQUEST_SIZE) {
          throw new IOException("Bad request size " + size);
        }
        // A request can arrive in several TCP packets. readFully waits for all of it, read may not.
        byte[] request = new byte[size];
        in.readFully(request);
        out.write(handle(ByteBuffer.wrap(request)));
      }
    } catch (EOFException e) {
      // The client closed the connection.
    } catch (IOException | RuntimeException e) {
      // A request that can't be read leaves no way to answer, so close the connection like Kafka does.
      System.err.println("Closing " + socket.getRemoteSocketAddress() + ": " + e);
    }
  }

  private byte[] handle(ByteBuffer request) throws IOException {
    ProtocolReader in = new ProtocolReader(request);
    short apiKeyId = in.int16();
    short version = in.int16();
    int correlationId = in.int32();

    ProtocolWriter out = new ProtocolWriter();
    out.int32(correlationId);

    ApiKey apiKey = ApiKey.of(apiKeyId);
    if (apiKey == ApiKey.API_VERSIONS) {
      // Its response header never has tags, so that a client can read it before it knows any versions.
      ApiVersions.respond(version, out);
      return out.toFrame();
    }
    if (apiKey == null || !apiKey.supports(version)) {
      throw new IOException("Unsupported request: api key " + apiKeyId + " version " + version);
    }

    // The rest of the request header. All versions supported below use the format with tags.
    in.nullableString(); // client id
    in.skipTags();
    out.noTags();

    switch (apiKey) {
      case FETCH -> new Fetch(logDirectory).respond(in, out);
      case LIST_OFFSETS -> ListOffsets.respond(in, out, logDirectory);
      case METADATA -> Metadata.respond(in, out, config, logDirectory);
      case DESCRIBE_TOPIC_PARTITIONS -> DescribeTopicPartitions.respond(in, out, config, logDirectory);
      default -> throw new IllegalStateException("No handler for " + apiKey);
    }
    return out.toFrame();
  }
}
