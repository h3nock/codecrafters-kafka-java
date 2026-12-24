import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/** Sends records from disk to a consumer. */
public class Fetch {
  private static final byte[] NO_RECORDS = {};
  private static final long POLL_INTERVAL_MS = 50;

  private record PartitionRequest(int partition, long offset, int maxBytes) {}

  private record TopicRequest(UUID topicId, List<PartitionRequest> partitions) {}

  private record PartitionResult(int partition, int errorCode, long startOffset, long endOffset, byte[] records) {}

  private record TopicResult(UUID topicId, List<PartitionResult> partitions) {}

  private final LogDirectory logDirectory;

  public Fetch(LogDirectory logDirectory) {
    this.logDirectory = logDirectory;
  }

  public void respond(ProtocolReader in, ProtocolWriter out) throws IOException {
    int maxWaitMs = in.int32();
    int minBytes = in.int32();
    int maxBytes = in.int32();
    in.int8(); // isolation level
    in.int32(); // session id
    in.int32(); // session epoch
    List<TopicRequest> requests = in.compactArray(() -> {
      UUID topicId = in.uuid();
      List<PartitionRequest> partitions = in.compactArray(() -> readPartition(in));
      in.skipTags();
      return new TopicRequest(topicId, partitions);
    });
    // The forgotten topics and rack id that follow only matter for sessions and multiple brokers.

    List<TopicResult> results = readWhenAvailable(requests, minBytes, maxBytes, maxWaitMs);

    out.int32(0); // throttle time
    out.int16(ErrorCode.NONE);
    out.int32(0); // session id 0: no session, so the client sends its full partition list every time
    out.compactArray(results, topic -> {
      out.uuid(topic.topicId());
      out.compactArray(topic.partitions(), partition -> writePartition(partition, out));
      out.noTags();
    });
    out.noTags();
  }

  private static PartitionRequest readPartition(ProtocolReader in) {
    int partition = in.int32();
    in.int32(); // current leader epoch
    long offset = in.int64();
    in.int32(); // last fetched epoch
    in.int64(); // log start offset, only used by followers
    int maxBytes = in.int32();
    in.skipTags();
    return new PartitionRequest(partition, offset, maxBytes);
  }

  /**
   * If there is less than minBytes to send, checks again until there is or until maxWaitMs has passed. Without the
   * wait, a consumer at the end of the log would send requests in a tight loop.
   */
  private List<TopicResult> readWhenAvailable(List<TopicRequest> requests, int minBytes, int maxBytes, int maxWaitMs)
      throws IOException {
    long deadline = System.nanoTime() + maxWaitMs * 1_000_000L;
    while (true) {
      List<TopicResult> results = read(requests, maxBytes);
      long remainingMs = (deadline - System.nanoTime()) / 1_000_000L;
      if (requests.isEmpty() || hasError(results) || recordBytes(results) >= minBytes || remainingMs <= 0) {
        return results;
      }
      try {
        Thread.sleep(Math.min(remainingMs, POLL_INTERVAL_MS));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return results;
      }
    }
  }

  private List<TopicResult> read(List<TopicRequest> requests, int maxBytes) throws IOException {
    Collection<Topic> known = logDirectory.topics();
    List<TopicResult> results = new ArrayList<>();
    int bytesLeft = maxBytes;
    for (TopicRequest request : requests) {
      Topic topic = LogDirectory.byId(known, request.topicId());
      List<PartitionResult> partitions = new ArrayList<>();
      for (PartitionRequest partition : request.partitions()) {
        PartitionResult result = readPartition(topic, partition, bytesLeft);
        bytesLeft -= result.records().length;
        partitions.add(result);
      }
      results.add(new TopicResult(request.topicId(), partitions));
    }
    return results;
  }

  private PartitionResult readPartition(Topic topic, PartitionRequest request, int bytesLeft) throws IOException {
    int partition = request.partition();
    if (topic == null) {
      return new PartitionResult(partition, ErrorCode.UNKNOWN_TOPIC_ID, -1, -1, NO_RECORDS);
    }
    if (!topic.partitions().contains(partition)) {
      return new PartitionResult(partition, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, -1, -1, NO_RECORDS);
    }
    PartitionLog log = logDirectory.partition(topic, partition);
    long start = log.startOffset();
    long end = log.endOffset();
    if (request.offset() < start || request.offset() > end) {
      return new PartitionResult(partition, ErrorCode.OFFSET_OUT_OF_RANGE, start, end, NO_RECORDS);
    }
    byte[] records = bytesLeft > 0 ? log.read(request.offset(), Math.min(request.maxBytes(), bytesLeft)) : NO_RECORDS;
    return new PartitionResult(partition, ErrorCode.NONE, start, end, records);
  }

  private static boolean hasError(List<TopicResult> results) {
    return results.stream().flatMap(topic -> topic.partitions().stream())
        .anyMatch(partition -> partition.errorCode() != ErrorCode.NONE);
  }

  private static long recordBytes(List<TopicResult> results) {
    return results.stream().flatMap(topic -> topic.partitions().stream())
        .mapToLong(partition -> partition.records().length).sum();
  }

  private static void writePartition(PartitionResult result, ProtocolWriter out) {
    out.int32(result.partition());
    out.int16(result.errorCode());
    // With one broker nothing waits for replication, so everything on disk can be read.
    out.int64(result.endOffset()); // high watermark
    out.int64(result.endOffset()); // last stable offset
    out.int64(result.startOffset());
    out.nullCompactArray(); // aborted transactions
    out.int32(-1); // preferred read replica
    out.compactBytes(result.records());
    out.noTags();
  }
}
