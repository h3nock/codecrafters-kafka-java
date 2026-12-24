import java.io.IOException;
import java.util.Collection;
import java.util.List;

/** Answers "where does this partition start and end?". Consumers use it for --from-beginning and to find the end. */
public class ListOffsets {
  private static final long LATEST = -1;
  private static final long EARLIEST = -2;

  private record PartitionRequest(int partition, long timestamp) {}

  private record TopicRequest(String name, List<PartitionRequest> partitions) {}

  private record Result(int partition, int errorCode, long offset) {}

  public static void respond(ProtocolReader in, ProtocolWriter out, LogDirectory logDirectory) throws IOException {
    in.int32(); // replica id
    in.int8(); // isolation level
    List<TopicRequest> requests = in.compactArray(() -> {
      String name = in.compactString();
      List<PartitionRequest> partitions = in.compactArray(() -> {
        int partition = in.int32();
        in.int32(); // current leader epoch
        long timestamp = in.int64();
        in.skipTags();
        return new PartitionRequest(partition, timestamp);
      });
      in.skipTags();
      return new TopicRequest(name, partitions);
    });

    Collection<Topic> known = logDirectory.topics();
    out.int32(0); // throttle time
    out.unsignedVarint(requests.size() + 1);
    for (TopicRequest request : requests) {
      Topic topic = LogDirectory.byName(known, request.name());
      out.compactString(request.name());
      out.unsignedVarint(request.partitions().size() + 1);
      for (PartitionRequest partition : request.partitions()) {
        writeResult(find(topic, partition, logDirectory), out);
      }
      out.noTags();
    }
    out.noTags();
  }

  private static Result find(Topic topic, PartitionRequest request, LogDirectory logDirectory) throws IOException {
    int partition = request.partition();
    if (topic == null || !topic.partitions().contains(partition)) {
      return new Result(partition, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, -1);
    }
    PartitionLog log = logDirectory.partition(topic, partition);
    if (request.timestamp() == EARLIEST) {
      return new Result(partition, ErrorCode.NONE, log.startOffset());
    }
    if (request.timestamp() == LATEST) {
      return new Result(partition, ErrorCode.NONE, log.endOffset());
    }
    // Finding an offset by time is not supported.
    return new Result(partition, ErrorCode.INVALID_REQUEST, -1);
  }

  private static void writeResult(Result result, ProtocolWriter out) {
    out.int32(result.partition());
    out.int16(result.errorCode());
    out.int64(-1); // timestamp: only set for lookups by time
    out.int64(result.offset());
    out.int32(-1); // leader epoch: unknown
    out.noTags();
  }
}
