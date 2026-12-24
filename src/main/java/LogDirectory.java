import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;

/**
 * A Kafka log directory. Which topics exist comes from the __cluster_metadata log: Kafka stores its own metadata as
 * records in a partition, in the same format as user data, and replaying them gives the current state.
 */
public class LogDirectory {
  private static final int TOPIC_RECORD = 2;
  private static final int PARTITION_RECORD = 3;
  private static final int REMOVE_TOPIC_RECORD = 9;

  private final Path directory;

  public LogDirectory(Path directory) {
    this.directory = directory;
  }

  public PartitionLog partition(Topic topic, int partition) {
    return new PartitionLog(directory.resolve(topic.name() + "-" + partition));
  }

  /** Reads the metadata log again each time, so topics created since the last call are found. */
  public Collection<Topic> topics() throws IOException {
    Map<UUID, Topic> topics = new LinkedHashMap<>();
    List<Path> segments = new PartitionLog(directory.resolve("__cluster_metadata-0")).segments();
    if (!segments.isEmpty() && PartitionLog.baseOffset(segments.getFirst()) > 0) {
      throw new IOException("Old metadata was moved to a snapshot file, which this broker can't read yet");
    }
    for (Path segment : segments) {
      PartitionLog.scan(segment, (batch, position, file) -> {
        if (batch.isControl()) {
          return true;
        }
        if (batch.isCompressed()) {
          throw new IOException("Compressed metadata is not supported");
        }
        ByteBuffer records = PartitionLog.readBytes(file, position, batch.sizeInBytes());
        records.position(RecordBatch.HEADER_SIZE);
        replay(new ProtocolReader(records), batch.recordCount(), topics);
        return true;
      });
    }
    return topics.values();
  }

  private static void replay(ProtocolReader in, int recordCount, Map<UUID, Topic> topics) {
    for (int i = 0; i < recordCount; i++) {
      ProtocolReader record = new ProtocolReader(in.slice(in.varint()));
      record.int8(); // attributes
      record.varlong(); // timestamp delta
      record.varint(); // offset delta
      int keyLength = record.varint();
      if (keyLength > 0) {
        record.skip(keyLength);
      }
      record.varint(); // value length

      record.unsignedVarint(); // frame version
      int type = record.unsignedVarint();
      record.unsignedVarint(); // record version. The fields read below are the same in all versions.
      switch (type) {
        case TOPIC_RECORD -> {
          String name = record.compactString();
          UUID id = record.uuid();
          topics.put(id, new Topic(name, id, new TreeSet<>()));
        }
        case PARTITION_RECORD -> {
          int partition = record.int32();
          Topic topic = topics.get(record.uuid());
          if (topic != null) {
            topic.partitions().add(partition);
          }
        }
        case REMOVE_TOPIC_RECORD -> topics.remove(record.uuid());
        default -> {
          // Broker registrations, feature levels, config changes and so on.
        }
      }
    }
  }

  public static Topic byName(Collection<Topic> topics, String name) {
    return topics.stream().filter(topic -> topic.name().equals(name)).findFirst().orElse(null);
  }

  public static Topic byId(Collection<Topic> topics, UUID id) {
    return topics.stream().filter(topic -> topic.id().equals(id)).findFirst().orElse(null);
  }
}
