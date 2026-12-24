import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/** Tells the client which brokers exist and which one leads each partition. Consumers need this before they fetch. */
public class Metadata {
  private static final int NOT_REQUESTED = Integer.MIN_VALUE;

  /** One topic in the answer. The topic is null if it doesn't exist. */
  private record Entry(int errorCode, UUID id, String name, Topic topic) {}

  public static void respond(ProtocolReader in, ProtocolWriter out, BrokerConfig config, LogDirectory logDirectory)
      throws IOException {
    Collection<Topic> known = logDirectory.topics();
    List<Entry> entries = in.compactArray(() -> {
      UUID id = in.uuid();
      String name = in.compactString();
      in.skipTags();
      return find(known, id, name);
    });
    if (entries == null) { // a null list means all topics
      entries = new ArrayList<>();
      for (Topic topic : known) {
        entries.add(new Entry(ErrorCode.NONE, topic.id(), topic.name(), topic));
      }
    }

    out.int32(0); // throttle time
    out.compactArray(List.of(config), broker -> {
      out.int32(broker.nodeId());
      out.compactString(broker.host());
      out.int32(broker.port());
      out.compactString(null); // rack
      out.noTags();
    });
    out.compactString(null); // cluster id
    out.int32(config.nodeId()); // controller
    out.compactArray(entries, entry -> writeEntry(entry, out, config));
    out.noTags();
  }

  /** Clients ask by name, or by id with a null name. */
  private static Entry find(Collection<Topic> known, UUID id, String name) {
    Topic topic = name != null ? LogDirectory.byName(known, name) : LogDirectory.byId(known, id);
    if (topic != null) {
      return new Entry(ErrorCode.NONE, topic.id(), topic.name(), topic);
    }
    int errorCode = name != null ? ErrorCode.UNKNOWN_TOPIC_OR_PARTITION : ErrorCode.UNKNOWN_TOPIC_ID;
    return new Entry(errorCode, id, name, null);
  }

  private static void writeEntry(Entry entry, ProtocolWriter out, BrokerConfig config) {
    Topic topic = entry.topic();
    out.int16(entry.errorCode());
    out.compactString(entry.name());
    out.uuid(entry.id());
    out.bool(topic != null && topic.isInternal());
    out.compactArray(topic != null ? List.copyOf(topic.partitions()) : List.<Integer>of(), partition -> {
      out.int16(ErrorCode.NONE);
      out.int32(partition);
      out.int32(config.nodeId()); // leader
      out.int32(-1); // leader epoch: unknown
      out.compactArray(List.of(config.nodeId()), out::int32); // replicas
      out.compactArray(List.of(config.nodeId()), out::int32); // in-sync replicas
      out.compactArray(List.<Integer>of(), out::int32); // offline replicas
      out.noTags();
    });
    out.int32(NOT_REQUESTED); // authorized operations
    out.noTags();
  }
}
