import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

/** Lists the partitions of the topics the client names. Used by kafka-topics.sh --describe. */
public class DescribeTopicPartitions {
  private static final int NOT_REQUESTED = Integer.MIN_VALUE;

  public static void respond(ProtocolReader in, ProtocolWriter out, BrokerConfig config, LogDirectory logDirectory)
      throws IOException {
    List<String> names = in.compactArray(() -> {
      String name = in.compactString();
      in.skipTags();
      return name;
    });
    // The partition limit and cursor that follow let a client page through very large topics.
    // This broker always answers with everything, which the protocol allows.

    Collection<Topic> known = logDirectory.topics();
    List<Topic> topics = new ArrayList<>();
    for (String name : names) {
      Topic topic = LogDirectory.byName(known, name);
      topics.add(topic != null ? topic : new Topic(name, Topic.NO_ID, null));
    }
    topics.sort(Comparator.comparing(Topic::name));

    out.int32(0); // throttle time
    out.compactArray(topics, topic -> writeTopic(topic, out, config));
    out.int8(-1); // no cursor: there are no more pages
    out.noTags();
  }

  private static void writeTopic(Topic topic, ProtocolWriter out, BrokerConfig config) {
    boolean exists = topic.partitions() != null;
    out.int16(exists ? ErrorCode.NONE : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
    out.compactString(topic.name());
    out.uuid(topic.id());
    out.bool(topic.isInternal());
    out.compactArray(exists ? List.copyOf(topic.partitions()) : List.<Integer>of(), partition -> {
      out.int16(ErrorCode.NONE);
      out.int32(partition);
      // This is the only broker, so it is the leader and the only replica of every partition.
      out.int32(config.nodeId()); // leader
      out.int32(-1); // leader epoch: unknown
      out.compactArray(List.of(config.nodeId()), out::int32); // replicas
      out.compactArray(List.of(config.nodeId()), out::int32); // in-sync replicas
      out.compactArray(List.<Integer>of(), out::int32); // eligible leader replicas
      out.compactArray(List.<Integer>of(), out::int32); // last known eligible leader replicas
      out.compactArray(List.<Integer>of(), out::int32); // offline replicas
      out.noTags();
    });
    out.int32(NOT_REQUESTED); // authorized operations
    out.noTags();
  }
}
