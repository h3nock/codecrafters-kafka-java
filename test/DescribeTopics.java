import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;

/**
 * Prints the partitions of the given topics, using the admin client that ships with Kafka. kafka-topics.sh --describe
 * would do the same, but it also asks for topic settings, which Kafka-Lite doesn't serve.
 */
public class DescribeTopics {
  public static void main(String[] args) throws Exception {
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", args[0]))) {
      List<String> names = List.of(args).subList(1, args.length);
      Map<String, TopicDescription> topics = admin.describeTopics(names).allTopicNames().get();
      for (String name : names) {
        topics.get(name).partitions().forEach(partition -> System.out.println(name + " partition "
            + partition.partition() + " leader " + partition.leader().id() + " replicas " + partition.replicas().size()));
      }
    }
  }
}
