import java.util.SortedSet;
import java.util.UUID;

public record Topic(String name, UUID id, SortedSet<Integer> partitions) {
  static final UUID NO_ID = new UUID(0, 0);

  /** Kafka's own bookkeeping topics. */
  public boolean isInternal() {
    return name.equals("__consumer_offsets") || name.equals("__transaction_state");
  }
}
