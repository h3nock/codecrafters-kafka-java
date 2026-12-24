/** The Kafka protocol error codes this broker returns. */
public final class ErrorCode {
  public static final int NONE = 0;
  public static final int OFFSET_OUT_OF_RANGE = 1;
  public static final int UNKNOWN_TOPIC_OR_PARTITION = 3;
  public static final int UNSUPPORTED_VERSION = 35;
  public static final int INVALID_REQUEST = 42;
  public static final int UNKNOWN_TOPIC_ID = 100;

  private ErrorCode() {}
}
