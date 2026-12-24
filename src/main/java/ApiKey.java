/** The request types this broker answers, with the versions it understands. */
public enum ApiKey {
  FETCH(1, 16, 16),
  LIST_OFFSETS(2, 6, 6),
  METADATA(3, 12, 12),
  API_VERSIONS(18, 0, 4),
  DESCRIBE_TOPIC_PARTITIONS(75, 0, 0);

  public final short id;
  public final short minVersion;
  public final short maxVersion;

  ApiKey(int id, int minVersion, int maxVersion) {
    this.id = (short) id;
    this.minVersion = (short) minVersion;
    this.maxVersion = (short) maxVersion;
  }

  /** Returns null if this broker doesn't know the request type. */
  public static ApiKey of(short id) {
    for (ApiKey key : values()) {
      if (key.id == id) {
        return key;
      }
    }
    return null;
  }

  public boolean supports(short version) {
    return version >= minVersion && version <= maxVersion;
  }
}
