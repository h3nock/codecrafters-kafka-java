/** Tells the client which request types and versions this broker supports. Clients ask this first. */
public class ApiVersions {

  public static void respond(short version, ProtocolWriter out) {
    if (!ApiKey.API_VERSIONS.supports(version)) {
      // The client is newer than us. Version 0 is the one format every client can read,
      // and it will ask again with a version from the list.
      writeVersion0(ErrorCode.UNSUPPORTED_VERSION, out);
    } else if (version < 3) {
      writeVersion0(ErrorCode.NONE, out);
      if (version >= 1) {
        out.int32(0); // throttle time
      }
    } else {
      out.int16(ErrorCode.NONE);
      out.compactArray(java.util.List.of(ApiKey.values()), key -> {
        writeKey(key, out);
        out.noTags();
      });
      out.int32(0); // throttle time
      out.noTags();
    }
  }

  private static void writeVersion0(int errorCode, ProtocolWriter out) {
    out.int16(errorCode);
    out.int32(ApiKey.values().length);
    for (ApiKey key : ApiKey.values()) {
      writeKey(key, out);
    }
  }

  private static void writeKey(ApiKey key, ProtocolWriter out) {
    out.int16(key.id);
    out.int16(key.minVersion);
    out.int16(key.maxVersion);
  }
}
