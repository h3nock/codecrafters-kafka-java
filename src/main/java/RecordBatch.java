import java.nio.ByteBuffer;

/**
 * The header of a record batch, which is the unit Kafka stores on disk and sends to clients. The bytes are the same in
 * both places, so Fetch can copy batches from the file without decoding the records inside.
 */
public record RecordBatch(long baseOffset, int sizeInBytes, short attributes, int lastOffsetDelta, int recordCount) {
  /** Everything before the first record. */
  public static final int HEADER_SIZE = 61;
  // The batch length field doesn't count itself or the base offset before it.
  private static final int LENGTH_FIELD_END = 12;

  /** Returns null if there is no complete batch header, which is how a log that is still being written can end. */
  public static RecordBatch readHeader(ByteBuffer buffer) {
    if (buffer.remaining() < HEADER_SIZE) {
      return null;
    }
    long baseOffset = buffer.getLong();
    int batchLength = buffer.getInt();
    if (batchLength < HEADER_SIZE - LENGTH_FIELD_END) {
      return null;
    }
    buffer.getInt(); // partition leader epoch
    byte magic = buffer.get();
    if (magic != 2) {
      throw new IllegalArgumentException("Unsupported record batch format " + magic + " at offset " + baseOffset);
    }
    buffer.getInt(); // CRC, checked by the client
    short attributes = buffer.getShort();
    int lastOffsetDelta = buffer.getInt();
    buffer.getLong(); // base timestamp
    buffer.getLong(); // max timestamp
    buffer.getLong(); // producer id
    buffer.getShort(); // producer epoch
    buffer.getInt(); // base sequence
    int recordCount = buffer.getInt();
    return new RecordBatch(baseOffset, LENGTH_FIELD_END + batchLength, attributes, lastOffsetDelta, recordCount);
  }

  public long nextOffset() {
    return baseOffset + lastOffsetDelta + 1;
  }

  public boolean isCompressed() {
    return (attributes & 0x07) != 0;
  }

  /** Control batches hold Kafka's own markers, not data. */
  public boolean isControl() {
    return (attributes & 0x20) != 0;
  }
}
