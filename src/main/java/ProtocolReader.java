import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

/** Reads the primitive types of the Kafka protocol. The same types are used on the wire and in metadata records. */
public class ProtocolReader {
  private final ByteBuffer buffer;

  public ProtocolReader(ByteBuffer buffer) {
    this.buffer = buffer;
  }

  public byte int8() {
    return buffer.get();
  }

  public boolean bool() {
    return buffer.get() != 0;
  }

  public short int16() {
    return buffer.getShort();
  }

  public int int32() {
    return buffer.getInt();
  }

  public long int64() {
    return buffer.getLong();
  }

  public UUID uuid() {
    return new UUID(buffer.getLong(), buffer.getLong());
  }

  /** 7 bits per byte, lowest bits first. The high bit says whether another byte follows. */
  public int unsignedVarint() {
    int value = 0;
    for (int shift = 0; shift < 35; shift += 7) {
      byte b = buffer.get();
      value |= (b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        return value;
      }
    }
    throw new IllegalArgumentException("Varint is longer than 5 bytes");
  }

  /** Signed varints inside records are zigzag encoded, so that small negative numbers stay short. */
  public int varint() {
    int value = unsignedVarint();
    return (value >>> 1) ^ -(value & 1);
  }

  /** Same as varint, but up to 64 bits. */
  public long varlong() {
    long value = 0;
    for (int shift = 0; shift < 70; shift += 7) {
      byte b = buffer.get();
      value |= (long) (b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        return (value >>> 1) ^ -(value & 1);
      }
    }
    throw new IllegalArgumentException("Varlong is longer than 10 bytes");
  }

  /** The older string format, still used for the client id: int16 length, -1 for null. */
  public String nullableString() {
    short length = buffer.getShort();
    return length < 0 ? null : string(length);
  }

  /** Compact types store length + 1, so that 0 can mean null. */
  public String compactString() {
    int length = unsignedVarint() - 1;
    return length < 0 ? null : string(length);
  }

  /** Returns null for a null array. */
  public <T> List<T> compactArray(Supplier<T> readElement) {
    int count = unsignedVarint() - 1;
    if (count < 0) {
      return null;
    }
    List<T> elements = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      elements.add(readElement.get());
    }
    return elements;
  }

  /** Skips optional tagged fields. None of them change the answers this broker gives. */
  public void skipTags() {
    int count = unsignedVarint();
    for (int i = 0; i < count; i++) {
      unsignedVarint(); // tag number
      skip(unsignedVarint());
    }
  }

  public void skip(int length) {
    slice(length);
  }

  /** Returns a view of the next length bytes and moves past them. */
  public ByteBuffer slice(int length) {
    if (length < 0 || length > buffer.remaining()) {
      throw new IllegalArgumentException("Bad length " + length + ", " + buffer.remaining() + " bytes left");
    }
    ByteBuffer slice = buffer.slice(buffer.position(), length);
    buffer.position(buffer.position() + length);
    return slice;
  }

  private String string(int length) {
    return StandardCharsets.UTF_8.decode(slice(length)).toString();
  }
}
