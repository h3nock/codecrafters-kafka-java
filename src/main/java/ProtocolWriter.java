import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;

/** Writes the primitive types of the Kafka protocol into a growing buffer. */
public class ProtocolWriter {
  private final ByteArrayOutputStream out = new ByteArrayOutputStream();

  public void int8(int value) {
    out.write(value);
  }

  public void bool(boolean value) {
    out.write(value ? 1 : 0);
  }

  public void int16(int value) {
    out.write(value >>> 8);
    out.write(value);
  }

  public void int32(int value) {
    int16(value >>> 16);
    int16(value);
  }

  public void int64(long value) {
    int32((int) (value >>> 32));
    int32((int) value);
  }

  public void uuid(UUID value) {
    int64(value.getMostSignificantBits());
    int64(value.getLeastSignificantBits());
  }

  public void unsignedVarint(int value) {
    while ((value & ~0x7F) != 0) {
      out.write((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    out.write(value);
  }

  public void compactString(String value) {
    if (value == null) {
      unsignedVarint(0);
    } else {
      compactBytes(value.getBytes(StandardCharsets.UTF_8));
    }
  }

  public void compactBytes(byte[] value) {
    unsignedVarint(value.length + 1);
    out.writeBytes(value);
  }

  public <T> void compactArray(List<T> elements, Consumer<T> writeElement) {
    unsignedVarint(elements.size() + 1);
    elements.forEach(writeElement);
  }

  public void nullCompactArray() {
    unsignedVarint(0);
  }

  public void noTags() {
    unsignedVarint(0);
  }

  /** Returns everything written so far with its int32 size in front, which is how Kafka frames messages. */
  public byte[] toFrame() {
    byte[] body = out.toByteArray();
    return ByteBuffer.allocate(4 + body.length).putInt(body.length).put(body).array();
  }
}
