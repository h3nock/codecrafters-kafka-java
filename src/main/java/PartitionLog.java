import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Reads one partition's directory. The log is split into segment files, each named after the offset of its first
 * record, such as 00000000000000000120.log.
 */
public class PartitionLog {
  private final Path directory;

  public PartitionLog(Path directory) {
    this.directory = directory;
  }

  /** The first offset that can be read. Not always 0, because Kafka deletes old segments. */
  public long startOffset() throws IOException {
    List<Path> segments = segments();
    return segments.isEmpty() ? 0 : baseOffset(segments.getFirst());
  }

  /** The offset the next record will get. */
  public long endOffset() throws IOException {
    List<Path> segments = segments();
    if (segments.isEmpty()) {
      return 0;
    }
    Path last = segments.getLast();
    long[] end = {baseOffset(last)};
    scan(last, (batch, position, file) -> {
      end[0] = batch.nextOffset();
      return true;
    });
    return end[0];
  }

  /**
   * Returns whole batches, starting with the one that contains the offset. The client skips the records before the
   * offset it asked for. The first batch is returned even if it is larger than maxBytes, because otherwise a client
   * could never get past it.
   */
  public byte[] read(long offset, int maxBytes) throws IOException {
    ByteArrayOutputStream result = new ByteArrayOutputStream();
    List<Path> segments = segments();
    for (int i = 0; i < segments.size(); i++) {
      boolean offsetIsInLaterSegment = i + 1 < segments.size() && baseOffset(segments.get(i + 1)) <= offset;
      if (offsetIsInLaterSegment) {
        continue;
      }
      boolean hasRoom = scan(segments.get(i), (batch, position, file) -> {
        if (batch.nextOffset() <= offset) {
          return true;
        }
        if (result.size() > 0 && result.size() + (long) batch.sizeInBytes() > maxBytes) {
          return false;
        }
        result.writeBytes(readBytes(file, position, batch.sizeInBytes()).array());
        return true;
      });
      if (!hasRoom) {
        break;
      }
    }
    return result.toByteArray();
  }

  /** Calls the visitor for each complete batch. Returns false if the visitor stopped early. */
  static boolean scan(Path segment, BatchVisitor visitor) throws IOException {
    try (FileChannel file = FileChannel.open(segment)) {
      long size = file.size();
      long position = 0;
      while (position + RecordBatch.HEADER_SIZE <= size) {
        RecordBatch batch = RecordBatch.readHeader(readBytes(file, position, RecordBatch.HEADER_SIZE));
        if (batch == null || position + batch.sizeInBytes() > size) {
          break; // the last batch is still being written
        }
        if (!visitor.visit(batch, position, file)) {
          return false;
        }
        position += batch.sizeInBytes();
      }
      return true;
    }
  }

  interface BatchVisitor {
    /** Returns false to stop. */
    boolean visit(RecordBatch batch, long position, FileChannel file) throws IOException;
  }

  static ByteBuffer readBytes(FileChannel file, long position, int length) throws IOException {
    ByteBuffer buffer = ByteBuffer.allocate(length);
    while (buffer.hasRemaining()) {
      if (file.read(buffer, position + buffer.position()) < 0) {
        throw new IOException("Log file ended early");
      }
    }
    return buffer.flip();
  }

  /** All segment files, oldest first. Names are zero-padded, so sorting by name sorts by offset. */
  List<Path> segments() throws IOException {
    if (!Files.isDirectory(directory)) {
      return List.of();
    }
    try (Stream<Path> files = Files.list(directory)) {
      return new ArrayList<>(files.filter(file -> file.toString().endsWith(".log")).sorted().toList());
    }
  }

  static long baseOffset(Path segment) {
    String name = segment.getFileName().toString();
    return Long.parseLong(name.substring(0, name.length() - ".log".length()));
  }
}
