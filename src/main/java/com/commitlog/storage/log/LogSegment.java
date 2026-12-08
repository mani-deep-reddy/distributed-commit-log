package com.commitlog.storage.log;

import com.commitlog.storage.CorruptLogException;
import com.commitlog.storage.LogRecord;
import com.commitlog.storage.StorageException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * One immutable-prefix {@code .log} + sparse {@code .index} pair.
 *
 * <p>Only the highest-base-offset segment in a partition is active. Appends, truncation, and index
 * updates happen under the owning {@link PartitionLog}'s per-partition write lock; this class is
 * not independently thread-safe.</p>
 */
final class LogSegment implements AutoCloseable {

    private static final int BATCH_PREFIX_BYTES = 12; // baseOffset (8) + batchLength (4)
    private static final int INDEX_ENTRY_BYTES = 12;  // relativeOffset (4) + position (8)

    record IndexEntry(int relativeOffset, long position) {
    }

    record ReadResult(List<LogRecord> records, int bytesRead) {
        static ReadResult empty() {
            return new ReadResult(List.of(), 0);
        }
    }

    private final Path logPath;
    private final Path indexPath;
    private final long baseOffset;
    private final int indexIntervalBytes;
    private final int maxBatchBytes;
    private final FileChannel logChannel;
    private final FileChannel indexChannel;
    private final List<IndexEntry> indexEntries = new ArrayList<>();

    private long size;
    private long nextOffset;
    private long bytesSinceLastIndexEntry;

    private LogSegment(
            Path logPath,
            Path indexPath,
            long baseOffset,
            int indexIntervalBytes,
            int maxBatchBytes) throws IOException {
        this.logPath = logPath;
        this.indexPath = indexPath;
        this.baseOffset = baseOffset;
        this.indexIntervalBytes = indexIntervalBytes;
        this.maxBatchBytes = maxBatchBytes;
        this.nextOffset = baseOffset;
        this.logChannel = FileChannel.open(
                logPath, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        this.indexChannel = FileChannel.open(
                indexPath, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        recover();
    }

    static LogSegment open(
            Path logPath, Path indexPath, long baseOffset, int indexIntervalBytes, int maxBatchBytes)
            throws IOException {
        Files.createDirectories(logPath.getParent());
        return new LogSegment(logPath, indexPath, baseOffset, indexIntervalBytes, maxBatchBytes);
    }

    long baseOffset() {
        return baseOffset;
    }

    long nextOffset() {
        return nextOffset;
    }

    long logSize() {
        return size;
    }

    Path logPath() {
        return logPath;
    }

    int indexEntryCount() {
        return indexEntries.size();
    }

    long lastModifiedMs() throws IOException {
        return Files.getLastModifiedTime(logPath).toMillis();
    }

    /**
     * Append one encoded batch at the current end of this segment.
     *
     * <p>Batch offsets are assigned by the partition log before this call. The first batch of a
     * segment always gets an index entry; later entries are sparse by byte interval.</p>
     */
    void append(LogBatchFormat.EncodedBatch batch) throws IOException {
        if (batch.baseOffset() != nextOffset) {
            throw new StorageException("Non-contiguous append: segment expects " + nextOffset
                    + " but batch starts at " + batch.baseOffset());
        }
        long position = size;
        writeFully(logChannel, ByteBuffer.wrap(batch.bytes()), position);

        boolean writeIndexEntry =
                indexEntries.isEmpty() || bytesSinceLastIndexEntry >= indexIntervalBytes;
        if (writeIndexEntry) {
            appendIndexEntry(
                    Math.toIntExact(batch.baseOffset() - baseOffset), position);
            bytesSinceLastIndexEntry = 0;
        }
        // The stride is measured from the last indexed batch position, so the batch that produced
        // the entry contributes to the next interval.
        bytesSinceLastIndexEntry += batch.bytes().length;

        size += batch.bytes().length;
        nextOffset = batch.endOffset();
    }

    /**
     * Read up to {@code maxOffsetExclusive} and approximately {@code maxBytes}.
     *
     * <p>The first matching batch is returned even when it alone exceeds maxBytes so a consumer
     * cannot get stuck on an oversized batch. At least one record makes progress in that case.</p>
     */
    ReadResult read(long fromOffset, long maxOffsetExclusive, int maxBytes) throws IOException {
        if (maxBytes <= 0 || fromOffset >= nextOffset || fromOffset >= maxOffsetExclusive) {
            return ReadResult.empty();
        }
        if (fromOffset < baseOffset) {
            throw new StorageException(
                    "Fetch offset " + fromOffset + " is before segment " + baseOffset);
        }

        long position = findPosition(fromOffset - baseOffset);
        int bytesRead = 0;
        List<LogRecord> records = new ArrayList<>();

        while (position < size) {
            LogBatchFormat.DecodedBatch batch = readBatchAt(position);
            if (batch.baseOffset() >= maxOffsetExclusive) {
                break;
            }
            if (batch.endOffset() <= fromOffset) {
                position += batch.sizeBytes();
                continue;
            }
            if (!records.isEmpty() && bytesRead + batch.sizeBytes() > maxBytes) {
                break;
            }

            for (LogRecord record : batch.records()) {
                if (record.offset() >= fromOffset && record.offset() < maxOffsetExclusive) {
                    records.add(record);
                }
            }
            bytesRead += batch.sizeBytes();
            position += batch.sizeBytes();

            if (bytesRead >= maxBytes) {
                break;
            }
        }
        return new ReadResult(List.copyOf(records), bytesRead);
    }

    /**
     * Truncate this segment to a batch boundary.
     *
     * <p>Mid-batch offsets are rejected: batches are written atomically and all committed/failover
     * boundaries in v1 are batch-aligned. This keeps offset assignment and index state consistent
     * without rewriting a partial batch.</p>
     */
    void truncateTo(long offset) throws IOException {
        if (offset == nextOffset) {
            return;
        }
        if (offset < baseOffset || offset > nextOffset) {
            throw new StorageException(
                    "Truncate offset " + offset + " outside segment [" + baseOffset + ", "
                            + nextOffset + "]");
        }

        long position = 0;
        while (position < size) {
            if (position + BATCH_PREFIX_BYTES > size) {
                throw new CorruptLogException("Truncated batch prefix at position " + position);
            }
            byte[] prefix = readFully(logChannel, position, BATCH_PREFIX_BYTES);
            long batchBase = readInt64(prefix, 0);
            int batchLength = readInt32(prefix, 8);
            if (batchLength < LogBatchFormat.MIN_BATCH_LENGTH
                    || position + BATCH_PREFIX_BYTES + batchLength > size) {
                throw new CorruptLogException(
                        "Invalid batch length " + batchLength + " at " + position);
            }
            if (batchBase == offset) {
                logChannel.truncate(position);
                logChannel.force(false);
                size = position;
                nextOffset = offset;
                removeIndexEntriesFrom(offset);
                return;
            }
            if (batchBase > offset) {
                throw new StorageException("Truncate offset " + offset + " is not batch-aligned");
            }
            position += BATCH_PREFIX_BYTES + batchLength;
        }
        throw new StorageException("Truncate offset " + offset + " is not batch-aligned");
    }

    @Override
    public void close() throws IOException {
        try {
            logChannel.close();
        } finally {
            indexChannel.close();
        }
    }

    void delete() throws IOException {
        close();
        Files.deleteIfExists(logPath);
        Files.deleteIfExists(indexPath);
    }

    private void recover() throws IOException {
        // Always rebuild the index from the log during startup. This removes stale entries left by
        // an unclean shutdown and guarantees positions point at real batch boundaries.
        indexChannel.truncate(0);
        indexEntries.clear();

        long fileSize = logChannel.size();
        long position = 0;
        long expectedOffset = baseOffset;
        long bytesSinceIndex = 0;

        while (position < fileSize) {
            if (position + BATCH_PREFIX_BYTES > fileSize) {
                break;
            }
            byte[] prefix = readFully(logChannel, position, BATCH_PREFIX_BYTES);
            long batchBase = readInt64(prefix, 0);
            int batchLength = readInt32(prefix, 8);

            if (batchBase != expectedOffset
                    || batchLength < LogBatchFormat.MIN_BATCH_LENGTH
                    || batchLength > maxBatchBytes
                    || position + BATCH_PREFIX_BYTES + batchLength > fileSize) {
                break;
            }

            byte[] body = readFully(logChannel, position + BATCH_PREFIX_BYTES, batchLength);
            byte[] batchBytes = new byte[BATCH_PREFIX_BYTES + body.length];
            System.arraycopy(prefix, 0, batchBytes, 0, prefix.length);
            System.arraycopy(body, 0, batchBytes, prefix.length, body.length);

            LogBatchFormat.DecodedBatch decoded;
            try {
                decoded = LogBatchFormat.decode(batchBytes, maxBatchBytes);
            } catch (CorruptLogException e) {
                break;
            }
            if (decoded.baseOffset() != batchBase) {
                break;
            }

            if (indexEntries.isEmpty() || bytesSinceIndex >= indexIntervalBytes) {
                appendIndexEntry(Math.toIntExact(batchBase - baseOffset), position);
                bytesSinceIndex = 0;
            }
            bytesSinceIndex += batchBytes.length;
            expectedOffset = decoded.endOffset();
            position += batchBytes.length;
        }

        if (position < fileSize) {
            // Discard the incomplete/corrupt tail; valid records before it are preserved.
            logChannel.truncate(position);
            logChannel.force(false);
        }
        size = position;
        nextOffset = expectedOffset;
        bytesSinceLastIndexEntry = bytesSinceIndex;
        indexChannel.force(false);
    }

    private LogBatchFormat.DecodedBatch readBatchAt(long position) throws IOException {
        if (position + BATCH_PREFIX_BYTES > size) {
            throw new CorruptLogException("Batch prefix beyond segment end at " + position);
        }
        byte[] prefix = readFully(logChannel, position, BATCH_PREFIX_BYTES);
        int batchLength = readInt32(prefix, 8);
        if (batchLength < LogBatchFormat.MIN_BATCH_LENGTH || batchLength > maxBatchBytes
                || position + BATCH_PREFIX_BYTES + batchLength > size) {
            throw new CorruptLogException("Invalid batch length " + batchLength + " at " + position);
        }
        byte[] body = readFully(logChannel, position + BATCH_PREFIX_BYTES, batchLength);
        byte[] batchBytes = new byte[BATCH_PREFIX_BYTES + body.length];
        System.arraycopy(prefix, 0, batchBytes, 0, prefix.length);
        System.arraycopy(body, 0, batchBytes, prefix.length, body.length);
        return LogBatchFormat.decode(batchBytes, maxBatchBytes);
    }

    private void appendIndexEntry(int relativeOffset, long position) throws IOException {
        long indexPosition = (long) indexEntries.size() * INDEX_ENTRY_BYTES;
        ByteBuffer entry = ByteBuffer.allocate(INDEX_ENTRY_BYTES);
        entry.putInt(relativeOffset);
        entry.putLong(position);
        entry.flip();
        writeFully(indexChannel, entry, indexPosition);
        indexEntries.add(new IndexEntry(relativeOffset, position));
    }

    private void removeIndexEntriesFrom(long offset) throws IOException {
        int relativeOffset = Math.toIntExact(offset - baseOffset);
        int firstRemoved = indexEntries.size();
        for (int i = 0; i < indexEntries.size(); i++) {
            if (indexEntries.get(i).relativeOffset() >= relativeOffset) {
                firstRemoved = i;
                break;
            }
        }
        if (firstRemoved < indexEntries.size()) {
            indexEntries.subList(firstRemoved, indexEntries.size()).clear();
            indexChannel.truncate((long) indexEntries.size() * INDEX_ENTRY_BYTES);
            indexChannel.force(false);
        }
        bytesSinceLastIndexEntry = indexEntries.isEmpty()
                ? 0
                : size - indexEntries.get(indexEntries.size() - 1).position();
    }

    private long findPosition(long targetRelativeOffset) {
        int low = 0;
        int high = indexEntries.size() - 1;
        int found = -1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            if (indexEntries.get(mid).relativeOffset() <= targetRelativeOffset) {
                found = mid;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return found < 0 ? 0 : indexEntries.get(found).position();
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer, long position)
            throws IOException {
        long writePosition = position;
        while (buffer.hasRemaining()) {
            int written = channel.write(buffer, writePosition);
            if (written <= 0) {
                throw new IOException("Unable to make progress writing at " + writePosition);
            }
            writePosition += written;
        }
    }

    private static byte[] readFully(FileChannel channel, long position, int length)
            throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(length);
        long readPosition = position;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, readPosition);
            if (read < 0) {
                throw new IOException("Unexpected EOF reading at " + readPosition);
            }
            readPosition += read;
        }
        return buffer.array();
    }

    private static int readInt32(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24)
                | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8)
                | (bytes[offset + 3] & 0xFF);
    }

    private static long readInt64(byte[] bytes, int offset) {
        return ((long) (bytes[offset] & 0xFF) << 56)
                | ((long) (bytes[offset + 1] & 0xFF) << 48)
                | ((long) (bytes[offset + 2] & 0xFF) << 40)
                | ((long) (bytes[offset + 3] & 0xFF) << 32)
                | ((long) (bytes[offset + 4] & 0xFF) << 24)
                | ((long) (bytes[offset + 5] & 0xFF) << 16)
                | ((long) (bytes[offset + 6] & 0xFF) << 8)
                | (long) (bytes[offset + 7] & 0xFF);
    }
}
