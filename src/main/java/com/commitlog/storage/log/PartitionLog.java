package com.commitlog.storage.log;

import com.commitlog.storage.AppendResult;
import com.commitlog.storage.CorruptLogException;
import com.commitlog.storage.LogRecord;
import com.commitlog.storage.OffsetOutOfRangeException;
import com.commitlog.storage.RecordInput;
import com.commitlog.storage.StorageException;
import com.commitlog.storage.StorageProperties;
import com.commitlog.storage.TopicPartition;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

/**
 * Append-only log for one {@link TopicPartition}.
 *
 * <p><strong>Concurrency:</strong> appends, segment rolls, truncation, and retention take the
 * per-partition write lock. Reads take the read lock, so readers never observe a half-rolled
 * segment list. Different partitions have independent locks and never block each other on the hot
 * path.</p>
 *
 * <p><strong>Offsets:</strong> {@link #logEndOffset()} (LEO) is the next offset to assign. The
 * high watermark is maintained by the replication layer and is always {@code 0 <= HW <= LEO};
 * consumer reads use HW, replica reads use LEO.</p>
 *
 * <p><strong>Durability:</strong> the log is append-only and every batch carries a CRC32. Startup
 * recovery truncates an incomplete/corrupt trailing batch and rebuilds the sparse index. Internal
 * topics such as {@code __consumer_offsets} are ordinary {@link TopicPartition}s with the same
 * files and rules.</p>
 */
public final class PartitionLog implements AutoCloseable {

    private static final String LOG_SUFFIX = ".log";
    private static final String INDEX_SUFFIX = ".index";

    /**
     * Hard bound used for recovery/read allocations. It matches the wire default frame ceiling so
     * a single over-sized batch is still rejected rather than allocated blindly, while being
     * independent of {@code segment.max.bytes} (a rolling threshold, not a hard batch limit).
     */
    private static final int DEFAULT_MAX_BATCH_BYTES = 16 * 1024 * 1024;

    private final TopicPartition topicPartition;
    private final Path directory;
    private final StorageProperties properties;
    private final long segmentMaxBytes;
    private final int indexIntervalBytes;
    private final int maxBatchBytes;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final List<LogSegment> segments = new ArrayList<>();

    private volatile long logEndOffset;
    private volatile long highWatermark;

    private PartitionLog(TopicPartition topicPartition, Path directory, StorageProperties properties)
            throws IOException {
        this.topicPartition = topicPartition;
        this.directory = directory;
        this.properties = properties;
        this.segmentMaxBytes = properties.getSegmentMaxBytes();
        this.indexIntervalBytes = properties.getIndexIntervalBytes();
        this.maxBatchBytes = (int) Math.min(
                Integer.MAX_VALUE, Math.max(segmentMaxBytes, DEFAULT_MAX_BATCH_BYTES));
        Files.createDirectories(directory);
        openSegments();
    }

    public static PartitionLog open(
            TopicPartition topicPartition, Path directory, StorageProperties properties) {
        properties.validate();
        try {
            return new PartitionLog(topicPartition, directory.toAbsolutePath().normalize(), properties);
        } catch (IOException e) {
            throw new StorageException("Unable to open partition " + topicPartition, e);
        }
    }

    public TopicPartition topicPartition() {
        return topicPartition;
    }

    public Path directory() {
        return directory;
    }

    public long logEndOffset() {
        return logEndOffset;
    }

    public long highWatermark() {
        return highWatermark;
    }

    public long earliestOffset() {
        return segments.isEmpty() ? logEndOffset : segments.get(0).baseOffset();
    }

    int segmentCount() {
        return segments.size();
    }

    /**
     * Append a producer/leader batch. Offsets are assigned contiguously from the current LEO.
     */
    public AppendResult append(int leaderEpoch, List<RecordInput> records) {
        if (records == null || records.isEmpty()) {
            throw new IllegalArgumentException("Cannot append an empty batch");
        }
        lock.writeLock().lock();
        try {
            LogBatchFormat.EncodedBatch batch =
                    LogBatchFormat.encode(logEndOffset, leaderEpoch, records);
            if (batch.bytes().length > maxBatchBytes) {
                throw new StorageException("Batch size " + batch.bytes().length
                        + " exceeds max batch limit " + maxBatchBytes);
            }

            LogSegment active = segments.get(segments.size() - 1);
            if (active.logSize() > 0
                    && active.logSize() + batch.bytes().length > segmentMaxBytes) {
                active = createSegment(logEndOffset);
            }
            active.append(batch);
            logEndOffset = batch.endOffset();
            return new AppendResult(
                    batch.baseOffset(), batch.recordCount(), logEndOffset, leaderEpoch);
        } catch (IOException e) {
            throw new StorageException("Append failed for " + topicPartition, e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Consumer-visible read: only records below the high watermark. */
    public List<LogRecord> readCommitted(long fetchOffset, int maxBytes) {
        return read(fetchOffset, maxBytes, highWatermark);
    }

    /** Follower-visible read: records up to the leader's LEO, including uncommitted tail. */
    public List<LogRecord> readReplica(long fetchOffset, int maxBytes) {
        return read(fetchOffset, maxBytes, logEndOffset);
    }

    /** Advance the committed watermark. It may never move backwards in normal operation. */
    public void updateHighWatermark(long newHighWatermark) {
        lock.writeLock().lock();
        try {
            if (newHighWatermark < 0 || newHighWatermark > logEndOffset) {
                throw new IllegalArgumentException(
                        "High watermark " + newHighWatermark + " outside [0, " + logEndOffset + "]");
            }
            if (newHighWatermark < highWatermark) {
                throw new IllegalArgumentException(
                        "High watermark cannot move backwards from " + highWatermark
                                + " to " + newHighWatermark);
            }
            highWatermark = newHighWatermark;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Reset the watermark without the monotonic guard.
     *
     * <p>Only follower alignment and demotion use this: the new leader is authoritative, so a
     * follower may need to lower its local HW to {@code min(leaderHW, localLEO)}. Leaders must use
     * {@link #updateHighWatermark(long)}.</p>
     */
    public void resetHighWatermark(long newHighWatermark) {
        lock.writeLock().lock();
        try {
            if (newHighWatermark < 0 || newHighWatermark > logEndOffset) {
                throw new IllegalArgumentException(
                        "High watermark " + newHighWatermark + " outside [0, " + logEndOffset + "]");
            }
            highWatermark = newHighWatermark;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Truncate all records at or above {@code offset}. The offset must be a batch boundary.
     *
     * <p>Used by failover alignment and unclean-recovery reconciliation. Deleting whole trailing
     * segments is safe because retention never deletes an active segment.</p>
     */
    public void truncateTo(long offset) {
        lock.writeLock().lock();
        try {
            if (offset == logEndOffset) {
                return;
            }
            if (offset < earliestOffset() || offset > logEndOffset) {
                throw new StorageException("Truncate offset " + offset + " outside ["
                        + earliestOffset() + ", " + logEndOffset + "]");
            }

            List<LogSegment> removed = new ArrayList<>();
            for (int i = 0; i < segments.size(); ) {
                LogSegment segment = segments.get(i);
                if (segment.nextOffset() <= offset) {
                    i++;
                } else if (segment.baseOffset() >= offset) {
                    removed.add(segment);
                    segments.remove(i);
                } else {
                    segment.truncateTo(offset);
                    i++;
                }
            }
            for (LogSegment segment : removed) {
                segment.delete();
            }
            if (segments.isEmpty()) {
                createSegment(offset);
            }
            logEndOffset = offset;
            if (highWatermark > offset) {
                highWatermark = offset;
            }
        } catch (IOException e) {
            throw new StorageException("Truncate failed for " + topicPartition, e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Delete eligible closed segments.
     *
     * @param minRetainedOffset lowest offset still needed by the committed log or any active
     *     replica (usually {@code min(HW, ISR follower LEO)}); a segment is only eligible when its
     *     entire range is below this value.
     * @return number of deleted segments
     */
    public int applyRetention(long nowMs, long minRetainedOffset) {
        lock.writeLock().lock();
        try {
            if (segments.size() <= 1) {
                return 0;
            }
            // Never delete offsets at or above HW even if the caller supplied a looser bound;
            // those records may still be needed for replication or failover recovery.
            long effectiveMinRetainedOffset = Math.min(minRetainedOffset, highWatermark);
            long totalBytes = segments.stream().mapToLong(LogSegment::logSize).sum();
            int deleted = 0;

            while (segments.size() > 1) {
                LogSegment oldest = segments.get(0);
                if (oldest.nextOffset() > effectiveMinRetainedOffset) {
                    break;
                }
                // Zero disables the corresponding retention trigger; it must not mean "expire
                // everything immediately".
                boolean ageExpired = properties.getRetentionMs() > 0
                        && nowMs - oldest.lastModifiedMs() >= properties.getRetentionMs();
                boolean sizeExceeded = properties.getRetentionBytes() > 0
                        && totalBytes > properties.getRetentionBytes();
                if (!ageExpired && !sizeExceeded) {
                    break;
                }
                segments.remove(0);
                totalBytes -= oldest.logSize();
                oldest.delete();
                deleted++;
            }
            return deleted;
        } catch (IOException e) {
            throw new StorageException("Retention failed for " + topicPartition, e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public void close() {
        lock.writeLock().lock();
        try {
            StorageException failure = null;
            for (LogSegment segment : segments) {
                try {
                    segment.close();
                } catch (IOException e) {
                    if (failure == null) {
                        failure = new StorageException("Close failed for " + topicPartition, e);
                    } else {
                        failure.addSuppressed(e);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private List<LogRecord> read(long fetchOffset, int maxBytes, long maxOffsetExclusive) {
        lock.readLock().lock();
        try {
            long earliest = earliestOffset();
            if (fetchOffset < earliest || fetchOffset > logEndOffset) {
                throw new OffsetOutOfRangeException(fetchOffset, earliest, logEndOffset);
            }
            long limit = Math.min(maxOffsetExclusive, logEndOffset);
            if (fetchOffset >= limit || maxBytes <= 0) {
                return List.of();
            }

            int remainingBytes = maxBytes;
            List<LogRecord> result = new ArrayList<>();
            for (int i = segmentIndexFor(fetchOffset); i < segments.size() && remainingBytes > 0; i++) {
                LogSegment segment = segments.get(i);
                long fromOffset = Math.max(fetchOffset, segment.baseOffset());
                if (fromOffset >= limit) {
                    break;
                }
                LogSegment.ReadResult readResult = segment.read(fromOffset, limit, remainingBytes);
                if (!readResult.records().isEmpty()) {
                    result.addAll(readResult.records());
                    remainingBytes -= readResult.bytesRead();
                }
            }
            return List.copyOf(result);
        } catch (IOException e) {
            throw new StorageException("Read failed for " + topicPartition, e);
        } finally {
            lock.readLock().unlock();
        }
    }

    private int segmentIndexFor(long offset) {
        int found = 0;
        for (int i = 0; i < segments.size(); i++) {
            if (segments.get(i).baseOffset() <= offset) {
                found = i;
            } else {
                break;
            }
        }
        return found;
    }

    private LogSegment createSegment(long baseOffset) throws IOException {
        String name = String.format(Locale.ROOT, "%020d", baseOffset);
        Path logPath = directory.resolve(name + LOG_SUFFIX);
        Path indexPath = directory.resolve(name + INDEX_SUFFIX);
        LogSegment segment = LogSegment.open(
                logPath, indexPath, baseOffset, indexIntervalBytes, maxBatchBytes);
        segments.add(segment);
        return segment;
    }

    private void openSegments() throws IOException {
        List<Path> logFiles;
        try (Stream<Path> paths = Files.list(directory)) {
            logFiles = paths
                    .filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(LOG_SUFFIX))
                    .sorted(Comparator.comparingLong(PartitionLog::baseOffsetFromLogFile))
                    .toList();
        }

        if (logFiles.isEmpty()) {
            createSegment(0);
            logEndOffset = 0;
            highWatermark = 0;
            return;
        }

        long expectedNextOffset = -1;
        for (Path logPath : logFiles) {
            long baseOffset = baseOffsetFromLogFile(logPath);
            if (expectedNextOffset >= 0 && baseOffset != expectedNextOffset) {
                throw new CorruptLogException("Segment " + logPath.getFileName()
                        + " starts at " + baseOffset + " but previous segment ends at "
                        + expectedNextOffset);
            }
            String name = String.format(Locale.ROOT, "%020d", baseOffset);
            Path indexPath = directory.resolve(name + INDEX_SUFFIX);
            LogSegment segment = LogSegment.open(
                    logPath, indexPath, baseOffset, indexIntervalBytes, maxBatchBytes);
            segments.add(segment);
            expectedNextOffset = segment.nextOffset();
        }
        logEndOffset = expectedNextOffset;
        highWatermark = 0;
    }

    private static long baseOffsetFromLogFile(Path path) {
        String fileName = path.getFileName().toString();
        if (!fileName.endsWith(LOG_SUFFIX)) {
            throw new IllegalArgumentException("Not a .log file: " + fileName);
        }
        String base = fileName.substring(0, fileName.length() - LOG_SUFFIX.length());
        if (base.length() != 20 || !base.chars().allMatch(Character::isDigit)) {
            throw new CorruptLogException("Invalid segment file name: " + fileName);
        }
        try {
            return Long.parseLong(base);
        } catch (NumberFormatException e) {
            throw new CorruptLogException("Invalid segment base offset: " + fileName, e);
        }
    }
}
