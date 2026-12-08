package com.commitlog.storage.log;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.commitlog.storage.AppendResult;
import com.commitlog.storage.LogManager;
import com.commitlog.storage.LogRecord;
import com.commitlog.storage.OffsetOutOfRangeException;
import com.commitlog.storage.RecordInput;
import com.commitlog.storage.StorageException;
import com.commitlog.storage.StorageProperties;
import com.commitlog.storage.TopicPartition;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PartitionLogTest {

    private static final TopicPartition ORDERS = new TopicPartition("orders", 0);

    @TempDir
    Path tempDir;

    @Test
    void assignsGapFreeOffsetsAndGatesConsumerReadsOnTheHighWatermark() {
        StorageProperties properties = properties(1024, 16, 0, 0);
        try (PartitionLog log = open(properties, ORDERS)) {
            for (int i = 0; i < 6; i++) {
                AppendResult result = log.append(1, batch(i, 1));
                assertThat(result.baseOffset()).isEqualTo(i);
                assertThat(result.logEndOffset()).isEqualTo(i + 1);
            }

            assertThat(log.logEndOffset()).isEqualTo(6);
            assertThat(log.highWatermark()).isZero();
            assertThat(offsets(log.readReplica(0, 1 << 20))).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
            assertThat(log.readCommitted(0, 1 << 20)).isEmpty();

            log.updateHighWatermark(4);

            assertThat(offsets(log.readCommitted(0, 1 << 20))).containsExactly(0L, 1L, 2L, 3L);
            assertThat(log.readCommitted(4, 1 << 20)).isEmpty();
            assertThatThrownBy(() -> log.readReplica(7, 1024))
                    .isInstanceOf(OffsetOutOfRangeException.class);
        }
    }

    @Test
    void rollsSegmentsAtTheConfiguredSizeAndReadsAcrossThem() throws IOException {
        StorageProperties properties = properties(100, 16, 0, 0);
        try (PartitionLog log = open(properties, ORDERS)) {
            for (int i = 0; i < 8; i++) {
                log.append(1, batch(i, 1));
            }

            assertThat(log.segmentCount()).isGreaterThan(1);
            assertThat(logFiles(log.directory())).hasSize(log.segmentCount());
            assertThat(offsets(log.readReplica(0, 1 << 20)))
                    .containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L);
            assertThat(offsets(log.readReplica(3, 1 << 20)))
                    .containsExactly(3L, 4L, 5L, 6L, 7L);
        }
    }

    @Test
    void batchLargerThanSegmentThresholdOccupiesItsOwnSegment() {
        StorageProperties properties = properties(50, 16, 0, 0);
        try (PartitionLog log = open(properties, new TopicPartition("orders-large", 0))) {
            AppendResult first = log.append(1, batch(1, 1));
            AppendResult second = log.append(1, batch(2, 1));

            assertThat(first.baseOffset()).isZero();
            assertThat(second.baseOffset()).isEqualTo(1);
            assertThat(log.segmentCount()).isEqualTo(2);
            assertThat(offsets(log.readReplica(0, 1 << 20))).containsExactly(0L, 1L);
        }
    }

    @Test
    void writesSparseIndexEntriesAtTheConfiguredStride() throws IOException {
        TopicPartition sparseTopic = new TopicPartition("orders-sparse", 0);
        StorageProperties sparse = properties(1 << 20, 10_000, 0, 0);
        try (PartitionLog log = open(sparse, sparseTopic)) {
            for (int i = 0; i < 4; i++) {
                log.append(1, batch(i, 1));
            }
            assertThat(indexFile(log.directory())).isNotNull();
            assertThat(Files.size(indexFile(log.directory()))).isEqualTo(12);
        }

        TopicPartition denseTopic = new TopicPartition("orders-dense", 0);
        StorageProperties dense = properties(1 << 20, 1, 0, 0);
        try (PartitionLog log = open(dense, denseTopic)) {
            for (int i = 0; i < 4; i++) {
                log.append(1, batch(i, 1));
            }
            assertThat(Files.size(indexFile(log.directory()))).isEqualTo(4 * 12);
            ByteBuffer first = ByteBuffer.wrap(Files.readAllBytes(indexFile(log.directory())));
            assertThat(first.getInt()).isZero();
            assertThat(first.getLong()).isZero();
        }

        // Stride slightly larger than one batch: index batches 1 and 3, not every batch. This
        // catches a regression where the counter is not reset after writing an index entry.
        int batchBytes = LogBatchFormat.encode(0, 1, batch(0, 1)).bytes().length;
        TopicPartition stridedTopic = new TopicPartition("orders-strided", 0);
        StorageProperties strided = properties(1 << 20, batchBytes + 1, 0, 0);
        try (PartitionLog log = open(strided, stridedTopic)) {
            for (int i = 0; i < 4; i++) {
                log.append(1, batch(i, 1));
            }
            assertThat(Files.size(indexFile(log.directory()))).isEqualTo(2 * 12);
        }
    }

    @Test
    void recoversFromAPartialTailAndRebuildsTheIndex() throws IOException {
        StorageProperties properties = properties(1 << 20, 16, 0, 0);
        Path logFile;
        Path indexFile;
        long validSize;
        try (PartitionLog log = open(properties, ORDERS)) {
            for (int i = 0; i < 3; i++) {
                log.append(1, batch(i, 1));
            }
            logFile = latestFile(log.directory(), ".log");
            indexFile = latestFile(log.directory(), ".index");
            validSize = Files.size(logFile);
        }

        Files.write(logFile, new byte[] {1, 2, 3, 4, 5}, StandardOpenOption.APPEND);
        Files.write(indexFile, new byte[] {9, 9, 9}, StandardOpenOption.TRUNCATE_EXISTING);

        try (PartitionLog recovered = open(properties, ORDERS)) {
            assertThat(recovered.logEndOffset()).isEqualTo(3);
            assertThat(offsets(recovered.readReplica(0, 1 << 20))).containsExactly(0L, 1L, 2L);
            assertThat(Files.size(logFile)).isEqualTo(validSize);
            long indexSize = Files.size(indexFile);
            assertThat(indexSize).isPositive();
            assertThat(indexSize % 12).isZero();
        }
    }

    @Test
    void truncatesACrcCorruptTailAndPreservesValidBatches() throws IOException {
        StorageProperties properties = properties(1 << 20, 16, 0, 0);
        Path logFile;
        try (PartitionLog log = open(properties, ORDERS)) {
            for (int i = 0; i < 3; i++) {
                log.append(1, batch(i, 1));
            }
            logFile = latestFile(log.directory(), ".log");
        }

        try (FileChannel channel = FileChannel.open(logFile, StandardOpenOption.READ,
                StandardOpenOption.WRITE)) {
            long last = channel.size() - 1;
            ByteBuffer one = ByteBuffer.allocate(1);
            channel.read(one, last);
            one.flip();
            byte original = one.get();
            one.clear();
            one.put((byte) (original ^ 0xFF));
            one.flip();
            channel.write(one, last);
            channel.force(true);
        }

        try (PartitionLog recovered = open(properties, ORDERS)) {
            assertThat(recovered.logEndOffset()).isEqualTo(2);
            assertThat(offsets(recovered.readReplica(0, 1 << 20))).containsExactly(0L, 1L);
        }
    }

    @Test
    void truncatesOnlyAtBatchBoundariesAndReusesTheResultingOffset() {
        StorageProperties properties = properties(1 << 20, 16, 0, 0);
        try (PartitionLog log = open(properties, ORDERS)) {
            for (int i = 0; i < 3; i++) {
                log.append(1, batch(i, 2));
            }

            log.truncateTo(4);
            assertThat(log.logEndOffset()).isEqualTo(4);
            assertThat(offsets(log.readReplica(0, 1 << 20))).containsExactly(0L, 1L, 2L, 3L);
            assertThatThrownBy(() -> log.truncateTo(3)).isInstanceOf(StorageException.class);

            AppendResult afterTruncate = log.append(2, batch(9, 1));
            assertThat(afterTruncate.baseOffset()).isEqualTo(4);
            assertThat(log.logEndOffset()).isEqualTo(5);

            log.truncateTo(0);
            assertThat(log.logEndOffset()).isZero();
            assertThat(log.segmentCount()).isOne();
            assertThat(log.append(2, batch(10, 1)).baseOffset()).isZero();
        }
    }

    @Test
    void retentionDeletesOnlyClosedEligibleSegments() {
        StorageProperties ageBased = properties(100, 16, 1, 0);
        try (PartitionLog log = open(ageBased, new TopicPartition("orders-age", 0))) {
            for (int i = 0; i < 6; i++) {
                log.append(1, batch(i, 1));
            }
            log.updateHighWatermark(log.logEndOffset());
            int deleted = log.applyRetention(
                    System.currentTimeMillis() + 60_000, log.logEndOffset());

            assertThat(deleted).isGreaterThanOrEqualTo(5);
            assertThat(log.segmentCount()).isOne();
            assertThat(log.earliestOffset()).isEqualTo(5);
            assertThat(offsets(log.readReplica(5, 1 << 20))).containsExactly(5L);
            assertThatThrownBy(() -> log.readReplica(0, 1024))
                    .isInstanceOf(OffsetOutOfRangeException.class);
        }

        StorageProperties sizeBased = properties(100, 16, 0, 1);
        try (PartitionLog log = open(sizeBased, new TopicPartition("orders-size", 0))) {
            for (int i = 0; i < 4; i++) {
                log.append(1, batch(i, 1));
            }
            log.updateHighWatermark(log.logEndOffset());
            assertThat(log.applyRetention(System.currentTimeMillis(), log.logEndOffset()))
                    .isGreaterThanOrEqualTo(3);
            assertThat(log.segmentCount()).isOne();
            assertThat(log.earliestOffset()).isEqualTo(3);
        }

        StorageProperties protectedByConsumer = properties(100, 16, 1, 0);
        try (PartitionLog log = open(protectedByConsumer, new TopicPartition("orders-protected", 0))) {
            for (int i = 0; i < 3; i++) {
                log.append(1, batch(i, 1));
            }
            log.updateHighWatermark(log.logEndOffset());
            assertThat(log.applyRetention(System.currentTimeMillis() + 60_000, 0)).isZero();
            assertThat(log.segmentCount()).isEqualTo(3);
        }

        StorageProperties uncommitted = properties(100, 16, 1, 0);
        try (PartitionLog log = open(uncommitted, new TopicPartition("orders-uncommitted", 0))) {
            for (int i = 0; i < 3; i++) {
                log.append(1, batch(i, 1));
            }
            // HW is still 0, so no segment may be treated as retention-eligible even though the
            // caller passed LEO as the retention bound.
            assertThat(log.applyRetention(System.currentTimeMillis() + 60_000, log.logEndOffset()))
                    .isZero();
            assertThat(log.segmentCount()).isEqualTo(3);
        }
    }

    @Test
    void internalTopicsUseTheSameSegmentLayoutAndRecoveryPath() throws IOException {
        StorageProperties properties = properties(1 << 20, 16, 0, 0);
        TopicPartition offsets = new TopicPartition("__consumer_offsets", 0);

        try (LogManager manager = new LogManager(properties)) {
            PartitionLog log = manager.getOrCreate(offsets);
            log.append(1, batch(1, 2));

            Path directory = manager.partitionDirectory(offsets);
            assertThat(directory.getFileName().toString()).isEqualTo("__consumer_offsets-0");
            assertThat(logFiles(directory)).hasSize(1);
            assertThat(indexFile(directory)).isNotNull();
            assertThat(manager.listPartitions()).containsExactly(offsets);
        }

        try (LogManager reopened = new LogManager(properties)) {
            PartitionLog log = reopened.getOrCreate(offsets);
            assertThat(log.logEndOffset()).isEqualTo(2);
            assertThat(offsets(log.readReplica(0, 1 << 20))).containsExactly(0L, 1L);
        }
    }

    @Test
    void preservesNullAndEmptyKeysAndValues() {
        StorageProperties properties = properties(1 << 20, 16, 0, 0);
        try (PartitionLog log = open(properties, ORDERS)) {
            log.append(1, List.of(
                    new RecordInput(null, new byte[0], 1),
                    new RecordInput(new byte[0], null, 2)));

            List<LogRecord> records = log.readReplica(0, 1 << 20);
            assertThat(records).hasSize(2);
            assertThat(records.get(0).key()).isNull();
            assertThat(records.get(0).value()).isEmpty();
            assertThat(records.get(1).key()).isEmpty();
            assertThat(records.get(1).value()).isNull();
        }
    }

    @Test
    void rejectsEmptyBatches() {
        StorageProperties properties = properties(1 << 20, 16, 0, 0);
        try (PartitionLog log = open(properties, ORDERS)) {
            assertThatThrownBy(() -> log.append(1, List.of()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> log.append(1, null))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private PartitionLog open(StorageProperties properties, TopicPartition topicPartition) {
        return PartitionLog.open(
                topicPartition,
                tempDir.resolve(topicPartition.directoryName()),
                properties);
    }

    private StorageProperties properties(
            long segmentMaxBytes, int indexIntervalBytes, long retentionMs, long retentionBytes) {
        StorageProperties properties = new StorageProperties();
        properties.setDataDir(tempDir.resolve("data"));
        properties.setSegmentMaxBytes(segmentMaxBytes);
        properties.setIndexIntervalBytes(indexIntervalBytes);
        properties.setRetentionMs(retentionMs);
        properties.setRetentionBytes(retentionBytes);
        properties.validate();
        return properties;
    }

    private static List<RecordInput> batch(int seed, int count) {
        List<RecordInput> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(new RecordInput(
                    ("key-" + seed + "-" + i).getBytes(StandardCharsets.UTF_8),
                    ("value-" + seed + "-" + i + "-" + "x".repeat(32))
                            .getBytes(StandardCharsets.UTF_8),
                    1_000L + seed * 10 + i));
        }
        return records;
    }

    private static List<Long> offsets(List<LogRecord> records) {
        return records.stream().map(LogRecord::offset).toList();
    }

    private static List<Path> logFiles(Path directory) throws IOException {
        try (Stream<Path> paths = Files.list(directory)) {
            return paths.filter(path -> path.getFileName().toString().endsWith(".log")).toList();
        }
    }

    private static Path indexFile(Path directory) throws IOException {
        try (Stream<Path> paths = Files.list(directory)) {
            return paths.filter(path -> path.getFileName().toString().endsWith(".index"))
                    .findFirst()
                    .orElse(null);
        }
    }

    private static Path latestFile(Path directory, String suffix) throws IOException {
        try (Stream<Path> paths = Files.list(directory)) {
            return paths.filter(path -> path.getFileName().toString().endsWith(suffix))
                    .max(Comparator.comparing(path -> path.getFileName().toString()))
                    .orElseThrow();
        }
    }
}
