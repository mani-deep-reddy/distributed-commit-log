package com.commitlog.storage;

import com.commitlog.storage.log.PartitionLog;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/**
 * Owns the broker's partition logs under {@code <commitlog.storage.data-dir>}.
 *
 * <p>Each {@link TopicPartition} maps to exactly one directory named {@code <topic>-<partitionId>}.
 * User topics and internal topics such as {@code __consumer_offsets} use the identical layout,
 * segment naming, CRC32 recovery, and retention rules; there is no special internal-topic store.</p>
 *
 * <p>Logs are opened lazily and cached for the broker lifetime. {@link #getOrCreate} is atomic per
 * partition; {@link #close()} is a lifecycle operation and must not race with new opens.</p>
 */
public final class LogManager implements AutoCloseable {

    private final StorageProperties properties;
    private final Path dataDir;
    private final Map<TopicPartition, PartitionLog> partitions = new ConcurrentHashMap<>();

    public LogManager(StorageProperties properties) {
        this.properties = properties;
        properties.validate();
        this.dataDir = properties.getDataDir().toAbsolutePath().normalize();
        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new StorageException("Unable to create data directory " + dataDir, e);
        }
    }

    public Path dataDir() {
        return dataDir;
    }

    /** Open or return the log for a partition, creating its directory and first segment if needed. */
    public PartitionLog getOrCreate(TopicPartition topicPartition) {
        return partitions.computeIfAbsent(topicPartition,
                key -> PartitionLog.open(key, partitionDirectory(key), properties));
    }

    public Optional<PartitionLog> get(TopicPartition topicPartition) {
        return Optional.ofNullable(partitions.get(topicPartition));
    }

    /** Resolve and validate a partition directory; topic names cannot escape the data directory. */
    public Path partitionDirectory(TopicPartition topicPartition) {
        Path directory = dataDir.resolve(topicPartition.directoryName()).normalize();
        if (!directory.startsWith(dataDir) || directory.equals(dataDir)) {
            throw new IllegalArgumentException(
                    "Partition directory escapes data directory: " + topicPartition);
        }
        return directory;
    }

    /**
     * Discover existing partition directories for startup recovery/admin inspection. Non-matching
     * directory names are ignored rather than treated as corrupt partitions.
     */
    public List<TopicPartition> listPartitions() {
        List<TopicPartition> result = new ArrayList<>();
        try (Stream<Path> children = Files.list(dataDir)) {
            for (Path child : children.filter(Files::isDirectory).toList()) {
                try {
                    result.add(TopicPartition.fromDirectoryName(child.getFileName().toString()));
                } catch (IllegalArgumentException ignored) {
                    // Not a partition directory (for example a broker marker directory).
                }
            }
        } catch (IOException e) {
            throw new StorageException("Unable to list partitions under " + dataDir, e);
        }
        result.sort((left, right) -> {
            int topic = left.topic().compareTo(right.topic());
            return topic != 0 ? topic : Integer.compare(left.partition(), right.partition());
        });
        return List.copyOf(result);
    }

    public int openPartitionCount() {
        return partitions.size();
    }

    @Override
    public void close() {
        StorageException failure = null;
        for (PartitionLog partition : partitions.values()) {
            try {
                partition.close();
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = new StorageException("Failed to close partition logs", e);
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        partitions.clear();
        if (failure != null) {
            throw failure;
        }
    }
}
