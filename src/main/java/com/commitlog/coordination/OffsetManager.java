package com.commitlog.coordination;

import com.commitlog.storage.LogManager;
import com.commitlog.storage.LogRecord;
import com.commitlog.storage.RecordInput;
import com.commitlog.storage.TopicPartition;
import com.commitlog.storage.log.PartitionLog;
import com.commitlog.wire.WireReader;
import com.commitlog.wire.WireWriter;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Durable consumer-offset storage backed by the internal {@code __consumer_offsets} topic.
 *
 * <p>Each commit appends one record keyed by {@code (groupId, topic, partitionId)}; the value holds
 * {@code (nextOffset, generationId, timestampMs)}. The newest record wins during hydration, so
 * startup and coordinator takeover rebuild the fast in-memory cache purely from the log.</p>
 *
 * <p><strong>Durability:</strong> a commit returns only after the local leader append succeeds.
 * Followers replicate the internal offsets partitions through the same {@code ReplicaFetch} path
 * as user topics, so the record layout stays identical across leader and follower logs.</p>
 *
 * <p><strong>Ordering:</strong> commits for one internal partition are serialized while appending
 * and updating the cache, so cache reads never regress behind the log because of a thread race.</p>
 */
public final class OffsetManager {

    /** Internal topic name; user topics and internal topics share the same storage layout. */
    public static final String TOPIC_NAME = "__consumer_offsets";

    private static final int LEADER_EPOCH = 1;
    private static final int READ_CHUNK_BYTES = 1 << 20;

    private final LogManager logManager;
    private final CoordinatorRouter router;
    private final Object[] partitionLocks;
    private final Map<OffsetKey, CommittedOffset> cache = new ConcurrentHashMap<>();
    private volatile Consumer<CommittedOffset> commitListener = committed -> { };

    /**
     * Hydrate from the internal offsets log. Must run before this manager serves requests; the
     * Spring configuration creates the bean during startup, and tests construct it before use.
     */
    public OffsetManager(
            LogManager logManager,
            CoordinatorRouter router,
            CoordinationProperties properties) {
        Objects.requireNonNull(properties, "properties").validate();
        this.logManager = Objects.requireNonNull(logManager, "logManager");
        this.router = Objects.requireNonNull(router, "router");
        this.partitionLocks = new Object[router.offsetsTopicPartitions()];
        for (int partition = 0; partition < partitionLocks.length; partition++) {
            partitionLocks[partition] = new Object();
        }
        hydrate();
    }

    /** Append a commit and only then publish it to the in-memory cache. */
    public void commit(
            String groupId,
            String topic,
            int partitionId,
            int generationId,
            long nextOffset,
            long timestampMs) {
        OffsetKey key = new OffsetKey(groupId, topic, partitionId);
        CommittedOffset committed = new CommittedOffset(
                groupId, topic, partitionId, nextOffset, generationId, timestampMs);
        int offsetsPartition = router.offsetPartition(groupId);
        synchronized (partitionLocks[offsetsPartition]) {
            appendRecord(offsetsPartition, key, committed);
            cache.put(key, committed);
        }
        commitListener.accept(committed);
    }

    /** Observe durable commits (used to register consumer-lag gauges). */
    public void setCommitListener(Consumer<CommittedOffset> listener) {
        this.commitListener = listener == null ? committed -> { } : listener;
    }

    /**
     * Re-read local offsets logs and merge the newest records into the cache.
     *
     * <p>The cluster harness calls this after a coordinator failover so a replica that was a
     * follower at startup sees all records replicated since then.</p>
     */
    public void refresh() {
        hydrate();
    }

    public Optional<CommittedOffset> lookup(String groupId, String topic, int partitionId) {
        return Optional.ofNullable(cache.get(new OffsetKey(groupId, topic, partitionId)));
    }

    /** All latest offsets for one group, sorted for stable admin output. */
    public List<CommittedOffset> offsetsFor(String groupId) {
        return cache.values().stream()
                .filter(offset -> offset.groupId().equals(groupId))
                .sorted(Comparator
                        .comparing(CommittedOffset::topic)
                        .thenComparingInt(CommittedOffset::partitionId))
                .toList();
    }

    private void appendRecord(int offsetsPartition, OffsetKey key, CommittedOffset committed) {
        TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, offsetsPartition);
        PartitionLog log = logManager.getOrCreate(topicPartition);
        log.append(LEADER_EPOCH, List.of(new RecordInput(
                encodeKey(key), encodeValue(committed), committed.timestampMs())));
    }

    private void hydrate() {
        List<TopicPartition> internalPartitions = logManager.listPartitions().stream()
                .filter(partition -> partition.topic().equals(TOPIC_NAME))
                .toList();
        for (TopicPartition topicPartition : internalPartitions) {
            PartitionLog log = logManager.getOrCreate(topicPartition);
            long nextOffset = log.earliestOffset();
            while (nextOffset < log.logEndOffset()) {
                List<LogRecord> records = log.readReplica(nextOffset, READ_CHUNK_BYTES);
                if (records.isEmpty()) {
                    break;
                }
                for (LogRecord record : records) {
                    hydrateRecord(record);
                }
                nextOffset = records.get(records.size() - 1).offset() + 1;
            }
        }
    }

    private void hydrateRecord(LogRecord record) {
        try {
            OffsetKey key = decodeKey(record.key());
            CommittedOffset committed = decodeValue(key, record.value());
            if (!key.equals(committedKey(committed))) {
                throw new IllegalStateException("Offset record key/value disagree");
            }
            cache.put(key, committed);
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                    "Corrupt offset record at offset " + record.offset() + ": " + e.getMessage(), e);
        }
    }

    private static OffsetKey committedKey(CommittedOffset committed) {
        return new OffsetKey(committed.groupId(), committed.topic(), committed.partitionId());
    }

    private static byte[] encodeKey(OffsetKey key) {
        return new WireWriter()
                .writeString(key.groupId())
                .writeString(key.topic())
                .writeInt32(key.partitionId())
                .toByteArray();
    }

    private static OffsetKey decodeKey(byte[] bytes) {
        WireReader reader = new WireReader(bytes);
        OffsetKey key = new OffsetKey(reader.readString(), reader.readString(), reader.readInt32());
        reader.requireFullyConsumed();
        return key;
    }

    /** Value order follows the LLD: committedOffset, generationId, timestampMs. */
    private static byte[] encodeValue(CommittedOffset committed) {
        return new WireWriter()
                .writeInt64(committed.offset())
                .writeInt32(committed.generationId())
                .writeInt64(committed.timestampMs())
                .toByteArray();
    }

    private static CommittedOffset decodeValue(OffsetKey key, byte[] bytes) {
        WireReader reader = new WireReader(bytes);
        CommittedOffset committed = new CommittedOffset(
                key.groupId(),
                key.topic(),
                key.partitionId(),
                reader.readInt64(),
                reader.readInt32(),
                reader.readInt64());
        reader.requireFullyConsumed();
        return committed;
    }

    private record OffsetKey(String groupId, String topic, int partitionId) {
    }
}
