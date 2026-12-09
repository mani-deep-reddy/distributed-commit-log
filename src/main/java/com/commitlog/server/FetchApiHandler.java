package com.commitlog.server;

import com.commitlog.admin.BrokerMetrics;
import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.replication.ReplicaRole;
import com.commitlog.replication.ReplicationException;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.replica.PartitionReplica;
import com.commitlog.storage.LogRecord;
import com.commitlog.storage.OffsetOutOfRangeException;
import com.commitlog.storage.TopicPartition;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Fetch;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Consumer fetch branch of the TCP router.
 *
 * <p>Only the partition leader serves consumer reads and only records below the high watermark are
 * returned. A known partition hosted here as a follower answers
 * {@link ErrorCode#NOT_LEADER_FOR_PARTITION} with the current high watermark so the client can
 * refresh metadata.</p>
 */
public final class FetchApiHandler {

    private final ClusterMetadata metadata;
    private final ReplicationManager replication;
    private final BrokerMetrics metrics;
    private final int localBrokerId;
    private final int maxFetchBytes;

    public FetchApiHandler(
            ClusterMetadata metadata,
            ReplicationManager replication,
            BrokerMetrics metrics,
            int localBrokerId,
            int maxFetchBytes) {
        if (maxFetchBytes <= 0) {
            throw new IllegalArgumentException("maxFetchBytes must be > 0");
        }
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.replication = Objects.requireNonNull(replication, "replication");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.localBrokerId = localBrokerId;
        this.maxFetchBytes = maxFetchBytes;
    }

    public Fetch.Response handle(Fetch.Request request) {
        Objects.requireNonNull(request, "request");
        if (request.partitionId() < 0) {
            return new Fetch.Response(
                    ErrorCode.INVALID_REQUEST, request.topic(), request.partitionId(), 0L, List.of());
        }
        Optional<ClusterMetadata.TopicMetadata> topic = metadata.topic(request.topic());
        if (topic.isEmpty() || request.partitionId() >= topic.get().partitionCount()) {
            return new Fetch.Response(
                    ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                    request.topic(),
                    request.partitionId(),
                    0L,
                    List.of());
        }

        TopicPartition topicPartition = new TopicPartition(request.topic(), request.partitionId());
        Optional<PartitionReplica> found = replication.get(topicPartition);
        if (found.isEmpty()) {
            return new Fetch.Response(
                    ErrorCode.NOT_LEADER_FOR_PARTITION,
                    request.topic(),
                    request.partitionId(),
                    0L,
                    List.of());
        }

        PartitionReplica replica = found.get();
        long highWatermark = replica.highWatermark();
        if (replica.role() != ReplicaRole.LEADER || replica.leaderId() != localBrokerId) {
            return new Fetch.Response(
                    ErrorCode.NOT_LEADER_FOR_PARTITION,
                    request.topic(),
                    request.partitionId(),
                    highWatermark,
                    List.of());
        }

        try {
            // The request bound is client-controlled; cap it at the broker's configured maximum so
            // one connection cannot force an unbounded materialization of the log.
            int boundedMaxBytes = Math.min(request.maxBytes(), maxFetchBytes);
            List<LogRecord> records =
                    replica.fetchCommitted(request.fetchOffset(), boundedMaxBytes);
            List<Fetch.Record> wireRecords = records.stream()
                    .map(record -> new Fetch.Record(
                            record.offset(), record.timestampMs(),
                            record.key(), record.value()))
                    .toList();
            metrics.fetchCompleted(
                    request.topic(), request.partitionId(), "consumer", bytes(records));
            return new Fetch.Response(
                    ErrorCode.NONE,
                    request.topic(),
                    request.partitionId(),
                    replica.highWatermark(),
                    wireRecords);
        } catch (OffsetOutOfRangeException e) {
            return new Fetch.Response(
                    ErrorCode.OFFSET_OUT_OF_RANGE,
                    request.topic(),
                    request.partitionId(),
                    highWatermark,
                    List.of());
        } catch (ReplicationException.NotLeader e) {
            return new Fetch.Response(
                    ErrorCode.NOT_LEADER_FOR_PARTITION,
                    request.topic(),
                    request.partitionId(),
                    highWatermark,
                    List.of());
        }
    }

    static long bytes(List<LogRecord> records) {
        long total = 0;
        for (LogRecord record : records) {
            total += record.key() == null ? 0 : record.key().length;
            total += record.value() == null ? 0 : record.value().length;
        }
        return total;
    }
}
