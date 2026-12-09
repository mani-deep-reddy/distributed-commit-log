package com.commitlog.server;

import com.commitlog.admin.BrokerMetrics;
import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.replication.ReplicaRole;
import com.commitlog.replication.ReplicaStateSnapshot;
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
 * Follower replication fetch branch of the TCP router.
 *
 * <p>Replica fetches may read up to the leader LEO (including the uncommitted tail) so a follower
 * can catch up before the high watermark advances. The response always carries the leader epoch,
 * HW, and LEO, including error responses, so a follower can align or truncate without another
 * round trip.</p>
 */
public final class ReplicaFetchApiHandler {

    private final ClusterMetadata metadata;
    private final ReplicationManager replication;
    private final BrokerMetrics metrics;
    private final int localBrokerId;
    private final int maxFetchBytes;

    public ReplicaFetchApiHandler(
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

    public Fetch.ReplicaFetchResponse handle(Fetch.ReplicaFetchRequest request) {
        Objects.requireNonNull(request, "request");
        Optional<ClusterMetadata.TopicMetadata> topic = metadata.topic(request.topic());
        if (request.partitionId() < 0
                || topic.isEmpty()
                || request.partitionId() >= topic.get().partitionCount()) {
            return error(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, 0, 0L, 0L, List.of());
        }

        TopicPartition topicPartition = new TopicPartition(request.topic(), request.partitionId());
        // The controller-computed epoch is authoritative for fencing. A paused old leader can
        // therefore reject an epoch-1 replica fetch after an epoch-2 election, even before its
        // local replica has been aligned.
        ClusterMetadata.PartitionMetadata partitionMetadata =
                topic.get().partitions().get(request.partitionId());
        if (request.leaderEpoch() != partitionMetadata.leaderEpoch()) {
            Optional<PartitionReplica> current = replication.get(topicPartition);
            ReplicaStateSnapshot snapshot = current.map(PartitionReplica::snapshot).orElse(null);
            return error(
                    ErrorCode.FENCED_LEADER_EPOCH,
                    partitionMetadata.leaderEpoch(),
                    snapshot == null ? 0L : snapshot.highWatermark(),
                    snapshot == null ? 0L : snapshot.logEndOffset(),
                    List.of());
        }
        if (partitionMetadata.leaderId() != localBrokerId) {
            Optional<PartitionReplica> current = replication.get(topicPartition);
            ReplicaStateSnapshot snapshot = current.map(PartitionReplica::snapshot).orElse(null);
            return error(
                    ErrorCode.NOT_LEADER_FOR_PARTITION,
                    partitionMetadata.leaderEpoch(),
                    snapshot == null ? 0L : snapshot.highWatermark(),
                    snapshot == null ? 0L : snapshot.logEndOffset(),
                    List.of());
        }

        Optional<PartitionReplica> found = replication.get(topicPartition);
        if (found.isEmpty()) {
            return error(ErrorCode.NOT_LEADER_FOR_PARTITION, request.leaderEpoch(), 0L, 0L, List.of());
        }

        PartitionReplica replica = found.get();
        ReplicaStateSnapshot snapshot = replica.snapshot();
        if (snapshot.role() != ReplicaRole.LEADER || snapshot.leaderId() != localBrokerId) {
            return error(
                    ErrorCode.NOT_LEADER_FOR_PARTITION,
                    snapshot.leaderEpoch(),
                    snapshot.highWatermark(),
                    snapshot.logEndOffset(),
                    List.of());
        }

        try {
            // A follower is not trusted to request more than the broker's configured fetch cap.
            int boundedMaxBytes = Math.min(request.maxBytes(), maxFetchBytes);
            PartitionReplica.ReplicaFetchResult result = replica.fetchReplica(
                    request.replicaId(),
                    request.leaderEpoch(),
                    request.fetchOffset(),
                    boundedMaxBytes);
            List<Fetch.Record> records = result.records().stream()
                    .map(record -> new Fetch.Record(
                            record.offset(), record.timestampMs(), record.key(), record.value()))
                    .toList();
            metrics.fetchCompleted(
                    request.topic(), request.partitionId(), "replica", bytes(result.records()));
            return new Fetch.ReplicaFetchResponse(
                    ErrorCode.NONE,
                    result.leaderEpoch(),
                    result.highWatermark(),
                    result.leaderLogEndOffset(),
                    records);
        } catch (ReplicationException.FencedLeaderEpoch e) {
            ReplicaStateSnapshot current = replica.snapshot();
            return error(
                    ErrorCode.FENCED_LEADER_EPOCH,
                    e.currentEpoch(),
                    current.highWatermark(),
                    current.logEndOffset(),
                    List.of());
        } catch (OffsetOutOfRangeException e) {
            ReplicaStateSnapshot current = replica.snapshot();
            return error(
                    ErrorCode.OFFSET_OUT_OF_RANGE,
                    current.leaderEpoch(),
                    current.highWatermark(),
                    current.logEndOffset(),
                    List.of());
        } catch (ReplicationException.NotLeader e) {
            ReplicaStateSnapshot current = replica.snapshot();
            return error(
                    ErrorCode.NOT_LEADER_FOR_PARTITION,
                    current.leaderEpoch(),
                    current.highWatermark(),
                    current.logEndOffset(),
                    List.of());
        } catch (IllegalArgumentException e) {
            ReplicaStateSnapshot current = replica.snapshot();
            return error(
                    ErrorCode.INVALID_REQUEST,
                    current.leaderEpoch(),
                    current.highWatermark(),
                    current.logEndOffset(),
                    List.of());
        }
    }

    private static Fetch.ReplicaFetchResponse error(
            ErrorCode errorCode, int leaderEpoch, long highWatermark, long leaderLeo,
            List<Fetch.Record> records) {
        return new Fetch.ReplicaFetchResponse(
                errorCode, leaderEpoch, highWatermark, leaderLeo, records);
    }

    private static long bytes(List<LogRecord> records) {
        long total = 0;
        for (LogRecord record : records) {
            total += record.key() == null ? 0 : record.key().length;
            total += record.value() == null ? 0 : record.value().length;
        }
        return total;
    }
}
