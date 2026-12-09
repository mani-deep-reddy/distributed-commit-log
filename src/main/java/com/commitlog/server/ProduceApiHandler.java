package com.commitlog.server;

import com.commitlog.admin.BrokerMetrics;
import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.replication.ProduceOutcome;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.replication.ReplicationException;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.replica.PartitionReplica;
import com.commitlog.storage.RecordInput;
import com.commitlog.storage.TopicPartition;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Produce;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Produce branch of the TCP router.
 *
 * <p>Routing rules:</p>
 * <ul>
 *   <li>Unknown topic/partition: {@link ErrorCode#UNKNOWN_TOPIC_OR_PARTITION}.</li>
 *   <li>Known partition that this broker does not lead: {@link ErrorCode#NOT_LEADER_FOR_PARTITION}.</li>
 *   <li>Stale {@code leaderEpoch}: {@link ErrorCode#FENCED_LEADER_EPOCH}.</li>
 * </ul>
 *
 * <p>Durability: {@code acks=-1} first verifies the active ISR satisfies
 * {@code min.insync.replicas}, appends, then waits for the high watermark to pass the batch end.
 * {@code acks=0/1} never wait; the connection layer suppresses the response for {@code acks=0}.</p>
 */
public final class ProduceApiHandler {

    private final ClusterMetadata metadata;
    private final ReplicationManager replication;
    private final BrokerMetrics metrics;
    private final int localBrokerId;

    public ProduceApiHandler(
            ClusterMetadata metadata,
            ReplicationManager replication,
            BrokerMetrics metrics,
            int localBrokerId) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.replication = Objects.requireNonNull(replication, "replication");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.localBrokerId = localBrokerId;
    }

    public Produce.Response handle(Produce.Request request) {
        Objects.requireNonNull(request, "request");
        long started = System.nanoTime();
        ErrorCode status = ErrorCode.NONE;
        try {
            if (request.partitionId() < 0 || request.records().isEmpty()) {
                status = ErrorCode.INVALID_REQUEST;
                return error(request, status, currentEpoch(request));
            }
            TopicPartition topicPartition = new TopicPartition(request.topic(), request.partitionId());
            Optional<ClusterMetadata.TopicMetadata> topic = metadata.topic(request.topic());
            if (topic.isEmpty() || request.partitionId() >= topic.get().partitionCount()) {
                status = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
                return error(request, status, request.leaderEpoch());
            }
            // Cluster metadata is the authority on epoch. Checking it before the local role lets a
            // paused/demoted old leader answer a stale-epoch retry with FENCED_LEADER_EPOCH instead
            // of a weaker NOT_LEADER signal.
            ClusterMetadata.PartitionMetadata partitionMetadata =
                    topic.get().partitions().get(request.partitionId());
            if (request.leaderEpoch() != partitionMetadata.leaderEpoch()) {
                status = ErrorCode.FENCED_LEADER_EPOCH;
                return error(request, status, partitionMetadata.leaderEpoch());
            }
            if (partitionMetadata.leaderId() != localBrokerId) {
                status = ErrorCode.NOT_LEADER_FOR_PARTITION;
                return error(request, status, partitionMetadata.leaderEpoch());
            }

            Optional<PartitionReplica> found = replication.get(topicPartition);
            if (found.isEmpty()) {
                status = ErrorCode.NOT_LEADER_FOR_PARTITION;
                return error(request, status, request.leaderEpoch());
            }
            PartitionReplica replica = found.get();
            ReplicaStateSnapshot snapshot = replica.snapshot();
            if (snapshot.role() != com.commitlog.replication.ReplicaRole.LEADER
                    || snapshot.leaderId() != localBrokerId) {
                status = ErrorCode.NOT_LEADER_FOR_PARTITION;
                return error(request, status, snapshot.leaderEpoch());
            }

            if (request.acks() == -1) {
                replica.requireMinInsyncReplicas();
            }
            List<RecordInput> records = request.records().stream()
                    .map(record -> new RecordInput(record.key(), record.value(), record.timestampMs()))
                    .toList();
            ProduceOutcome outcome =
                    replica.append(request.leaderEpoch(), request.producerId(),
                            request.baseSequence(), records);
            if (request.acks() == -1) {
                replica.awaitHighWatermark(
                        outcome.baseOffset() + outcome.recordCount(), request.timeoutMs());
            }
            return new Produce.Response(
                    ErrorCode.NONE,
                    request.topic(),
                    request.partitionId(),
                    outcome.baseOffset(),
                    outcome.recordCount(),
                    outcome.leaderEpoch());
        } catch (ReplicationException.FencedLeaderEpoch e) {
            status = ErrorCode.FENCED_LEADER_EPOCH;
            return error(request, status, e.currentEpoch());
        } catch (ReplicationException.NotLeader e) {
            status = ErrorCode.NOT_LEADER_FOR_PARTITION;
            return error(request, status, currentEpoch(request));
        } catch (ReplicationException.NotEnoughReplicas e) {
            status = ErrorCode.NOT_ENOUGH_REPLICAS;
            return error(request, status, currentEpoch(request));
        } catch (ReplicationException.AcksTimeout e) {
            status = ErrorCode.REQUEST_TIMED_OUT;
            return error(request, status, currentEpoch(request));
        } catch (ReplicationException.OutOfOrderSequence e) {
            status = ErrorCode.OUT_OF_ORDER_SEQUENCE;
            return error(request, status, currentEpoch(request));
        } catch (com.commitlog.storage.OffsetOutOfRangeException e) {
            status = ErrorCode.OFFSET_OUT_OF_RANGE;
            return error(request, status, currentEpoch(request));
        } catch (IllegalArgumentException e) {
            status = ErrorCode.INVALID_REQUEST;
            return error(request, status, request.leaderEpoch());
        } catch (RuntimeException e) {
            status = ErrorCode.UNKNOWN_SERVER_ERROR;
            return error(request, status, currentEpoch(request));
        } finally {
            metrics.produceCompleted(
                    request.topic(), request.partitionId(), request.acks(), status,
                    System.nanoTime() - started);
        }
    }

    private int currentEpoch(Produce.Request request) {
        if (request.partitionId() < 0) {
            return request.leaderEpoch();
        }
        try {
            return replication.get(new TopicPartition(request.topic(), request.partitionId()))
                    .map(replica -> replica.snapshot().leaderEpoch())
                    .orElse(request.leaderEpoch());
        } catch (IllegalArgumentException e) {
            return request.leaderEpoch();
        }
    }

    private static Produce.Response error(
            Produce.Request request, ErrorCode errorCode, int leaderEpoch) {
        // No offsets were assigned on the error path.
        return new Produce.Response(
                errorCode, request.topic(), request.partitionId(), -1L, 0, leaderEpoch);
    }
}
