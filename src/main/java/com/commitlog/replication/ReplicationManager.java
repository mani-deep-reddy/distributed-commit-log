package com.commitlog.replication;

import com.commitlog.replication.replica.PartitionReplica;
import com.commitlog.storage.LogManager;
import com.commitlog.storage.TopicPartition;
import com.commitlog.storage.log.PartitionLog;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Registry that wires storage logs to replication state for each assigned partition.
 *
 * <p>A broker should create exactly one {@link PartitionReplica} per partition it hosts. The
 * replication layer never opens files directly; {@link LogManager} owns the partition directories,
 * segments, and recovery, so internal topics follow the same path.</p>
 */
public final class ReplicationManager implements AutoCloseable {

    private final LogManager logManager;
    private final ReplicationProperties properties;
    private final Map<TopicPartition, PartitionReplica> replicas = new ConcurrentHashMap<>();

    public ReplicationManager(LogManager logManager, ReplicationProperties properties) {
        this.logManager = logManager;
        this.properties = properties;
        properties.validate();
    }

    public LogManager logManager() {
        return logManager;
    }

    public ReplicationProperties properties() {
        return properties;
    }

    /** Create this broker's leader replica using the configured {@code replica-id}. */
    public PartitionReplica createLeader(
            TopicPartition topicPartition, int leaderEpoch, Set<Integer> assignedReplicas) {
        return createLeader(topicPartition, properties.getReplicaId(), leaderEpoch, assignedReplicas);
    }

    /** Create this broker's leader replica for a partition. */
    public synchronized PartitionReplica createLeader(
            TopicPartition topicPartition,
            int leaderId,
            int leaderEpoch,
            Set<Integer> assignedReplicas) {
        requireUnassigned(topicPartition);
        PartitionLog log = logManager.getOrCreate(topicPartition);
        PartitionReplica replica =
                PartitionReplica.leader(log, properties, leaderId, leaderEpoch, assignedReplicas);
        register(topicPartition, replica);
        return replica;
    }

    /** Create this broker's follower replica using the configured {@code replica-id}. */
    public PartitionReplica createFollower(
            TopicPartition topicPartition,
            int leaderId,
            int leaderEpoch,
            Set<Integer> assignedReplicas) {
        return createFollower(
                topicPartition,
                properties.getReplicaId(),
                leaderId,
                leaderEpoch,
                assignedReplicas);
    }

    /** Create this broker's follower replica for a partition. */
    public synchronized PartitionReplica createFollower(
            TopicPartition topicPartition,
            int localReplicaId,
            int leaderId,
            int leaderEpoch,
            Set<Integer> assignedReplicas) {
        requireUnassigned(topicPartition);
        PartitionLog log = logManager.getOrCreate(topicPartition);
        PartitionReplica replica = PartitionReplica.follower(
                log, properties, localReplicaId, leaderId, leaderEpoch, assignedReplicas);
        register(topicPartition, replica);
        return replica;
    }

    public Optional<PartitionReplica> get(TopicPartition topicPartition) {
        return Optional.ofNullable(replicas.get(topicPartition));
    }

    public boolean isAssigned(TopicPartition topicPartition) {
        return replicas.containsKey(topicPartition);
    }

    public List<ReplicaStateSnapshot> snapshots() {
        return replicas.values().stream()
                .map(PartitionReplica::snapshot)
                .sorted((left, right) -> {
                    int topic = left.topicPartition().topic()
                            .compareTo(right.topicPartition().topic());
                    return topic != 0 ? topic : Integer.compare(
                            left.topicPartition().partition(),
                            right.topicPartition().partition());
                })
                .toList();
    }

    @Override
    public void close() {
        RuntimeException failure = null;
        for (PartitionReplica replica : replicas.values()) {
            try {
                replica.markOffline();
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        replicas.clear();
        try {
            logManager.close();
        } catch (RuntimeException e) {
            if (failure == null) {
                failure = e;
            } else {
                failure.addSuppressed(e);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void requireUnassigned(TopicPartition topicPartition) {
        if (replicas.containsKey(topicPartition)) {
            throw new IllegalStateException(
                    "Partition " + topicPartition + " is already assigned to this broker");
        }
    }

    private void register(TopicPartition topicPartition, PartitionReplica replica) {
        PartitionReplica previous = replicas.putIfAbsent(topicPartition, replica);
        if (previous != null) {
            throw new IllegalStateException(
                    "Partition " + topicPartition + " is already assigned to this broker");
        }
    }
}
