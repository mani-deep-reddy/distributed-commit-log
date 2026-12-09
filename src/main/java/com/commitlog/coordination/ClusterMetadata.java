package com.commitlog.coordination;

import com.commitlog.storage.TopicPartition;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory cluster metadata: broker membership, controller, topics, and partition leaders.
 *
 * <p>This slice owns the control-plane view used by coordinator routing and the admin API. Partition
 * logs themselves are still created lazily by the storage engine; topic creation here publishes
 * deterministic replica/ISR assignments so every broker in a future cluster can agree on leaders.
 * Slice 4 wires the multi-broker harness that shares this metadata across processes.</p>
 *
 * <p><strong>Assignment rule:</strong> partitions are assigned round-robin over the sorted broker
 * ids. Partition {@code p} is led by broker {@code sortedBrokers[p % brokerCount]} and replicated to
 * the next {@code replicationFactor - 1} brokers, with the full replica set starting in ISR.</p>
 */
public final class ClusterMetadata {

    /** Every new topic starts at leader epoch 1, matching the replication engine's contract. */
    public static final int INITIAL_LEADER_EPOCH = 1;

    public record PartitionMetadata(
            int partitionId,
            int leaderId,
            int leaderEpoch,
            List<Integer> replicaIds,
            List<Integer> isrIds) {

        public PartitionMetadata {
            if (partitionId < 0) {
                throw new IllegalArgumentException("partitionId must be >= 0");
            }
            replicaIds = List.copyOf(Objects.requireNonNull(replicaIds, "replicaIds"));
            isrIds = List.copyOf(Objects.requireNonNull(isrIds, "isrIds"));
        }
    }

    public record TopicMetadata(String name, List<PartitionMetadata> partitions) {

        public TopicMetadata {
            Objects.requireNonNull(name, "name");
            partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions"));
        }

        public int partitionCount() {
            return partitions.size();
        }
    }

    private final int localBrokerId;
    private final SortedSet<Integer> brokerIds = new TreeSet<>();
    private final ConcurrentHashMap<String, TopicMetadata> topics = new ConcurrentHashMap<>();

    private volatile int controllerId;

    public ClusterMetadata(int localBrokerId) {
        if (localBrokerId < 0) {
            throw new IllegalArgumentException("localBrokerId must be >= 0");
        }
        this.localBrokerId = localBrokerId;
        this.brokerIds.add(localBrokerId);
        this.controllerId = localBrokerId;
    }

    public int localBrokerId() {
        return localBrokerId;
    }

    public int controllerId() {
        return controllerId;
    }

    public boolean isLocalController() {
        return controllerId == localBrokerId;
    }

    /** Register another broker (used by cluster tests and Slice 4 bootstrap). */
    public synchronized void registerBroker(int brokerId) {
        if (brokerId < 0) {
            throw new IllegalArgumentException("brokerId must be >= 0");
        }
        brokerIds.add(brokerId);
        // The lowest broker id is the deterministic controller for v1.
        controllerId = brokerIds.first();
    }

    public synchronized Set<Integer> brokerIds() {
        return Set.copyOf(brokerIds);
    }

    public synchronized List<Integer> sortedBrokerIds() {
        return List.copyOf(brokerIds);
    }

    /** Remove a broker that left the cluster and move the controller to the lowest survivor. */
    public synchronized void removeBroker(int brokerId) {
        if (!brokerIds.remove(brokerId)) {
            return;
        }
        controllerId = brokerIds.isEmpty() ? -1 : brokerIds.first();
    }

    /** Update the controller id directly during a controlled failover. */
    public synchronized void setControllerId(int controllerId) {
        this.controllerId = controllerId;
    }

    /** Install a cluster-wide topic snapshot computed by the controller. */
    public synchronized void applyTopic(TopicMetadata topic) {
        Objects.requireNonNull(topic, "topic");
        topics.put(topic.name(), topic);
    }

    /**
     * Replace one partition's leader epoch and ISR in an existing topic.
     *
     * <p>Used by the harness after elections and by the metadata synchronizer as leaders shrink and
     * expand their ISR. Unknown topics/partitions are ignored rather than creating partial
     * metadata; the topic assignment is authoritative.</p>
     */
    public synchronized void updatePartitionState(
            String topicName,
            int partitionId,
            int leaderId,
            int leaderEpoch,
            List<Integer> isrIds) {
        TopicMetadata topic = topics.get(topicName);
        if (topic == null || partitionId < 0 || partitionId >= topic.partitionCount()) {
            return;
        }
        List<PartitionMetadata> partitions = new ArrayList<>(topic.partitions());
        PartitionMetadata previous = partitions.get(partitionId);
        partitions.set(partitionId, new PartitionMetadata(
                partitionId,
                leaderId,
                leaderEpoch,
                previous.replicaIds(),
                isrIds));
        topics.put(topicName, new TopicMetadata(topicName, partitions));
    }

    /**
     * Create a topic with strict validation. Duplicate names and replication factors larger than the
     * known cluster are rejected so the admin API can report a precise error.
     */
    public synchronized TopicMetadata createTopic(
            String name, int partitionCount, int replicationFactor) {
        validateTopicArguments(name, partitionCount, replicationFactor);
        if (topics.containsKey(name)) {
            throw new CoordinationException.TopicAlreadyExists(name);
        }
        if (replicationFactor > brokerIds.size()) {
            throw new IllegalArgumentException("replicationFactor " + replicationFactor
                    + " exceeds known brokers " + brokerIds.size());
        }
        TopicMetadata topic = buildTopic(name, partitionCount, replicationFactor);
        topics.put(name, topic);
        return topic;
    }

    /**
     * Create an internal topic if absent, clamping replication to the currently known brokers.
     * Used for {@code __consumer_offsets} so a single-broker developer run still boots.
     */
    public synchronized TopicMetadata createTopicIfAbsent(
            String name, int partitionCount, int replicationFactor) {
        validateTopicArguments(name, partitionCount, replicationFactor);
        TopicMetadata existing = topics.get(name);
        if (existing != null) {
            return existing;
        }
        int effectiveReplication = Math.min(replicationFactor, brokerIds.size());
        TopicMetadata topic = buildTopic(name, partitionCount, effectiveReplication);
        topics.put(name, topic);
        return topic;
    }

    public Optional<TopicMetadata> topic(String name) {
        return Optional.ofNullable(topics.get(name));
    }

    public List<TopicMetadata> topics() {
        return topics.values().stream()
                .sorted((left, right) -> left.name().compareTo(right.name()))
                .toList();
    }

    /** Number of partitions for assignment; unknown topics contribute zero partitions. */
    public int partitionCount(String topic) {
        TopicMetadata metadata = topics.get(topic);
        return metadata == null ? 0 : metadata.partitionCount();
    }

    public OptionalInt partitionLeader(TopicPartition topicPartition) {
        Objects.requireNonNull(topicPartition, "topicPartition");
        TopicMetadata metadata = topics.get(topicPartition.topic());
        if (metadata == null || topicPartition.partition() >= metadata.partitionCount()) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(metadata.partitions().get(topicPartition.partition()).leaderId());
    }

    private TopicMetadata buildTopic(String name, int partitionCount, int replicationFactor) {
        List<Integer> brokers = new ArrayList<>(brokerIds);
        List<PartitionMetadata> partitions = new ArrayList<>(partitionCount);
        for (int partitionId = 0; partitionId < partitionCount; partitionId++) {
            int leaderIndex = partitionId % brokers.size();
            List<Integer> replicas = new ArrayList<>(replicationFactor);
            for (int replica = 0; replica < replicationFactor; replica++) {
                replicas.add(brokers.get((leaderIndex + replica) % brokers.size()));
            }
            partitions.add(new PartitionMetadata(
                    partitionId,
                    brokers.get(leaderIndex),
                    INITIAL_LEADER_EPOCH,
                    replicas,
                    replicas));
        }
        return new TopicMetadata(name, partitions);
    }

    private static void validateTopicArguments(
            String name, int partitionCount, int replicationFactor) {
        Objects.requireNonNull(name, "name");
        // Reuse TopicPartition's path-safe name validation so metadata cannot name an unsafe log dir.
        new TopicPartition(name, 0);
        if (partitionCount <= 0) {
            throw new IllegalArgumentException("partitionCount must be > 0");
        }
        if (replicationFactor <= 0) {
            throw new IllegalArgumentException("replicationFactor must be > 0");
        }
    }
}
