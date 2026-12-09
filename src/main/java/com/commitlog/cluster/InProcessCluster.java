package com.commitlog.cluster;

import com.commitlog.client.BrokerClient;
import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.coordination.OffsetManager;
import com.commitlog.replication.ReplicaRole;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.replication.replica.PartitionReplica;
import com.commitlog.storage.TopicPartition;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Deterministic in-process 3-broker cluster for integration and chaos tests.
 *
 * <p>Each {@link BrokerNode} has its own broker id, storage directory, TCP listener, replication
 * state, coordination state, and meter registry. The harness plays the controller role: it owns
 * topic assignment broadcast, leader election on failure, ISR metadata synchronization, and
 * deterministic stop/pause/restart operations. This mirrors the v1 controller boundary without
 * inventing a controller wire protocol that the locked specs do not define.</p>
 *
 * <p>All operations that mutate cluster membership or assignments are synchronized. Tests should
 * use {@link #await(Duration, BooleanSupplier)} instead of sleeping so asynchronous replication and
 * ISR changes are observed deterministically.</p>
 */
public final class InProcessCluster implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(InProcessCluster.class);
    private static final long METADATA_SYNC_INTERVAL_MS = 25;

    private final Path rootDir;
    private final ClusterOptions options;
    private final BrokerEndpointRegistry endpoints = new BrokerEndpointRegistry();
    private final Map<Integer, BrokerNode> nodes = new ConcurrentHashMap<>();
    private final Set<Integer> live = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService metadataSyncScheduler;

    private volatile boolean closed;

    private InProcessCluster(Path rootDir, ClusterOptions options) {
        this.rootDir = rootDir.toAbsolutePath().normalize();
        this.options = Objects.requireNonNull(options, "options");
        try {
            Files.createDirectories(this.rootDir);
        } catch (IOException e) {
            throw new IllegalStateException("Unable to create cluster root " + this.rootDir, e);
        }
        this.metadataSyncScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "cluster-metadata-sync");
            thread.setDaemon(true);
            return thread;
        });
    }

    public static InProcessCluster start(Path rootDir, ClusterOptions options) {
        if (options.brokerCount() <= 0) {
            throw new IllegalArgumentException("brokerCount must be > 0");
        }
        InProcessCluster cluster = new InProcessCluster(rootDir, options);
        cluster.initialize();
        return cluster;
    }

    private void initialize() {
        List<Integer> ids = IntStream.range(0, options.brokerCount()).boxed().toList();
        for (int brokerId : ids) {
            BrokerNode node = new BrokerNode(
                    brokerId, rootDir.resolve("broker-" + brokerId), options, endpoints);
            nodes.put(brokerId, node);
        }
        // Every node must know the full member set before the first topic assignment is computed.
        for (BrokerNode node : nodes.values()) {
            for (int brokerId : ids) {
                node.metadata().registerBroker(brokerId);
            }
        }
        for (BrokerNode node : nodes.values()) {
            node.start();
            live.add(node.brokerId());
        }
        ensureInternalOffsetsTopic();
        metadataSyncScheduler.scheduleWithFixedDelay(
                this::syncMetadataSafely,
                METADATA_SYNC_INTERVAL_MS,
                METADATA_SYNC_INTERVAL_MS,
                TimeUnit.MILLISECONDS);
    }

    private void ensureInternalOffsetsTopic() {
        ClusterMetadata.TopicMetadata topic = controllerNode().metadata().createTopicIfAbsent(
                OffsetManager.TOPIC_NAME,
                options.offsetsTopicPartitions(),
                options.offsetsTopicReplicationFactor());
        broadcastTopic(topic);
        provisionTopic(topic);
    }

    /** Create a user topic on the controller and publish the assignment to every broker. */
    public synchronized ClusterMetadata.TopicMetadata createTopic(
            String name, int partitionCount, int replicationFactor) {
        requireOpen();
        ClusterMetadata.TopicMetadata topic = controllerNode().metadata()
                .createTopic(name, partitionCount, replicationFactor);
        broadcastTopic(topic);
        provisionTopic(topic);
        syncMetadata();
        return topic;
    }

    public int brokerCount() {
        return options.brokerCount();
    }

    public List<Integer> brokerIds() {
        return nodes.keySet().stream().sorted().toList();
    }

    public List<Integer> liveBrokerIds() {
        return live.stream().sorted().toList();
    }

    public int controllerId() {
        return controllerNode().metadata().controllerId();
    }

    public int port(int brokerId) {
        return requireNode(brokerId).port();
    }

    public BrokerNode node(int brokerId) {
        return requireNode(brokerId);
    }

    public BrokerClient client(int brokerId) {
        return requireNode(brokerId).client();
    }

    public BrokerClient anyClient() {
        return client(lowestLiveId());
    }

    public BrokerClient clientForLeader(String topic, int partition) {
        return client(leaderFor(topic, partition));
    }

    public int leaderFor(String topic, int partition) {
        ClusterMetadata.PartitionMetadata metadata =
                partitionMetadata(controllerNode().metadata(), topic, partition);
        return metadata.leaderId();
    }

    public int leaderEpoch(String topic, int partition) {
        return partitionMetadata(controllerNode().metadata(), topic, partition).leaderEpoch();
    }

    public List<Integer> isrFor(String topic, int partition) {
        return partitionMetadata(controllerNode().metadata(), topic, partition).isrIds();
    }

    public Optional<ReplicaStateSnapshot> snapshot(int brokerId, String topic, int partition) {
        return requireNode(brokerId).snapshot(new TopicPartition(topic, partition));
    }

    public Optional<ClusterMetadata.TopicMetadata> topic(String name) {
        return controllerNode().metadata().topic(name);
    }

    /** Broker that currently coordinates a group, derived exactly like the production router. */
    public int coordinatorFor(String groupId) {
        int offsetsPartition = Math.floorMod(groupId.hashCode(), options.offsetsTopicPartitions());
        return leaderFor(OffsetManager.TOPIC_NAME, offsetsPartition);
    }

    /** Run one replication tick on every live node, then refresh cluster metadata. */
    public synchronized void replicateAll() {
        for (int round = 0; round < 3; round++) {
            for (BrokerNode node : nodes.values()) {
                node.replicateOnce();
            }
            syncMetadata();
        }
    }

    /** Freeze or resume the background follower loops of every node. */
    public synchronized void pauseReplication() {
        for (BrokerNode node : nodes.values()) {
            node.setReplicationEnabled(false);
        }
    }

    public synchronized void resumeReplication() {
        for (BrokerNode node : nodes.values()) {
            node.setReplicationEnabled(true);
        }
    }

    public synchronized void pauseReplication(int brokerId) {
        requireNode(brokerId).setReplicationEnabled(false);
    }

    public synchronized void resumeReplication(int brokerId) {
        requireNode(brokerId).setReplicationEnabled(true);
    }

    /** Stop one broker as a crash would: close its listener/storage, elect new leaders. */
    public synchronized void stopBroker(int brokerId) {
        requireOpen();
        BrokerNode node = nodes.get(brokerId);
        if (node == null || !live.contains(brokerId)) {
            return;
        }
        List<ClusterMetadata.TopicMetadata> topics = snapshotTopics();
        Map<TopicPartition, ReplicaStateSnapshot> failed = snapshotsById(brokerId);
        node.close();
        nodes.remove(brokerId);
        live.remove(brokerId);
        for (BrokerNode survivor : nodes.values()) {
            survivor.metadata().removeBroker(brokerId);
        }
        failover(brokerId, topics, failed, false);
        refreshOffsets();
        syncMetadata();
    }

    /** Restart a previously stopped broker over the same data directory (crash recovery). */
    public synchronized void startBroker(int brokerId) {
        requireOpen();
        if (live.contains(brokerId)) {
            return;
        }
        if (nodes.containsKey(brokerId)) {
            resumeBroker(brokerId);
            return;
        }
        // Capture the controller's view before the restarted node joins the live set. If this node
        // has the lowest id it becomes the new controller, and controllerNode() would otherwise
        // return its still-empty metadata.
        List<ClusterMetadata.TopicMetadata> topics = snapshotTopics();
        BrokerNode node = new BrokerNode(
                brokerId, rootDir.resolve("broker-" + brokerId), options, endpoints);
        nodes.put(brokerId, node);
        live.add(brokerId);
        // Both directions of the membership view must converge: peers learn the restarted id and
        // the restarted node learns every surviving peer before metadata is replayed onto it.
        for (BrokerNode peer : nodes.values()) {
            peer.metadata().registerBroker(brokerId);
        }
        for (int peerId : nodes.keySet()) {
            node.metadata().registerBroker(peerId);
        }
        // A returning lower-id broker becomes controller again; publish that decision everywhere so
        // Metadata responses agree across the cluster.
        int controllerId = lowestLiveId();
        for (BrokerNode peer : nodes.values()) {
            peer.metadata().setControllerId(controllerId);
        }
        for (ClusterMetadata.TopicMetadata topic : topics) {
            node.metadata().applyTopic(topic);
            for (PartitionReplica replica : node.provisioner().provision(topic)) {
                node.metrics().registerPartition(replica.topicPartition(), replica::snapshot);
            }
        }
        node.start();
        alignRestartedNode(node);
        syncMetadata();
    }

    /**
     * Simulate a network partition: stop serving but keep in-memory replicas so stale requests can
     * be sent after resume and must be fenced.
     */
    public synchronized void pauseBroker(int brokerId) {
        requireOpen();
        BrokerNode node = nodes.get(brokerId);
        if (node == null || !live.contains(brokerId)) {
            return;
        }
        List<ClusterMetadata.TopicMetadata> topics = snapshotTopics();
        Map<TopicPartition, ReplicaStateSnapshot> failed = snapshotsById(brokerId);
        node.pause();
        live.remove(brokerId);
        int controller = lowestLiveId();
        for (BrokerNode survivor : nodes.values()) {
            survivor.metadata().setControllerId(controller);
        }
        failover(brokerId, topics, failed, true);
        refreshOffsets();
        syncMetadata();
    }

    public synchronized void resumeBroker(int brokerId) {
        requireOpen();
        BrokerNode node = requireNode(brokerId);
        if (live.contains(brokerId)) {
            return;
        }
        node.resume();
        live.add(brokerId);
        for (BrokerNode peer : nodes.values()) {
            peer.metadata().registerBroker(brokerId);
        }
        for (int peerId : nodes.keySet()) {
            node.metadata().registerBroker(peerId);
        }
        int controllerId = lowestLiveId();
        for (BrokerNode peer : nodes.values()) {
            peer.metadata().setControllerId(controllerId);
        }
        repairOrphanedPartitions(brokerId);
        alignRestartedNode(node);
        syncMetadata();
    }

    /** Periodic metadata/ISR view refresh. Public so tests can force a reconciliation. */
    public synchronized void syncMetadata() {
        if (closed || nodes.isEmpty()) {
            return;
        }
        List<ClusterMetadata.TopicMetadata> topics = controllerNode().metadata().topics();
        for (ClusterMetadata.TopicMetadata topic : topics) {
            for (ClusterMetadata.PartitionMetadata partition : topic.partitions()) {
                BrokerNode leaderNode = nodes.get(partition.leaderId());
                if (leaderNode == null || !live.contains(partition.leaderId())) {
                    continue;
                }
                TopicPartition topicPartition =
                        new TopicPartition(topic.name(), partition.partitionId());
                Optional<PartitionReplica> replica =
                        leaderNode.replicationManager().get(topicPartition);
                if (replica.isEmpty()) {
                    continue;
                }
                ReplicaStateSnapshot snapshot = replica.get().snapshot();
                if (snapshot.role() != ReplicaRole.LEADER
                        || snapshot.leaderId() != partition.leaderId()) {
                    continue;
                }
                List<Integer> isr = List.copyOf(snapshot.isr());
                if (partition.leaderEpoch() != snapshot.leaderEpoch()
                        || !partition.isrIds().equals(isr)) {
                    updateAll(
                            topic.name(),
                            partition.partitionId(),
                            snapshot.leaderId(),
                            snapshot.leaderEpoch(),
                            isr);
                }
            }
        }
    }

    /** Poll a condition while refreshing metadata; returns the final condition value. */
    public boolean await(Duration timeout, BooleanSupplier condition) {
        Objects.requireNonNull(timeout, "timeout");
        Objects.requireNonNull(condition, "condition");
        long deadline = System.nanoTime() + timeout.toNanos();
        do {
            syncMetadata();
            if (condition.getAsBoolean()) {
                return true;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return condition.getAsBoolean();
            }
        } while (System.nanoTime() < deadline);
        syncMetadata();
        return condition.getAsBoolean();
    }

    public void sweepExpiredGroups() {
        for (BrokerNode node : nodes.values()) {
            node.groupCoordinator().sweepExpiredMembers();
        }
    }

    /** Force one retention pass on every node; tests use this instead of waiting for the timer. */
    public synchronized int sweepRetention() {
        int deleted = 0;
        for (BrokerNode node : nodes.values()) {
            deleted += node.sweepRetention();
        }
        return deleted;
    }

    public void refreshOffsets() {
        for (BrokerNode node : nodes.values()) {
            node.offsetManager().refresh();
        }
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        metadataSyncScheduler.shutdownNow();
        RuntimeException failure = null;
        for (BrokerNode node : nodes.values()) {
            try {
                node.close();
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        nodes.clear();
        live.clear();
        if (failure != null) {
            throw failure;
        }
    }

    private void failover(
            int failedBrokerId,
            List<ClusterMetadata.TopicMetadata> topics,
            Map<TopicPartition, ReplicaStateSnapshot> failedSnapshots,
            boolean failedNodeInMemory) {
        for (ClusterMetadata.TopicMetadata topic : topics) {
            for (ClusterMetadata.PartitionMetadata partition : topic.partitions()) {
                TopicPartition topicPartition =
                        new TopicPartition(topic.name(), partition.partitionId());
                if (partition.leaderId() != failedBrokerId) {
                    removeFailedFollower(topicPartition, partition.leaderId(), failedBrokerId);
                    continue;
                }

                ReplicaStateSnapshot failed = failedSnapshots.get(topicPartition);
                List<Integer> preferred = failed == null
                        ? partition.isrIds()
                        : new ArrayList<>(failed.isr());
                if (preferred.isEmpty()) {
                    preferred = partition.isrIds();
                }
                int candidate = chooseCandidate(topicPartition, preferred);
                if (candidate < 0) {
                    LOG.warn(
                            "No live ISR replica for {} after broker {} failed; partition is offline",
                            topicPartition, failedBrokerId);
                    updateAll(
                            topic.name(),
                            partition.partitionId(),
                            -1,
                            partition.leaderEpoch() + 1,
                            List.of());
                    continue;
                }

                int newEpoch = partition.leaderEpoch() + 1;
                BrokerNode newLeaderNode = requireNode(candidate);
                Optional<PartitionReplica> newLeaderReplica =
                        newLeaderNode.replicationManager().get(topicPartition);
                if (newLeaderReplica.isPresent()
                        && newLeaderReplica.get().role() != ReplicaRole.LEADER) {
                    newLeaderReplica.get().promoteToLeader(candidate, newEpoch);
                }
                long leaderLeo = newLeaderReplica
                        .map(replica -> replica.snapshot().logEndOffset())
                        .orElse(0L);
                long leaderHw = newLeaderReplica
                        .map(replica -> replica.snapshot().highWatermark())
                        .orElse(0L);

                alignOtherReplicas(
                        topicPartition, candidate, newEpoch, leaderLeo, leaderHw);
                if (failedNodeInMemory) {
                    // A paused old leader keeps its replicas; demote and truncate its divergent
                    // tail so a resumed stale request is fenced rather than served.
                    demotePausedReplica(
                            failedBrokerId, topicPartition, candidate, newEpoch, leaderLeo, leaderHw);
                }
                updateAll(
                        topic.name(),
                        partition.partitionId(),
                        candidate,
                        newEpoch,
                        List.of(candidate));
                LOG.info(
                        "Controller elected broker {} for {} epoch {} (failed broker {})",
                        candidate, topicPartition, newEpoch, failedBrokerId);
            }
        }
    }

    private void demotePausedReplica(
            int failedBrokerId,
            TopicPartition topicPartition,
            int newLeaderId,
            int newEpoch,
            long leaderLeo,
            long leaderHw) {
        BrokerNode paused = nodes.get(failedBrokerId);
        if (paused == null) {
            return;
        }
        paused.replicationManager().get(topicPartition).ifPresent(replica -> {
            try {
                replica.alignToLeader(newLeaderId, newEpoch, leaderLeo, leaderHw);
            } catch (RuntimeException e) {
                LOG.debug(
                        "Unable to demote paused replica {} on broker {}: {}",
                        topicPartition, failedBrokerId, e.getMessage());
            }
        });
    }

    /**
     * Elect from the failed leader's ISR only. Choosing an out-of-ISR replica could drop an
     * {@code acks=-1} record, so when no ISR member survives the partition goes offline.
     */
    private int chooseCandidate(TopicPartition topicPartition, List<Integer> isrCandidates) {
        int best = -1;
        long bestLeo = -1;
        for (int replicaId : isrCandidates) {
            if (!live.contains(replicaId)) {
                continue;
            }
            Optional<ReplicaStateSnapshot> snapshot =
                    nodes.get(replicaId).snapshot(topicPartition);
            if (snapshot.isEmpty()) {
                continue;
            }
            long leo = snapshot.get().logEndOffset();
            if (leo > bestLeo) {
                bestLeo = leo;
                best = replicaId;
            }
        }
        return best;
    }

    private void removeFailedFollower(
            TopicPartition topicPartition, int leaderId, int failedBrokerId) {
        BrokerNode leaderNode = nodes.get(leaderId);
        if (leaderNode == null || !live.contains(leaderId)) {
            return;
        }
        leaderNode.replicationManager().get(topicPartition).ifPresent(replica -> {
            try {
                replica.removeFollowerFromIsr(failedBrokerId);
            } catch (RuntimeException e) {
                LOG.debug("Unable to remove failed follower from ISR: {}", e.getMessage());
            }
        });
    }

    private void alignOtherReplicas(
            TopicPartition topicPartition,
            int newLeaderId,
            int newEpoch,
            long leaderLeo,
            long leaderHw) {
        for (BrokerNode node : nodes.values()) {
            if (node.brokerId() == newLeaderId || !live.contains(node.brokerId())) {
                continue;
            }
            Optional<PartitionReplica> replica =
                    node.replicationManager().get(topicPartition);
            if (replica.isEmpty()) {
                continue;
            }
            try {
                replica.get().alignToLeader(newLeaderId, newEpoch, leaderLeo, leaderHw);
            } catch (RuntimeException e) {
                LOG.debug(
                        "Unable to align {} on broker {}: {}",
                        topicPartition, node.brokerId(), e.getMessage());
            }
        }
    }

    private void alignRestartedNode(BrokerNode node) {
        for (ReplicaStateSnapshot snapshot : node.snapshots()) {
            if (snapshot.role() != ReplicaRole.FOLLOWER) {
                continue;
            }
            BrokerNode leaderNode = nodes.get(snapshot.leaderId());
            if (leaderNode == null || !live.contains(snapshot.leaderId())) {
                continue;
            }
            Optional<ReplicaStateSnapshot> leader = leaderNode.snapshot(snapshot.topicPartition());
            if (leader.isEmpty()) {
                continue;
            }
            node.replicationManager().get(snapshot.topicPartition()).ifPresent(replica -> {
                try {
                    replica.alignToLeader(
                            leader.get().leaderId(),
                            leader.get().leaderEpoch(),
                            leader.get().logEndOffset(),
                            leader.get().highWatermark());
                } catch (RuntimeException e) {
                    LOG.debug(
                            "Unable to align restarted replica {} on broker {}: {}",
                            snapshot.topicPartition(), node.brokerId(), e.getMessage());
                }
            });
        }
    }

    private void repairOrphanedPartitions(int brokerId) {
        List<ClusterMetadata.TopicMetadata> topics = controllerNode().metadata().topics();
        for (ClusterMetadata.TopicMetadata topic : topics) {
            for (ClusterMetadata.PartitionMetadata partition : topic.partitions()) {
                if (partition.leaderId() != -1 || !partition.replicaIds().contains(brokerId)) {
                    continue;
                }
                TopicPartition topicPartition =
                        new TopicPartition(topic.name(), partition.partitionId());
                int newEpoch = partition.leaderEpoch() + 1;
                Optional<PartitionReplica> replica =
                        requireNode(brokerId).replicationManager().get(topicPartition);
                if (replica.isPresent() && replica.get().role() != ReplicaRole.LEADER) {
                    replica.get().promoteToLeader(brokerId, newEpoch);
                }
                updateAll(
                        topic.name(), partition.partitionId(), brokerId, newEpoch, List.of(brokerId));
            }
        }
    }

    private void broadcastTopic(ClusterMetadata.TopicMetadata topic) {
        for (BrokerNode node : nodes.values()) {
            node.metadata().applyTopic(topic);
        }
    }

    private void provisionTopic(ClusterMetadata.TopicMetadata topic) {
        for (BrokerNode node : nodes.values()) {
            for (PartitionReplica replica : node.provisioner().provision(topic)) {
                node.metrics().registerPartition(replica.topicPartition(), replica::snapshot);
            }
        }
    }

    private void updateAll(
            String topic, int partitionId, int leaderId, int leaderEpoch, List<Integer> isrIds) {
        for (BrokerNode node : nodes.values()) {
            node.metadata().updatePartitionState(
                    topic, partitionId, leaderId, leaderEpoch, isrIds);
        }
    }

    private List<ClusterMetadata.TopicMetadata> snapshotTopics() {
        return controllerNode().metadata().topics();
    }

    private Map<TopicPartition, ReplicaStateSnapshot> snapshotsById(int brokerId) {
        BrokerNode node = nodes.get(brokerId);
        if (node == null) {
            return Map.of();
        }
        Map<TopicPartition, ReplicaStateSnapshot> snapshots = new HashMap<>();
        for (ReplicaStateSnapshot snapshot : node.snapshots()) {
            snapshots.put(snapshot.topicPartition(), snapshot);
        }
        return snapshots;
    }

    private ClusterMetadata.PartitionMetadata partitionMetadata(
            ClusterMetadata metadata, String topic, int partition) {
        ClusterMetadata.TopicMetadata topicMetadata = metadata.topic(topic)
                .orElseThrow(() -> new IllegalArgumentException("Unknown topic: " + topic));
        if (partition < 0 || partition >= topicMetadata.partitionCount()) {
            throw new IllegalArgumentException(
                    "Unknown partition " + partition + " for topic " + topic);
        }
        return topicMetadata.partitions().get(partition);
    }

    private BrokerNode controllerNode() {
        List<Integer> liveIds = liveBrokerIds();
        if (liveIds.isEmpty()) {
            throw new IllegalStateException("No live brokers in the cluster");
        }
        return requireNode(liveIds.get(0));
    }

    private int lowestLiveId() {
        List<Integer> liveIds = liveBrokerIds();
        if (liveIds.isEmpty()) {
            throw new IllegalStateException("No live brokers in the cluster");
        }
        return liveIds.get(0);
    }

    private BrokerNode requireNode(int brokerId) {
        BrokerNode node = nodes.get(brokerId);
        if (node == null) {
            throw new IllegalArgumentException("Unknown broker " + brokerId);
        }
        return node;
    }

    private void syncMetadataSafely() {
        if (!closed) {
            try {
                syncMetadata();
            } catch (RuntimeException e) {
                LOG.warn("Cluster metadata sync failed", e);
            }
        }
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("Cluster is closed");
        }
    }
}
