package com.commitlog.cluster;

import com.commitlog.client.BrokerClient;
import com.commitlog.replication.ReplicaRole;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.replica.PartitionReplica;
import com.commitlog.storage.RecordInput;
import com.commitlog.storage.TopicPartition;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Fetch;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pull-based follower replication loop for one broker.
 *
 * <p>Each tick asks every local follower replica for the current leader snapshot and issues one
 * {@code ReplicaFetch} to the advertised leader endpoint. Records are appended through
 * {@link PartitionReplica#appendReplicated}, which enforces contiguous offsets, epoch monotonicity,
 * and the follower watermark. A failed pull drops the cached client so the next tick reconnects
 * instead of looping on a dead socket.</p>
 *
 * <p>The same tick sweeps leader replicas for time-based ISR shrinking. That keeps slow/dead
 * followers from blocking {@code acks=-1} indefinitely without a separate replication scheduler.</p>
 */
public final class FollowerReplicationService implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(FollowerReplicationService.class);

    private final int brokerId;
    private final ReplicationManager replicationManager;
    private final BrokerEndpointRegistry endpoints;
    private final int fetchMaxBytes;
    private final long intervalMs;
    private final Map<Integer, BrokerClient> clients = new HashMap<>();
    private final ScheduledExecutorService scheduler;

    private volatile boolean running;
    private volatile boolean enabled = true;

    public FollowerReplicationService(
            int brokerId,
            ReplicationManager replicationManager,
            BrokerEndpointRegistry endpoints,
            int fetchMaxBytes,
            long intervalMs) {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("intervalMs must be > 0");
        }
        if (fetchMaxBytes <= 0) {
            throw new IllegalArgumentException("fetchMaxBytes must be > 0");
        }
        this.brokerId = brokerId;
        this.replicationManager = Objects.requireNonNull(replicationManager, "replicationManager");
        this.endpoints = Objects.requireNonNull(endpoints, "endpoints");
        this.fetchMaxBytes = fetchMaxBytes;
        this.intervalMs = intervalMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "follower-replication-" + brokerId);
            thread.setDaemon(true);
            return thread;
        });
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        scheduler.scheduleWithFixedDelay(
                this::replicateSafely, 0, intervalMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Freeze background pulls without stopping the listener or losing replica state.
     *
     * <p>Synchronized on the same monitor as a replication tick: when this returns, no tick that
     * started before the pause is still running and every later scheduled tick will see the new
     * value. That is what makes a chaos test deterministic between "pause replication" and "append
     * a leader-only divergent record".</p>
     */
    public synchronized void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Perform one replication tick synchronously.
     *
     * <p>Tests use this for deterministic catch-up after pausing the background loop; the
     * scheduler uses the same code path.</p>
     */
    public synchronized void replicateOnce() {
        long now = System.currentTimeMillis();
        for (ReplicaStateSnapshot snapshot : replicationManager.snapshots()) {
            if (snapshot.role() == ReplicaRole.LEADER) {
                replicationManager.get(snapshot.topicPartition())
                        .ifPresent(replica -> replica.sweepIsr(now));
            }
        }

        for (ReplicaStateSnapshot snapshot : replicationManager.snapshots()) {
            if (snapshot.role() != ReplicaRole.FOLLOWER) {
                continue;
            }
            Optional<PartitionReplica> replica = replicationManager.get(snapshot.topicPartition());
            if (replica.isEmpty() || snapshot.leaderId() == brokerId) {
                continue;
            }
            Optional<BrokerEndpoint> endpoint = endpoints.find(snapshot.leaderId());
            if (endpoint.isEmpty()) {
                continue;
            }
            replicateFollower(replica.get(), snapshot, endpoint.get());
        }
    }

    private void replicateFollower(
            PartitionReplica replica, ReplicaStateSnapshot snapshot, BrokerEndpoint leader) {
        TopicPartition topicPartition = snapshot.topicPartition();
        try {
            Fetch.ReplicaFetchResponse response = client(leader).replicaFetch(
                    brokerId,
                    topicPartition.topic(),
                    topicPartition.partition(),
                    snapshot.leaderEpoch(),
                    snapshot.logEndOffset(),
                    fetchMaxBytes);
            if (response.errorCode() == ErrorCode.NONE) {
                List<RecordInput> records = response.records().stream()
                        .map(record -> new RecordInput(
                                record.key(), record.value(), record.timestampMs()))
                        .toList();
                long baseOffset = response.records().isEmpty()
                        ? snapshot.logEndOffset()
                        : response.records().get(0).offset();
                replica.appendReplicated(
                        response.leaderEpoch(), baseOffset, response.highWatermark(), records);
            } else if (response.errorCode() == ErrorCode.OFFSET_OUT_OF_RANGE
                    || response.errorCode() == ErrorCode.FENCED_LEADER_EPOCH) {
                // The leader is authoritative: align/truncate a divergent tail using the LEO and HW
                // returned even on the error path.
                if (response.leaderEpoch() >= snapshot.leaderEpoch()
                        && leader.brokerId() != brokerId) {
                    replica.alignToLeader(
                            leader.brokerId(),
                            response.leaderEpoch(),
                            response.leaderLeo(),
                            response.highWatermark());
                }
            }
        } catch (RuntimeException e) {
            dropClient(leader.brokerId());
            LOG.debug(
                    "Replica fetch failed brokerId={} leaderId={} topic={} partition={}: {}",
                    brokerId, leader.brokerId(), topicPartition.topic(),
                    topicPartition.partition(), e.getMessage());
        }
    }

    private synchronized BrokerClient client(BrokerEndpoint leader) {
        BrokerClient client = clients.get(leader.brokerId());
        if (client == null || !client.isConnected()) {
            if (client != null) {
                client.close();
            }
            client = new BrokerClient(leader.host(), leader.port());
            clients.put(leader.brokerId(), client);
        }
        return client;
    }

    private synchronized void dropClient(int leaderId) {
        BrokerClient client = clients.remove(leaderId);
        if (client != null) {
            client.close();
        }
    }

    private synchronized void replicateSafely() {
        // Re-check under the tick monitor so a pause cannot be overtaken by a scheduled task that
        // passed its earlier volatile check and was waiting to run.
        if (!running || !enabled) {
            return;
        }
        try {
            replicateOnce();
        } catch (RuntimeException e) {
            // One bad partition must not cancel the scheduled loop for the whole broker.
            LOG.warn("Follower replication tick failed for broker {}", brokerId, e);
        }
    }

    @Override
    public synchronized void close() {
        running = false;
        scheduler.shutdownNow();
        clients.values().forEach(BrokerClient::close);
        clients.clear();
    }
}
