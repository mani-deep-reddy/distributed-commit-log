package com.commitlog.cluster;

import com.commitlog.admin.BrokerMetrics;
import com.commitlog.admin.ConsumerLagMetrics;
import com.commitlog.admin.MicrometerBrokerMetrics;
import com.commitlog.client.BrokerClient;
import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.coordination.CoordinationProperties;
import com.commitlog.coordination.CoordinationServiceFactory;
import com.commitlog.coordination.CoordinatorRouter;
import com.commitlog.coordination.GroupCoordinator;
import com.commitlog.coordination.GroupHeartbeatSweeper;
import com.commitlog.coordination.OffsetManager;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.replication.LogRetentionService;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.ReplicationProperties;
import com.commitlog.replication.replica.PartitionReplica;
import com.commitlog.server.BrokerRequestRouter;
import com.commitlog.server.BrokerServer;
import com.commitlog.server.FetchApiHandler;
import com.commitlog.server.GroupApiHandler;
import com.commitlog.server.MetadataApiHandler;
import com.commitlog.server.ProduceApiHandler;
import com.commitlog.server.ReplicaFetchApiHandler;
import com.commitlog.storage.LogManager;
import com.commitlog.storage.StorageProperties;
import com.commitlog.storage.TopicPartition;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One broker runtime inside the in-process cluster harness.
 *
 * <p>Each node owns an isolated storage directory, replication state, coordination state, TCP
 * listener, and meter registry. Nodes share only the immutable endpoint table; cluster-wide
 * metadata is replicated by the harness through {@link ClusterMetadata} snapshots, mirroring the
 * controller/broker metadata boundary without inventing a controller wire protocol.</p>
 *
 * <p>Lifecycle:</p>
 * <ul>
 *   <li>{@link #start()} binds the listener and starts background replication/heartbeat sweeps.</li>
 *   <li>{@link #pause()} stops the listener and background loops but keeps in-memory replicas, which
 *       lets chaos tests simulate a network-isolated leader and then inspect fenced requests.</li>
 *   <li>{@link #stop()} closes storage; a restart constructs a new node over the same data dir so
 *       startup CRC/index recovery runs exactly as it would after a process crash.</li>
 * </ul>
 */
public final class BrokerNode implements AutoCloseable {

    private final int brokerId;
    private final Path dataDir;
    private final ClusterOptions options;
    private final StorageProperties storageProperties;
    private final ReplicationProperties replicationProperties;
    private final CoordinationProperties coordinationProperties;
    private final ClusterMetadata metadata;
    private final BrokerEndpointRegistry endpoints;
    private final LogManager logManager;
    private final ReplicationManager replicationManager;
    private final TopicProvisioner provisioner;
    private final OffsetManager offsetManager;
    private final GroupCoordinator groupCoordinator;
    private final MeterRegistry meterRegistry;
    private final BrokerMetrics metrics;
    private final BrokerRequestRouter requestRouter;

    private volatile BrokerServer server;
    private volatile GroupHeartbeatSweeper heartbeatSweeper;
    private volatile FollowerReplicationService replicationService;
    private volatile LogRetentionService retentionService;
    private volatile int port = -1;
    private volatile boolean started;

    public BrokerNode(
            int brokerId,
            Path dataDir,
            ClusterOptions options,
            BrokerEndpointRegistry endpoints) {
        if (brokerId < 0) {
            throw new IllegalArgumentException("brokerId must be >= 0");
        }
        this.brokerId = brokerId;
        this.dataDir = Objects.requireNonNull(dataDir, "dataDir");
        this.options = Objects.requireNonNull(options, "options");
        this.endpoints = Objects.requireNonNull(endpoints, "endpoints");
        this.storageProperties = options.storageProperties(dataDir);
        this.replicationProperties = options.replicationProperties(brokerId);
        this.coordinationProperties = options.coordinationProperties();

        this.metadata = new ClusterMetadata(brokerId);
        this.logManager = new LogManager(storageProperties);
        this.replicationManager = new ReplicationManager(logManager, replicationProperties);
        this.provisioner = new TopicProvisioner(metadata, replicationManager);

        CoordinatorRouter router = new CoordinatorRouter(
                brokerId,
                coordinationProperties.getOffsetsTopicPartitions(),
                partition -> metadata.partitionLeader(
                        new TopicPartition(OffsetManager.TOPIC_NAME, partition)));
        this.offsetManager = new OffsetManager(logManager, router, coordinationProperties);

        this.meterRegistry = new SimpleMeterRegistry();
        this.metrics = new MicrometerBrokerMetrics(meterRegistry, brokerId);
        this.groupCoordinator = CoordinationServiceFactory.groupCoordinator(
                metadata,
                router,
                offsetManager,
                coordinationProperties,
                (groupId, generationId) -> metrics.rebalance(groupId));
        this.offsetManager.setCommitListener(committed ->
                ConsumerLagMetrics.register(metrics, offsetManager, replicationManager, committed));

        MetadataApiHandler metadataHandler = new MetadataApiHandler(metadata, endpoints);
        ProduceApiHandler produceHandler = new ProduceApiHandler(
                metadata, replicationManager, metrics, brokerId);
        FetchApiHandler fetchHandler = new FetchApiHandler(
                metadata, replicationManager, metrics, brokerId, options.fetchMaxBytes());
        ReplicaFetchApiHandler replicaFetchHandler = new ReplicaFetchApiHandler(
                metadata, replicationManager, metrics, brokerId, options.fetchMaxBytes());
        this.requestRouter = new BrokerRequestRouter(
                metadataHandler,
                produceHandler,
                fetchHandler,
                replicaFetchHandler,
                new GroupApiHandler(groupCoordinator));
    }

    public int brokerId() {
        return brokerId;
    }

    public Path dataDir() {
        return dataDir;
    }

    public ClusterMetadata metadata() {
        return metadata;
    }

    public ReplicationManager replicationManager() {
        return replicationManager;
    }

    public TopicProvisioner provisioner() {
        return provisioner;
    }

    public OffsetManager offsetManager() {
        return offsetManager;
    }

    public GroupCoordinator groupCoordinator() {
        return groupCoordinator;
    }

    public BrokerMetrics metrics() {
        return metrics;
    }

    public MeterRegistry meterRegistry() {
        return meterRegistry;
    }

    public int port() {
        return port;
    }

    public boolean isStarted() {
        return started;
    }

    /** Start the TCP listener, group sweeper, and follower replication loop. */
    public synchronized void start() {
        if (started) {
            return;
        }
        BrokerServer newServer = new BrokerServer(0, requestRouter);
        try {
            port = newServer.start();
        } catch (IOException e) {
            throw new IllegalStateException("Unable to start broker " + brokerId, e);
        }
        server = newServer;
        endpoints.register(new BrokerEndpoint(brokerId, options.host(), port));
        startHeartbeatSweeper();
        startReplication();
        startRetention();
        started = true;
    }

    /** Stop networking and background work while preserving open replica state. */
    public synchronized void pause() {
        if (!started) {
            return;
        }
        stopReplication();
        stopRetention();
        stopHeartbeatSweeper();
        if (server != null) {
            server.close();
            server = null;
        }
        endpoints.remove(brokerId);
        started = false;
    }

    /** Rebind the listener (same port when possible) and resume background work. */
    public synchronized void resume() {
        if (started) {
            return;
        }
        BrokerServer newServer = new BrokerServer(port, requestRouter);
        try {
            port = newServer.start();
        } catch (IOException firstFailure) {
            // TIME_WAIT or an external port grab: fall back to an ephemeral port and re-advertise.
            newServer = new BrokerServer(0, requestRouter);
            try {
                port = newServer.start();
            } catch (IOException secondFailure) {
                throw new IllegalStateException("Unable to resume broker " + brokerId, secondFailure);
            }
        }
        server = newServer;
        endpoints.register(new BrokerEndpoint(brokerId, options.host(), port));
        startHeartbeatSweeper();
        startReplication();
        startRetention();
        started = true;
    }

    /** Force one retention pass; returns deleted segment count across this broker's partitions. */
    public int sweepRetention() {
        LogRetentionService service = retentionService;
        return service == null ? 0 : service.sweepOnce();
    }

    public synchronized void setReplicationEnabled(boolean enabled) {
        FollowerReplicationService service = replicationService;
        if (service != null) {
            service.setEnabled(enabled);
        }
    }

    /** Deterministic single replication tick; background scheduling continues independently. */
    public void replicateOnce() {
        FollowerReplicationService service = replicationService;
        if (service != null) {
            service.replicateOnce();
        }
    }

    public Optional<ReplicaStateSnapshot> snapshot(TopicPartition topicPartition) {
        return replicationManager.get(topicPartition).map(PartitionReplica::snapshot);
    }

    public List<ReplicaStateSnapshot> snapshots() {
        return replicationManager.snapshots();
    }

    public BrokerClient client() {
        if (!started || port < 0) {
            throw new IllegalStateException("Broker " + brokerId + " is not running");
        }
        return new BrokerClient(options.host(), port);
    }

    @Override
    public synchronized void close() {
        if (!started && replicationService == null && server == null) {
            // Still close storage if the node was constructed but never started.
            closeStorage();
            return;
        }
        stopReplication();
        stopRetention();
        stopHeartbeatSweeper();
        if (server != null) {
            server.close();
            server = null;
        }
        endpoints.remove(brokerId);
        started = false;
        closeStorage();
    }

    private void closeStorage() {
        try {
            replicationManager.close();
        } finally {
            meterRegistry.close();
        }
    }

    private void startReplication() {
        if (replicationService != null) {
            return;
        }
        FollowerReplicationService service = new FollowerReplicationService(
                brokerId,
                replicationManager,
                endpoints,
                options.fetchMaxBytes(),
                options.replicationIntervalMs());
        service.start();
        replicationService = service;
    }

    private void stopReplication() {
        FollowerReplicationService service = replicationService;
        replicationService = null;
        if (service != null) {
            service.close();
        }
    }

    private void startRetention() {
        if (retentionService != null) {
            return;
        }
        LogRetentionService service = new LogRetentionService(
                logManager, replicationManager, options.retentionSweepMs());
        service.start();
        retentionService = service;
    }

    private void stopRetention() {
        LogRetentionService service = retentionService;
        retentionService = null;
        if (service != null) {
            service.close();
        }
    }

    private void startHeartbeatSweeper() {
        if (heartbeatSweeper != null) {
            return;
        }
        GroupHeartbeatSweeper sweeper = new GroupHeartbeatSweeper(
                groupCoordinator, coordinationProperties.getGroupHeartbeatSweepMs());
        sweeper.start();
        heartbeatSweeper = sweeper;
    }

    private void stopHeartbeatSweeper() {
        GroupHeartbeatSweeper sweeper = heartbeatSweeper;
        heartbeatSweeper = null;
        if (sweeper != null) {
            sweeper.close();
        }
    }

}
