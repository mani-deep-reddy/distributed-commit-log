package com.commitlog.server;

import com.commitlog.admin.BrokerMetrics;
import com.commitlog.cluster.BrokerEndpoint;
import com.commitlog.cluster.BrokerEndpointRegistry;
import com.commitlog.cluster.TopicProvisioner;
import com.commitlog.replication.LogRetentionService;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.replica.PartitionReplica;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Spring lifecycle owner for the binary TCP data plane.
 *
 * <p>The HTTP/Actuator context starts first; this component then provisions the replicas described
 * by the local metadata snapshot, registers partition gauges, and binds the TCP listener. Keeping
 * startup here (instead of a bean initializer) means coordination, storage, and metrics beans are
 * fully constructed before the first client can connect.</p>
 *
 * <p>Stopping is deterministic: the listener, tracked sockets, and virtual-thread executor are
 * closed while the Spring context is still alive, so Actuator can report shutdown state without
 * racing the storage engine's close.</p>
 */
public final class BrokerRuntime implements SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(BrokerRuntime.class);

    /** Delete-only retention pass cadence; the sweep itself is cheap and bounded by segment count. */
    private static final long RETENTION_SWEEP_INTERVAL_MS = 1_000;

    private final TopicProvisioner provisioner;
    private final ReplicationManager replicationManager;
    private final BrokerMetrics metrics;
    private final BrokerServer server;
    private final LogRetentionService retentionService;
    private final BrokerEndpointRegistry endpoints;
    private final int brokerId;
    private final String advertisedHost;
    private final int requestedPort;

    private volatile boolean running;

    public BrokerRuntime(
            TopicProvisioner provisioner,
            ReplicationManager replicationManager,
            BrokerMetrics metrics,
            BrokerRequestRouter requestRouter,
            BrokerEndpointRegistry endpoints,
            String advertisedHost,
            int requestedPort) {
        this.provisioner = provisioner;
        this.replicationManager = replicationManager;
        this.metrics = metrics;
        this.endpoints = endpoints;
        this.brokerId = replicationManager.properties().getReplicaId();
        this.advertisedHost = advertisedHost;
        this.requestedPort = requestedPort;
        this.server = new BrokerServer(requestedPort, requestRouter);
        this.retentionService = new LogRetentionService(
                replicationManager.logManager(), replicationManager, RETENTION_SWEEP_INTERVAL_MS);
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        for (PartitionReplica replica : provisioner.provisionAll()) {
            metrics.registerPartition(replica.topicPartition(), replica::snapshot);
        }
        try {
            int port = server.start();
            // Advertise the actually bound port so an ephemeral-port configuration is routable.
            endpoints.register(new BrokerEndpoint(brokerId, advertisedHost, port));
            LOG.info(
                    "Broker data plane ready brokerId={} tcpPort={} partitions={}",
                    brokerId,
                    port,
                    replicationManager.snapshots().size());
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Unable to bind TCP data plane on port " + requestedPort, e);
        }
        retentionService.start();
        running = true;
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        retentionService.close();
        server.close();
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Exposed for tests and admin diagnostics; {@code -1} before the listener binds. */
    public int port() {
        return server.port();
    }
}
