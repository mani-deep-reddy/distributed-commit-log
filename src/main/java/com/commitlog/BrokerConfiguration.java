package com.commitlog;

import com.commitlog.admin.BrokerMetrics;
import com.commitlog.admin.BrokerMetricsBinder;
import com.commitlog.admin.BrokerStorageHealthIndicator;
import com.commitlog.admin.ClusterMetadataHealthIndicator;
import com.commitlog.admin.MicrometerBrokerMetrics;
import com.commitlog.cluster.BrokerEndpoint;
import com.commitlog.cluster.BrokerEndpointRegistry;
import com.commitlog.cluster.TopicProvisioner;
import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.coordination.GroupCoordinator;
import com.commitlog.coordination.OffsetManager;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.ReplicationProperties;
import com.commitlog.server.BrokerRequestRouter;
import com.commitlog.server.BrokerRuntime;
import com.commitlog.server.FetchApiHandler;
import com.commitlog.server.GroupApiHandler;
import com.commitlog.server.MetadataApiHandler;
import com.commitlog.server.ProduceApiHandler;
import com.commitlog.server.ReplicaFetchApiHandler;
import com.commitlog.storage.LogManager;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires the binary data plane and observability into the Spring control plane.
 *
 * <p>Only one broker runs per Spring process in v1. The TCP listener is deliberately separate from
 * the HTTP port and all handlers are thin adapters over the same domain services used by the admin
 * API, so metrics scrapes and admin calls never execute protocol or storage logic on the HTTP
 * thread.</p>
 */
@Configuration(proxyBeanMethods = false)
public class BrokerConfiguration {

    @Bean(destroyMethod = "close")
    public ReplicationManager replicationManager(
            LogManager logManager, ReplicationProperties properties) {
        return new ReplicationManager(logManager, properties);
    }

    @Bean
    public TopicProvisioner topicProvisioner(
            ClusterMetadata metadata, ReplicationManager replicationManager) {
        return new TopicProvisioner(metadata, replicationManager);
    }

    @Bean
    public BrokerMetrics brokerMetrics(
            MeterRegistry meterRegistry, ReplicationProperties properties) {
        return new MicrometerBrokerMetrics(meterRegistry, properties.getReplicaId());
    }

    @Bean
    public BrokerMetricsBinder brokerMetricsBinder(
            OffsetManager offsets, ReplicationManager replicationManager, BrokerMetrics metrics) {
        return new BrokerMetricsBinder(offsets, replicationManager, metrics);
    }

    @Bean
    public BrokerStorageHealthIndicator brokerStorageHealthIndicator(
            LogManager logManager, ReplicationManager replicationManager) {
        return new BrokerStorageHealthIndicator(logManager, replicationManager);
    }

    @Bean
    public ClusterMetadataHealthIndicator clusterMetadataHealthIndicator(
            ClusterMetadata metadata) {
        return new ClusterMetadataHealthIndicator(metadata);
    }

    /**
     * A standalone single-broker process advertises only itself. Multi-broker deployments share a
     * controller-computed endpoint table; the in-process harness supplies its own registry.
     */
    @Bean
    public BrokerEndpointRegistry brokerEndpointRegistry(
            BrokerProperties properties, ReplicationProperties replicationProperties) {
        BrokerEndpointRegistry registry = new BrokerEndpointRegistry();
        registry.register(new BrokerEndpoint(
                replicationProperties.getReplicaId(), properties.getHost(), properties.getTcpPort()));
        return registry;
    }

    @Bean
    public BrokerRequestRouter brokerRequestRouter(
            BrokerProperties brokerProperties,
            ClusterMetadata metadata,
            BrokerEndpointRegistry endpoints,
            ReplicationManager replicationManager,
            BrokerMetrics metrics,
            GroupCoordinator coordinator,
            ReplicationProperties properties) {
        int brokerId = properties.getReplicaId();
        return new BrokerRequestRouter(
                new MetadataApiHandler(metadata, endpoints),
                new ProduceApiHandler(metadata, replicationManager, metrics, brokerId),
                new FetchApiHandler(
                        metadata, replicationManager, metrics, brokerId,
                        brokerProperties.getFetchMaxBytes()),
                new ReplicaFetchApiHandler(
                        metadata, replicationManager, metrics, brokerId,
                        brokerProperties.getFetchMaxBytes()),
                new GroupApiHandler(coordinator));
    }

    @Bean
    public BrokerRuntime brokerRuntime(
            BrokerProperties properties,
            TopicProvisioner provisioner,
            ReplicationManager replicationManager,
            BrokerMetrics metrics,
            BrokerRequestRouter requestRouter,
            BrokerEndpointRegistry endpoints) {
        properties.validate();
        return new BrokerRuntime(
                provisioner,
                replicationManager,
                metrics,
                requestRouter,
                endpoints,
                properties.getHost(),
                properties.getTcpPort());
    }
}
