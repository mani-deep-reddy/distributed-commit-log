package com.commitlog.coordination;

import com.commitlog.admin.BrokerMetrics;
import com.commitlog.replication.ReplicationProperties;
import com.commitlog.storage.LogManager;
import com.commitlog.storage.StorageProperties;
import com.commitlog.storage.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires the coordination plane into Spring.
 *
 * <p>The internal {@code __consumer_offsets} topic is registered in cluster metadata before the
 * router is built, so every group always resolves to a real leader even in a single-broker run
 * (replication factor is clamped to the known broker count).</p>
 *
 * <p>Beans here are ordinary singletons shared by the TCP request handlers and the admin API. None
 * of them run on the HTTP thread; controllers only read snapshots or delegate to services.</p>
 */
@Configuration(proxyBeanMethods = false)
public class CoordinationConfiguration {

    @Bean
    public ClusterMetadata clusterMetadata(ReplicationProperties replicationProperties) {
        return new ClusterMetadata(replicationProperties.getReplicaId());
    }

    @Bean
    public CoordinatorRouter coordinatorRouter(
            ClusterMetadata metadata, CoordinationProperties properties) {
        properties.validate();
        // The offsets topic must exist before any group can hash onto one of its partitions.
        metadata.createTopicIfAbsent(
                OffsetManager.TOPIC_NAME,
                properties.getOffsetsTopicPartitions(),
                properties.getOffsetsTopicReplicationFactor());
        return new CoordinatorRouter(
                metadata.localBrokerId(),
                properties.getOffsetsTopicPartitions(),
                partition -> metadata.partitionLeader(
                        new TopicPartition(OffsetManager.TOPIC_NAME, partition)));
    }

    @Bean
    public LogManager logManager(StorageProperties storageProperties) {
        return new LogManager(storageProperties);
    }

    @Bean
    public OffsetManager offsetManager(
            LogManager logManager,
            CoordinatorRouter router,
            CoordinationProperties properties) {
        return new OffsetManager(logManager, router, properties);
    }

    @Bean
    GroupRegistry groupRegistry(
            ClusterMetadata metadata,
            CoordinationProperties properties) {
        return new GroupRegistry(metadata::partitionCount, properties.getGroupDefaultSessionTimeoutMs());
    }

    @Bean
    GroupCoordinator groupCoordinator(
            GroupRegistry groupRegistry,
            CoordinatorRouter router,
            OffsetManager offsetManager,
            BrokerMetrics metrics) {
        return new GroupCoordinator(
                groupRegistry,
                router,
                offsetManager,
                System::currentTimeMillis,
                (groupId, generationId) -> metrics.rebalance(groupId));
    }

    @Bean(destroyMethod = "close")
    public GroupHeartbeatSweeper groupHeartbeatSweeper(
            GroupCoordinator coordinator, CoordinationProperties properties) {
        GroupHeartbeatSweeper sweeper =
                new GroupHeartbeatSweeper(coordinator, properties.getGroupHeartbeatSweepMs());
        sweeper.start();
        return sweeper;
    }
}
