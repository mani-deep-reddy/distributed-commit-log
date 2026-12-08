package com.commitlog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.commitlog.coordination.CoordinationProperties;
import com.commitlog.replication.ReplicationProperties;
import com.commitlog.storage.StorageProperties;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class ConfigurationPropertiesBindingTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(PropertiesConfiguration.class);

    @Test
    void storagePropertiesUseKebabCaseKeysUnderOnePrefix() {
        runner.withPropertyValues(
                        "commitlog.storage.data-dir=target/test-data",
                        "commitlog.storage.segment-max-bytes=1234",
                        "commitlog.storage.index-interval-bytes=17",
                        "commitlog.storage.retention-ms=99",
                        "commitlog.storage.retention-bytes=88")
                .run(context -> {
                    StorageProperties properties = context.getBean(StorageProperties.class);
                    assertThat(properties.getDataDir()).isEqualTo(Path.of("target/test-data"));
                    assertThat(properties.getSegmentMaxBytes()).isEqualTo(1234);
                    assertThat(properties.getIndexIntervalBytes()).isEqualTo(17);
                    assertThat(properties.getRetentionMs()).isEqualTo(99);
                    assertThat(properties.getRetentionBytes()).isEqualTo(88);
                    properties.validate();
                });
    }

    @Test
    void replicationPropertiesUseKebabCaseKeysUnderOnePrefix() {
        runner.withPropertyValues(
                        "commitlog.replication.replica-id=7",
                        "commitlog.replication.replica-lag-time-max-ms=321",
                        "commitlog.replication.min-insync-replicas=2",
                        "commitlog.replication.producer-dedup-window-batches=9",
                        "commitlog.replication.producer-dedup-max-producers=11")
                .run(context -> {
                    ReplicationProperties properties =
                            context.getBean(ReplicationProperties.class);
                    assertThat(properties.getReplicaId()).isEqualTo(7);
                    assertThat(properties.getReplicaLagTimeMaxMs()).isEqualTo(321);
                    assertThat(properties.getMinInsyncReplicas()).isEqualTo(2);
                    assertThat(properties.getProducerDedupWindowBatches()).isEqualTo(9);
                    assertThat(properties.getProducerDedupMaxProducers()).isEqualTo(11);
                    properties.validate();
                });
    }

    @Test
    void coordinationPropertiesUseKebabCaseKeysUnderOnePrefix() {
        runner.withPropertyValues(
                        "commitlog.coordination.offsets-topic-partitions=7",
                        "commitlog.coordination.offsets-topic-replication-factor=2",
                        "commitlog.coordination.group-default-session-timeout-ms=1500",
                        "commitlog.coordination.group-heartbeat-sweep-ms=250")
                .run(context -> {
                    CoordinationProperties properties =
                            context.getBean(CoordinationProperties.class);
                    assertThat(properties.getOffsetsTopicPartitions()).isEqualTo(7);
                    assertThat(properties.getOffsetsTopicReplicationFactor()).isEqualTo(2);
                    assertThat(properties.getGroupDefaultSessionTimeoutMs()).isEqualTo(1500);
                    assertThat(properties.getGroupHeartbeatSweepMs()).isEqualTo(250);
                    properties.validate();
                });
    }

    @Test
    void validationRejectsUnusableLimits() {
        StorageProperties storage = new StorageProperties();
        storage.setSegmentMaxBytes(0);
        assertThatThrownBy(storage::validate).isInstanceOf(IllegalArgumentException.class);

        ReplicationProperties replication = new ReplicationProperties();
        replication.setMinInsyncReplicas(0);
        assertThatThrownBy(replication::validate).isInstanceOf(IllegalArgumentException.class);

        CoordinationProperties coordination = new CoordinationProperties();
        coordination.setOffsetsTopicPartitions(0);
        assertThatThrownBy(coordination::validate).isInstanceOf(IllegalArgumentException.class);
    }

    @Configuration
    @EnableConfigurationProperties({
            StorageProperties.class,
            ReplicationProperties.class,
            CoordinationProperties.class
    })
    static class PropertiesConfiguration {
    }
}
