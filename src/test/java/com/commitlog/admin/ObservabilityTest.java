package com.commitlog.admin;

import static org.assertj.core.api.Assertions.assertThat;

import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.replication.ReplicaRole;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.ReplicationProperties;
import com.commitlog.storage.LogManager;
import com.commitlog.storage.StorageProperties;
import com.commitlog.storage.TopicPartition;
import com.commitlog.wire.ErrorCode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;

/** Health-indicator and Micrometer contract tests for the Slice 4 observability layer. */
class ObservabilityTest {

    @TempDir
    Path tempDir;

    @Test
    void micrometerMetricsExposeTheDocumentedMeters() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerBrokerMetrics metrics = new MicrometerBrokerMetrics(registry, 2);

        metrics.produceCompleted("orders", 1, (short) -1, ErrorCode.NONE, 4_000_000);
        Counter produceCounter = registry.get("commitlog.produce.requests")
                .tags(
                        "brokerId", "2",
                        "topic", "orders",
                        "partition", "1",
                        "acks", "-1",
                        "status", "NONE")
                .counter();
        assertThat(produceCounter.count()).isEqualTo(1.0);
        Timer latency = registry.get("commitlog.produce.latency")
                .tags("brokerId", "2", "topic", "orders", "partition", "1", "acks", "-1")
                .timer();
        assertThat(latency.count()).isEqualTo(1);

        metrics.fetchCompleted("orders", 1, "consumer", 512);
        Counter fetchBytes = registry.get("commitlog.fetch.bytes")
                .tags(
                        "brokerId", "2",
                        "topic", "orders",
                        "partition", "1",
                        "type", "consumer")
                .counter();
        assertThat(fetchBytes.count()).isEqualTo(512.0);

        metrics.rebalance("group-a");
        Counter rebalances = registry.get("commitlog.group.rebalances")
                .tags("brokerId", "2", "groupId", "group-a")
                .counter();
        assertThat(rebalances.count()).isEqualTo(1.0);

        AtomicLong lag = new AtomicLong(7);
        TopicPartition topicPartition = new TopicPartition("orders", 1);
        metrics.registerConsumerLag("group-a", topicPartition, lag::get);
        Gauge lagGauge = registry.get("commitlog.consumer.lag")
                .tags(
                        "brokerId", "2",
                        "groupId", "group-a",
                        "topic", "orders",
                        "partition", "1")
                .gauge();
        assertThat(lagGauge.value()).isEqualTo(7.0);
        lag.set(3);
        assertThat(lagGauge.value()).isEqualTo(3.0);

        AtomicLong leo = new AtomicLong(10);
        AtomicLong hw = new AtomicLong(8);
        metrics.registerPartition(topicPartition, () -> new ReplicaStateSnapshot(
                topicPartition,
                ReplicaRole.LEADER,
                2,
                4,
                leo.get(),
                hw.get(),
                Set.of(0, 1, 2),
                2));

        assertThat(gauge(registry, "commitlog.partition.leo", "orders", 1)).isEqualTo(10.0);
        assertThat(gauge(registry, "commitlog.partition.hw", "orders", 1)).isEqualTo(8.0);
        assertThat(gauge(registry, "commitlog.partition.isr.size", "orders", 1)).isEqualTo(3.0);
        assertThat(gauge(registry, "commitlog.partition.leader.epoch", "orders", 1)).isEqualTo(4.0);

        leo.set(12);
        hw.set(9);
        assertThat(gauge(registry, "commitlog.partition.leo", "orders", 1)).isEqualTo(12.0);
        assertThat(gauge(registry, "commitlog.partition.hw", "orders", 1)).isEqualTo(9.0);
    }

    @Test
    void storageHealthTracksDirectoryAndOfflineReplicas() throws IOException {
        ReplicationProperties replication = new ReplicationProperties();
        replication.setReplicaId(0);
        replication.validate();

        StorageProperties storage = new StorageProperties();
        storage.setDataDir(tempDir.resolve("storage"));
        storage.validate();
        try (LogManager logs = new LogManager(storage);
                ReplicationManager replicas = new ReplicationManager(logs, replication)) {
            BrokerStorageHealthIndicator indicator =
                    new BrokerStorageHealthIndicator(logs, replicas);
            assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);

            replicas.createLeader(
                    new TopicPartition("orders", 0), 1, Set.of(0)).markOffline();
            Health offline = indicator.health();
            assertThat(offline.getStatus()).isEqualTo(Status.DOWN);
            assertThat(offline.getDetails()).containsKey("offlinePartitions");
        }

        StorageProperties missingStorage = new StorageProperties();
        missingStorage.setDataDir(tempDir.resolve("missing"));
        missingStorage.validate();
        try (LogManager logs = new LogManager(missingStorage);
                ReplicationManager replicas = new ReplicationManager(logs, replication)) {
            BrokerStorageHealthIndicator indicator =
                    new BrokerStorageHealthIndicator(logs, replicas);
            Files.delete(logs.dataDir());

            Health missing = indicator.health();
            assertThat(missing.getStatus()).isEqualTo(Status.DOWN);
            assertThat(missing.getDetails().get("reason"))
                    .isEqualTo("data directory is not readable and writable");
        }
    }

    @Test
    void clusterMetadataHealthRequiresAValidControllerAndMembership() {
        ClusterMetadata metadata = new ClusterMetadata(0);
        ClusterMetadataHealthIndicator indicator = new ClusterMetadataHealthIndicator(metadata);

        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);

        metadata.removeBroker(0);
        Health down = indicator.health();
        assertThat(down.getStatus()).isEqualTo(Status.DOWN);
        assertThat(down.getDetails().get("controllerId")).isEqualTo(-1);
    }

    private static double gauge(
            SimpleMeterRegistry registry, String name, String topic, int partition) {
        return registry.get(name)
                .tags("brokerId", "2", "topic", topic, "partition", Integer.toString(partition))
                .gauge()
                .value();
    }
}
