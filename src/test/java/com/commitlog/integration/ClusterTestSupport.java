package com.commitlog.integration;

import static org.assertj.core.api.Assertions.assertThat;

import com.commitlog.client.BrokerClient;
import com.commitlog.cluster.ClusterOptions;
import com.commitlog.cluster.InProcessCluster;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.storage.TopicPartition;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Fetch;
import com.commitlog.wire.message.Produce;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;

/**
 * Shared fixture for the Slice 4 multi-broker integration and chaos suites.
 *
 * <p>The cluster runs in-process for deterministic, fast tests, but every call still goes through
 * the real binary TCP codec and listener. Artifacts live under JUnit's {@link TempDir}, so segment
 * files, indexes, and recovery edits never touch the repository.</p>
 *
 * <p>Background replication and metadata reconciliation are short-interval but asynchronous.
 * Tests therefore poll with {@link InProcessCluster#await(Duration, java.util.function.BooleanSupplier)}
 * rather than sleeping a fixed amount; only group session expiry intentionally advances time.</p>
 */
abstract class ClusterTestSupport {

    protected static final Duration TIMEOUT = Duration.ofSeconds(20);

    @TempDir
    Path tempDir;

    protected InProcessCluster cluster;

    protected InProcessCluster startCluster(Consumer<ClusterOptions> customizer) {
        ClusterOptions options = ClusterOptions.defaults()
                .brokerCount(3)
                .host("localhost")
                .replicationIntervalMs(10)
                .retentionSweepMs(25)
                .groupHeartbeatSweepMs(25)
                .groupDefaultSessionTimeoutMs(500);
        customizer.accept(options);
        cluster = InProcessCluster.start(tempDir.resolve("cluster"), options);
        return cluster;
    }

    @AfterEach
    void closeCluster() {
        if (cluster != null) {
            cluster.close();
            cluster = null;
        }
    }

    protected Produce.Response produce(
            String topic,
            int partition,
            short acks,
            int timeoutMs,
            long producerId,
            int baseSequence,
            List<Produce.Record> records) {
        RuntimeException lastFailure = null;
        for (int attempt = 0; attempt < 200; attempt++) {
            cluster.syncMetadata();
            int leader = cluster.leaderFor(topic, partition);
            int epoch = cluster.leaderEpoch(topic, partition);
            try (BrokerClient client = cluster.client(leader)) {
                Produce.Response response = client.produce(
                        acks, timeoutMs, topic, partition, epoch, producerId, baseSequence, records);
                if (response.errorCode() == ErrorCode.NOT_LEADER_FOR_PARTITION
                        || response.errorCode() == ErrorCode.FENCED_LEADER_EPOCH) {
                    pause();
                    continue;
                }
                return response;
            } catch (RuntimeException e) {
                lastFailure = e;
                pause();
            }
        }
        throw new AssertionError(
                "Produce did not succeed for " + topic + "-" + partition, lastFailure);
    }

    protected Produce.Response produceOne(
            String topic, int partition, byte[] key, byte[] value, long producerId, int sequence) {
        return produce(
                topic,
                partition,
                (short) -1,
                10_000,
                producerId,
                sequence,
                List.of(record(key, value)));
    }

    protected Fetch.Response fetch(String topic, int partition, long offset) {
        RuntimeException lastFailure = null;
        for (int attempt = 0; attempt < 200; attempt++) {
            cluster.syncMetadata();
            int leader = cluster.leaderFor(topic, partition);
            try (BrokerClient client = cluster.client(leader)) {
                Fetch.Response response = client.fetch(topic, partition, offset, 1 << 20);
                if (response.errorCode() == ErrorCode.NOT_LEADER_FOR_PARTITION) {
                    pause();
                    continue;
                }
                return response;
            } catch (RuntimeException e) {
                lastFailure = e;
                pause();
            }
        }
        throw new AssertionError(
                "Fetch did not succeed for " + topic + "-" + partition, lastFailure);
    }

    /** Read every committed record from {@code fromOffset} up to the current high watermark. */
    protected List<Fetch.Record> fetchAll(String topic, int partition, long fromOffset) {
        List<Fetch.Record> all = new ArrayList<>();
        long next = fromOffset;
        for (int page = 0; page < 10_000; page++) {
            Fetch.Response response = fetch(topic, partition, next);
            assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
            if (response.records().isEmpty()) {
                break;
            }
            all.addAll(response.records());
            Fetch.Record last = response.records().get(response.records().size() - 1);
            next = last.offset() + 1;
            if (next >= response.highWatermark()) {
                break;
            }
        }
        return all;
    }

    /** Wait for every assigned replica of a partition to reach an identical committed tail. */
    protected void awaitFullyCaughtUp(String topic, int partition, int expectedReplicas) {
        boolean caughtUp = cluster.await(TIMEOUT, () -> {
            List<Integer> replicas = cluster.topic(topic)
                    .flatMap(t -> t.partitions().stream()
                            .filter(p -> p.partitionId() == partition)
                            .findFirst())
                    .map(p -> p.replicaIds())
                    .orElse(List.of());
            if (replicas.size() < expectedReplicas) {
                return false;
            }
            long leo = -1;
            int liveReplicas = 0;
            for (int brokerId : replicas) {
                if (!cluster.liveBrokerIds().contains(brokerId)) {
                    // Stopped brokers stay in the assignment until a reassignment, but they cannot
                    // participate in a catch-up assertion.
                    continue;
                }
                liveReplicas++;
                ReplicaStateSnapshot snapshot = cluster.snapshot(brokerId, topic, partition)
                        .orElse(null);
                if (snapshot == null || snapshot.logEndOffset() != snapshot.highWatermark()) {
                    return false;
                }
                if (leo < 0) {
                    leo = snapshot.logEndOffset();
                } else if (leo != snapshot.logEndOffset()) {
                    return false;
                }
            }
            return liveReplicas >= expectedReplicas
                    && cluster.isrFor(topic, partition).size() >= expectedReplicas;
        });
        assertThat(caughtUp)
                .as("all %d replicas of %s-%d caught up and in ISR", expectedReplicas, topic, partition)
                .isTrue();
    }

    protected long leaderEpoch(String topic, int partition) {
        return cluster.leaderEpoch(topic, partition);
    }

    protected TopicPartition topicPartition(String topic, int partition) {
        return new TopicPartition(topic, partition);
    }

    protected static Produce.Record record(byte[] key, byte[] value) {
        return new Produce.Record(key, value, System.currentTimeMillis());
    }

    protected static byte[] bytes(String value) {
        return value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    protected static String text(byte[] value) {
        return value == null ? null
                : new String(value, java.nio.charset.StandardCharsets.UTF_8);
    }

    protected long logFileCount(int brokerId, String topic, int partition) {
        Path directory = cluster.node(brokerId).replicationManager().logManager()
                .partitionDirectory(topicPartition(topic, partition));
        try (var files = Files.list(directory)) {
            return files.filter(path -> path.getFileName().toString().endsWith(".log")).count();
        } catch (IOException e) {
            throw new AssertionError("Unable to list segment files in " + directory, e);
        }
    }

    protected static void pause() {
        try {
            Thread.sleep(20);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for cluster state", e);
        }
    }
}
