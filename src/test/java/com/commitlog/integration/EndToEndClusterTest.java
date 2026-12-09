package com.commitlog.integration;

import static org.assertj.core.api.Assertions.assertThat;

import com.commitlog.client.BrokerClient;
import com.commitlog.cluster.InProcessCluster;
import com.commitlog.storage.TopicPartition;
import com.commitlog.storage.log.PartitionLog;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Fetch;
import com.commitlog.wire.message.Group;
import com.commitlog.wire.message.Metadata;
import com.commitlog.wire.message.Produce;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * End-to-end scenarios {@code E2E-01} … {@code E2E-05} from the integration/observability LLD.
 */
class EndToEndClusterTest extends ClusterTestSupport {

    @Test
    void e2e01MultiBrokerProduceAndConsume() {
        InProcessCluster cluster = startCluster(options -> { });
        cluster.createTopic("orders", 3, 3);

        for (int partition = 0; partition < 3; partition++) {
            long producerId = 1_000 + partition;
            Produce.Response first = produce(
                    "orders",
                    partition,
                    (short) 1,
                    5_000,
                    producerId,
                    0,
                    List.of(
                            record(bytes("key-" + partition + "-a"), bytes("value-a")),
                            record(bytes("key-" + partition + "-b"), bytes("value-b"))));
            assertThat(first.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(first.baseOffset()).isZero();
            assertThat(first.recordCount()).isEqualTo(2);

            Produce.Response second = produce(
                    "orders",
                    partition,
                    (short) -1,
                    10_000,
                    producerId,
                    2,
                    List.of(
                            record(null, bytes("unkeyed-c")),
                            record(null, bytes("unkeyed-d"))));
            assertThat(second.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(second.baseOffset()).isEqualTo(2);
            assertThat(second.recordCount()).isEqualTo(2);

            awaitFullyCaughtUp("orders", partition, 3);
        }

        for (int partition = 0; partition < 3; partition++) {
            List<Fetch.Record> records = fetchAll("orders", partition, 0);
            assertThat(records).hasSize(4);
            assertThat(records).extracting(Fetch.Record::offset)
                    .containsExactly(0L, 1L, 2L, 3L);
            assertThat(text(records.get(0).key())).isEqualTo("key-" + partition + "-a");
            assertThat(text(records.get(3).value())).isEqualTo("unkeyed-d");
            assertThat(records.get(2).key()).isNull();

            int leader = cluster.leaderFor("orders", partition);
            var snapshot = cluster.snapshot(leader, "orders", partition).orElseThrow();
            assertThat(snapshot.logEndOffset()).isEqualTo(4)
                    .isEqualTo(snapshot.highWatermark());
            assertThat(snapshot.isr()).hasSize(3);
        }
    }

    @Test
    void e2e02AcksZeroBurstSendsNoResponseFrames() {
        InProcessCluster cluster = startCluster(options -> { });
        cluster.createTopic("burst", 1, 3);

        int records = 150;
        int leader = cluster.leaderFor("burst", 0);
        int epoch = cluster.leaderEpoch("burst", 0);
        try (BrokerClient client = cluster.client(leader)) {
            for (int sequence = 0; sequence < records; sequence++) {
                client.produceWithoutResponse(
                        5_000,
                        "burst",
                        0,
                        epoch,
                        7L,
                        sequence,
                        List.of(record(bytes("k" + sequence), bytes("v" + sequence))));
            }
            // If the server wrongly answered any acks=0 frame, this response would carry a stale
            // correlation id and BrokerClient would fail instead of returning metadata.
            Metadata.Response metadata = client.metadata(List.of("burst"));
            assertThat(metadata.topics()).extracting(Metadata.TopicMetadata::topic)
                    .containsExactly("burst");
        }

        awaitFullyCaughtUp("burst", 0, 3);
        List<Fetch.Record> fetched = fetchAll("burst", 0, 0);
        assertThat(fetched).hasSize(records);
        for (int index = 0; index < records; index++) {
            assertThat(fetched.get(index).offset()).isEqualTo(index);
            assertThat(text(fetched.get(index).value())).isEqualTo("v" + index);
        }
    }

    @Test
    void e2e03ProducerRetryDeduplicatesBatch() {
        InProcessCluster cluster = startCluster(options -> { });
        cluster.createTopic("dedup", 1, 3);

        List<Produce.Record> batch = List.of(
                record(bytes("a"), bytes("one")),
                record(bytes("b"), bytes("two")),
                record(bytes("c"), bytes("three")));

        Produce.Response original = produce(
                "dedup", 0, (short) -1, 10_000, 42L, 0, batch);
        assertThat(original.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(original.baseOffset()).isZero();
        assertThat(original.recordCount()).isEqualTo(3);

        // Same (producerId, baseSequence) simulates a producer retry after a lost response.
        Produce.Response retry = produce(
                "dedup", 0, (short) -1, 10_000, 42L, 0, batch);
        assertThat(retry.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(retry.baseOffset()).isEqualTo(original.baseOffset());
        assertThat(retry.recordCount()).isEqualTo(original.recordCount());

        awaitFullyCaughtUp("dedup", 0, 3);
        List<Fetch.Record> fetched = fetchAll("dedup", 0, 0);
        assertThat(fetched).hasSize(3);
        assertThat(fetched).extracting(Fetch.Record::offset)
                .containsExactly(0L, 1L, 2L);
    }

    @Test
    void e2e04ConsumerGroupScalingAndOffsetResume() {
        InProcessCluster cluster = startCluster(options -> { });
        cluster.createTopic("events", 3, 3);

        for (int partition = 0; partition < 3; partition++) {
            produce(
                    "events",
                    partition,
                    (short) -1,
                    10_000,
                    500L + partition,
                    0,
                    List.of(
                            record(bytes("a"), bytes("e0")),
                            record(bytes("b"), bytes("e1")),
                            record(bytes("c"), bytes("e2"))));
            awaitFullyCaughtUp("events", partition, 3);
        }

        int coordinator = cluster.coordinatorFor("group-a");
        try (BrokerClient client = cluster.client(coordinator)) {
            Group.JoinResponse firstJoin = client.join(
                    "group-a", "", 5_000, List.of("events"));
            assertThat(firstJoin.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(firstJoin.generationId()).isEqualTo(1);
            assertThat(partitionsOf(firstJoin)).containsExactlyInAnyOrder(0, 1, 2);

            String firstMember = firstJoin.memberId();
            long[] committed = {2L, 3L, 1L};
            for (int partition = 0; partition < 3; partition++) {
                Group.CommitOffsetResponse committedResponse = client.commitOffset(
                        "group-a",
                        firstJoin.generationId(),
                        firstMember,
                        "events",
                        partition,
                        committed[partition]);
                assertThat(committedResponse.errorCode()).isEqualTo(ErrorCode.NONE);
            }

            Group.JoinResponse secondJoin = client.join(
                    "group-a", "", 5_000, List.of("events"));
            assertThat(secondJoin.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(secondJoin.generationId()).isEqualTo(2);
            String secondMember = secondJoin.memberId();

            // The original member is pending until it rejoins the new generation.
            Group.JoinResponse firstRejoin = client.join(
                    "group-a", firstMember, 5_000, List.of("events"));
            assertThat(firstRejoin.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(firstRejoin.generationId()).isEqualTo(2);

            Set<Integer> assignedToFirst = partitionsOf(firstRejoin);
            Set<Integer> assignedToSecond = partitionsOf(secondJoin);
            assertThat(assignedToFirst).doesNotContainAnyElementsOf(assignedToSecond);
            assertThat(union(assignedToFirst, assignedToSecond)).containsExactlyInAnyOrder(0, 1, 2);
            assertThat(assignedToFirst).isNotEmpty();
            assertThat(assignedToSecond).isNotEmpty();

            // Committed offsets remain visible across the rebalance.
            for (int partition = 0; partition < 3; partition++) {
                Group.FetchOffsetResponse offset = client.fetchOffset(
                        "group-a", "events", partition);
                assertThat(offset.errorCode()).isEqualTo(ErrorCode.NONE);
                assertThat(offset.committedOffset()).isEqualTo(committed[partition]);
            }

            // Shorten both sessions, let them expire, then resume with a brand-new member.
            client.join("group-a", firstMember, 150, List.of("events"));
            client.join("group-a", secondMember, 150, List.of("events"));
            sleep(250);
            cluster.sweepExpiredGroups();

            Group.JoinResponse resumed = client.join(
                    "group-a", "", 5_000, List.of("events"));
            assertThat(resumed.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(resumed.generationId()).isGreaterThan(2);
            assertThat(partitionsOf(resumed)).containsExactlyInAnyOrder(0, 1, 2);

            for (int partition = 0; partition < 3; partition++) {
                Group.FetchOffsetResponse offset = client.fetchOffset(
                        "group-a", "events", partition);
                assertThat(offset.errorCode()).isEqualTo(ErrorCode.NONE);
                assertThat(offset.committedOffset()).isEqualTo(committed[partition]);
            }
        }
    }

    @Test
    void e2e05MultiSegmentRollAndRetentionUnderLoad() throws IOException {
        InProcessCluster cluster = startCluster(options -> options
                .segmentMaxBytes(256)
                .indexIntervalBytes(64)
                .retentionBytes(512)
                .retentionMs(0)
                .retentionSweepMs(3_600_000));
        cluster.createTopic("rolled", 1, 3);

        int leader = cluster.leaderFor("rolled", 0);
        Path directory = cluster.node(leader).replicationManager().logManager()
                .partitionDirectory(new TopicPartition("rolled", 0));

        byte[] value = "x".repeat(40).getBytes(StandardCharsets.UTF_8);
        for (int sequence = 0; sequence < 80; sequence++) {
            Produce.Response response = produce(
                    "rolled",
                    0,
                    (short) 1,
                    5_000,
                    9L,
                    sequence,
                    List.of(record(bytes("k" + sequence), value)));
            assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
        }
        awaitFullyCaughtUp("rolled", 0, 3);

        long segmentsBefore = countLogs(directory);
        assertThat(segmentsBefore).isGreaterThan(3);

        int deleted = cluster.sweepRetention();
        assertThat(deleted).isPositive();

        PartitionLog log = cluster.node(leader).replicationManager().logManager()
                .get(new TopicPartition("rolled", 0))
                .orElseThrow();
        assertThat(log.earliestOffset()).isPositive();
        assertThat(log.logEndOffset()).isEqualTo(80);
        assertThat(log.highWatermark()).isEqualTo(80);

        long segmentsAfter = countLogs(directory);
        assertThat(segmentsAfter).isLessThan(segmentsBefore).isGreaterThanOrEqualTo(1);

        Fetch.Response fromZero = fetch("rolled", 0, 0);
        assertThat(fromZero.errorCode()).isEqualTo(ErrorCode.OFFSET_OUT_OF_RANGE);

        List<Fetch.Record> tail = fetchAll("rolled", 0, log.earliestOffset());
        assertThat(tail).isNotEmpty();
        long expectedOffset = log.earliestOffset();
        for (Fetch.Record record : tail) {
            assertThat(record.offset()).isEqualTo(expectedOffset++);
        }
        assertThat(tail.get(tail.size() - 1).offset()).isEqualTo(79L);
    }

    private static long countLogs(Path directory) throws IOException {
        try (var files = Files.list(directory)) {
            return files.filter(path -> path.getFileName().toString().endsWith(".log")).count();
        }
    }

    private static Set<Integer> partitionsOf(Group.JoinResponse response) {
        Set<Integer> partitions = new TreeSet<>();
        for (Group.Assignment assignment : response.assignments()) {
            if (assignment.topic().equals("events")) {
                partitions.addAll(assignment.partitionIds());
            }
        }
        return partitions;
    }

    private static Set<Integer> union(Set<Integer> left, Set<Integer> right) {
        Set<Integer> union = new HashSet<>(left);
        union.addAll(right);
        return union;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
