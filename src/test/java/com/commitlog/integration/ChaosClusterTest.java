package com.commitlog.integration;

import static org.assertj.core.api.Assertions.assertThat;

import com.commitlog.client.BrokerClient;
import com.commitlog.cluster.InProcessCluster;
import com.commitlog.replication.ReplicaRole;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.storage.TopicPartition;
import com.commitlog.storage.log.PartitionLog;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Fetch;
import com.commitlog.wire.message.Group;
import com.commitlog.wire.message.Produce;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Fault-injection scenarios {@code CHAOS-01} … {@code CHAOS-05} from the integration LLD.
 *
 * <p>Each test uses deterministic cluster operations (stop/pause/restart) and still verifies the
 * externally observable invariants: committed data survives leader loss, stale epochs are fenced,
 * ISR shrink/rejoin is visible, disk recovery repairs a torn tail, and consumer expiry reassigns
 * uncommitted work.</p>
 */
class ChaosClusterTest extends ClusterTestSupport {

    @Test
    void chaos01LeaderCrashKeepsEveryAcknowledgedRecord() {
        InProcessCluster cluster = startCluster(options -> options.replicaLagTimeMaxMs(2_000));
        cluster.createTopic("crash-leader", 3, 3);

        produce(
                "crash-leader",
                0,
                (short) -1,
                10_000,
                1L,
                0,
                List.of(
                        record(bytes("k0"), bytes("v0")),
                        record(bytes("k1"), bytes("v1")),
                        record(bytes("k2"), bytes("v2")),
                        record(bytes("k3"), bytes("v3")),
                        record(bytes("k4"), bytes("v4"))));
        awaitFullyCaughtUp("crash-leader", 0, 3);

        int oldLeader = cluster.leaderFor("crash-leader", 0);
        int oldEpoch = cluster.leaderEpoch("crash-leader", 0);
        List<Fetch.Record> acknowledged = fetchAll("crash-leader", 0, 0);
        assertThat(acknowledged).hasSize(5);

        cluster.stopBroker(oldLeader);

        boolean promoted = cluster.await(TIMEOUT, () -> {
            int leader = cluster.leaderFor("crash-leader", 0);
            if (leader == oldLeader) {
                return false;
            }
            return cluster.snapshot(leader, "crash-leader", 0)
                    .map(snapshot -> snapshot.role() == ReplicaRole.LEADER
                            && snapshot.leaderEpoch() > oldEpoch)
                    .orElse(false);
        });
        assertThat(promoted).as("controller promoted an ISR follower").isTrue();

        int newLeader = cluster.leaderFor("crash-leader", 0);
        Produce.Response afterFailover = produceOne(
                "crash-leader", 0, bytes("k5"), bytes("v5"), 2L, 0);
        assertThat(afterFailover.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(afterFailover.baseOffset()).isEqualTo(5);

        awaitFullyCaughtUp("crash-leader", 0, 2);

        List<Fetch.Record> surviving = fetchAll("crash-leader", 0, 0);
        assertThat(surviving).hasSize(6);
        for (int index = 0; index < acknowledged.size(); index++) {
            assertThat(surviving.get(index).offset()).isEqualTo(index);
            assertThat(text(surviving.get(index).value()))
                    .isEqualTo(text(acknowledged.get(index).value()));
        }
        assertThat(text(surviving.get(5).value())).isEqualTo("v5");
    }

    @Test
    void chaos02StaleLeaderEpochIsFencedAndDivergentTailTruncated() {
        InProcessCluster cluster = startCluster(options -> options.replicaLagTimeMaxMs(60_000));
        cluster.createTopic("fencing", 1, 3);

        produce(
                "fencing",
                0,
                (short) -1,
                10_000,
                10L,
                0,
                List.of(
                        record(bytes("a"), bytes("committed-0")),
                        record(bytes("b"), bytes("committed-1")),
                        record(bytes("c"), bytes("committed-2"))));
        awaitFullyCaughtUp("fencing", 0, 3);

        int oldLeader = cluster.leaderFor("fencing", 0);
        int oldEpoch = cluster.leaderEpoch("fencing", 0);
        long committedLeo = cluster.snapshot(oldLeader, "fencing", 0).orElseThrow().logEndOffset();
        assertThat(committedLeo).isEqualTo(3);

        // Freeze followers so the next leader-only append exists solely on the old leader.
        cluster.pauseReplication();
        Produce.Response uncommitted = produce(
                "fencing",
                0,
                (short) 1,
                5_000,
                11L,
                0,
                List.of(record(bytes("d"), bytes("divergent-tail"))));
        assertThat(uncommitted.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(uncommitted.baseOffset()).isEqualTo(3);
        long divergentLeo = cluster.snapshot(oldLeader, "fencing", 0).orElseThrow().logEndOffset();
        assertThat(divergentLeo).isEqualTo(4);

        cluster.pauseBroker(oldLeader);

        boolean isolated = cluster.await(TIMEOUT, () -> {
            int leader = cluster.leaderFor("fencing", 0);
            return leader != oldLeader
                    && cluster.leaderEpoch("fencing", 0) > oldEpoch
                    && cluster.snapshot(oldLeader, "fencing", 0)
                            .map(snapshot -> snapshot.role() == ReplicaRole.FOLLOWER
                                    && snapshot.logEndOffset() == committedLeo)
                            .orElse(false);
        });
        assertThat(isolated).as("old leader demoted and divergent tail truncated").isTrue();

        int newLeader = cluster.leaderFor("fencing", 0);
        int newEpoch = cluster.leaderEpoch("fencing", 0);
        assertThat(newLeader).isNotEqualTo(oldLeader);
        assertThat(newEpoch).isGreaterThan(oldEpoch);

        cluster.resumeBroker(oldLeader);

        try (BrokerClient stale = cluster.client(oldLeader)) {
            Produce.Response fencedProduce = stale.produce(
                    (short) -1,
                    5_000,
                    "fencing",
                    0,
                    oldEpoch,
                    12L,
                    0,
                    List.of(record(bytes("e"), bytes("stale"))));
            assertThat(fencedProduce.errorCode()).isEqualTo(ErrorCode.FENCED_LEADER_EPOCH);

            Fetch.ReplicaFetchResponse fencedFetch = stale.replicaFetch(
                    oldLeader, "fencing", 0, oldEpoch, 0, 1 << 20);
            assertThat(fencedFetch.errorCode()).isEqualTo(ErrorCode.FENCED_LEADER_EPOCH);
        }

        cluster.resumeReplication();
        awaitFullyCaughtUp("fencing", 0, 3);

        ReplicaStateSnapshot rejoined = cluster.snapshot(oldLeader, "fencing", 0).orElseThrow();
        assertThat(rejoined.logEndOffset()).isEqualTo(committedLeo)
                .isEqualTo(rejoined.highWatermark());
        List<Fetch.Record> visible = fetchAll("fencing", 0, 0);
        assertThat(visible).hasSize(3);
        assertThat(visible).noneMatch(record -> text(record.value()).equals("divergent-tail"));
    }

    @Test
    void chaos03LaggingFollowerShrinksIsrThenRejoins() {
        InProcessCluster cluster = startCluster(options -> options
                .replicaLagTimeMaxMs(250)
                .minInsyncReplicas(2));
        cluster.createTopic("isr", 1, 3);

        produce(
                "isr",
                0,
                (short) -1,
                10_000,
                20L,
                0,
                List.of(
                        record(bytes("a"), bytes("v0")),
                        record(bytes("b"), bytes("v1")),
                        record(bytes("c"), bytes("v2"))));
        awaitFullyCaughtUp("isr", 0, 3);

        int leader = cluster.leaderFor("isr", 0);
        int laggingFollower = cluster.topic("isr").orElseThrow().partitions().get(0)
                .replicaIds().stream()
                .filter(brokerId -> brokerId != leader)
                .findFirst()
                .orElseThrow();

        cluster.pauseReplication(laggingFollower);
        Produce.Response whileShrinking = produceOne(
                "isr", 0, bytes("d"), bytes("v3"), 21L, 0);
        assertThat(whileShrinking.errorCode())
                .as("acks=-1 still commits on the remaining ISR")
                .isEqualTo(ErrorCode.NONE);

        boolean shrunk = cluster.await(TIMEOUT, () -> cluster.isrFor("isr", 0).size() == 2);
        assertThat(shrunk).as("lagging follower removed from ISR").isTrue();
        assertThat(gaugeValue(leader, "commitlog.partition.isr.size", "isr", 0)).isEqualTo(2.0);

        cluster.resumeReplication(laggingFollower);
        boolean expanded = cluster.await(TIMEOUT, () -> {
            cluster.syncMetadata();
            return cluster.isrFor("isr", 0).size() == 3
                    && cluster.snapshot(laggingFollower, "isr", 0)
                            .map(snapshot -> snapshot.logEndOffset() == 4
                                    && snapshot.highWatermark() == 4)
                            .orElse(false);
        });
        assertThat(expanded).as("caught-up follower rejoins ISR").isTrue();
        assertThat(gaugeValue(leader, "commitlog.partition.isr.size", "isr", 0)).isEqualTo(3.0);
    }

    @Test
    void chaos04UncleanRestartRecoversTornTailAndCatchesUp() throws IOException {
        InProcessCluster cluster = startCluster(options -> { });
        cluster.createTopic("recovery", 1, 3);

        produce(
                "recovery",
                0,
                (short) -1,
                10_000,
                30L,
                0,
                List.of(
                        record(bytes("k0"), bytes("r0")),
                        record(bytes("k1"), bytes("r1")),
                        record(bytes("k2"), bytes("r2")),
                        record(bytes("k3"), bytes("r3"))));
        awaitFullyCaughtUp("recovery", 0, 3);

        int leader = cluster.leaderFor("recovery", 0);
        int crashedFollower = cluster.topic("recovery").orElseThrow().partitions().get(0)
                .replicaIds().stream()
                .filter(brokerId -> brokerId != leader)
                .findFirst()
                .orElseThrow();

        Path directory = cluster.node(crashedFollower).replicationManager().logManager()
                .partitionDirectory(new TopicPartition("recovery", 0));
        cluster.stopBroker(crashedFollower);

        List<Path> logs;
        try (var files = Files.list(directory)) {
            logs = files.filter(path -> path.getFileName().toString().endsWith(".log"))
                    .sorted(Comparator.comparing(path -> path.getFileName().toString()))
                    .toList();
        }
        assertThat(logs).isNotEmpty();
        Path active = logs.get(logs.size() - 1);
        long validBytes = Files.size(active);
        Files.write(active, new byte[] {0x7F, 0x00, 0x01}, StandardOpenOption.APPEND);

        Path index = Path.of(active.toString().replace(".log", ".index"));
        Files.deleteIfExists(index);

        cluster.startBroker(crashedFollower);
        awaitFullyCaughtUp("recovery", 0, 3);

        assertThat(Files.size(active))
                .as("startup recovery truncates the corrupt trailing bytes")
                .isEqualTo(validBytes);
        assertThat(Files.exists(index)).as("index rebuilt during recovery").isTrue();

        PartitionLog recovered = cluster.node(crashedFollower).replicationManager().logManager()
                .get(new TopicPartition("recovery", 0))
                .orElseThrow();
        assertThat(recovered.logEndOffset()).isEqualTo(4);
        assertThat(recovered.highWatermark()).isEqualTo(4);
        List<com.commitlog.storage.LogRecord> records = recovered.readReplica(0, 1 << 20);
        assertThat(records).hasSize(4);
        assertThat(records).extracting(com.commitlog.storage.LogRecord::offset)
                .containsExactly(0L, 1L, 2L, 3L);
    }

    @Test
    void chaos05ConsumerCrashReplaysUncommittedRecords() {
        InProcessCluster cluster = startCluster(options -> { });
        cluster.createTopic("consumer-crash", 3, 3);

        for (int partition = 0; partition < 3; partition++) {
            produce(
                    "consumer-crash",
                    partition,
                    (short) -1,
                    10_000,
                    1_000L + partition,
                    0,
                    List.of(
                            record(bytes("a"), bytes("m0")),
                            record(bytes("b"), bytes("m1")),
                            record(bytes("c"), bytes("m2"))));
            awaitFullyCaughtUp("consumer-crash", partition, 3);
        }

        int coordinator = cluster.coordinatorFor("group-crash");
        try (BrokerClient client = cluster.client(coordinator)) {
            Group.JoinResponse first = client.join(
                    "group-crash", "", 5_000, List.of("consumer-crash"));
            assertThat(first.errorCode()).isEqualTo(ErrorCode.NONE);
            String crashingMember = first.memberId();
            assertThat(first.generationId()).isEqualTo(1);

            // The first consumer processed the first two records of every partition and crashed
            // before committing the latest one.
            for (int partition = 0; partition < 3; partition++) {
                Group.CommitOffsetResponse commit = client.commitOffset(
                        "group-crash", 1, crashingMember, "consumer-crash", partition, 2);
                assertThat(commit.errorCode()).isEqualTo(ErrorCode.NONE);
            }

            Group.JoinResponse second = client.join(
                    "group-crash", "", 5_000, List.of("consumer-crash"));
            assertThat(second.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(second.generationId()).isEqualTo(2);
            String survivingMember = second.memberId();
            Group.JoinResponse rejoin = client.join(
                    "group-crash", crashingMember, 5_000, List.of("consumer-crash"));
            assertThat(rejoin.errorCode()).isEqualTo(ErrorCode.NONE);

            // Shorten only the crashed member's session, then let the coordinator expire it.
            client.join("group-crash", crashingMember, 200, List.of("consumer-crash"));
            sleep(300);
            cluster.sweepExpiredGroups();

            Group.JoinResponse afterCrash = client.join(
                    "group-crash", survivingMember, 5_000, List.of("consumer-crash"));
            assertThat(afterCrash.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(afterCrash.generationId()).isGreaterThan(2);
            Set<Integer> assigned = new java.util.TreeSet<>();
            for (Group.Assignment assignment : afterCrash.assignments()) {
                if (assignment.topic().equals("consumer-crash")) {
                    assigned.addAll(assignment.partitionIds());
                }
            }
            assertThat(assigned).containsExactlyInAnyOrder(0, 1, 2);

            for (int partition = 0; partition < 3; partition++) {
                Group.FetchOffsetResponse offset = client.fetchOffset(
                        "group-crash", "consumer-crash", partition);
                assertThat(offset.errorCode()).isEqualTo(ErrorCode.NONE);
                assertThat(offset.committedOffset())
                        .as("uncommitted record is replayed from the last commit")
                        .isEqualTo(2);

                Fetch.Response replay = fetch("consumer-crash", partition, 2);
                assertThat(replay.errorCode()).isEqualTo(ErrorCode.NONE);
                assertThat(replay.records()).extracting(Fetch.Record::offset)
                        .containsExactly(2L);
            }
        }
    }

    private double gaugeValue(int brokerId, String name, String topic, int partition) {
        return cluster.node(brokerId)
                .meterRegistry()
                .get(name)
                .tags(
                        "brokerId", Integer.toString(brokerId),
                        "topic", topic,
                        "partition", Integer.toString(partition))
                .gauge()
                .value();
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
