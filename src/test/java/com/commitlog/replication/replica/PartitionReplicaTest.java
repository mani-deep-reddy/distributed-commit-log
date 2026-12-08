package com.commitlog.replication.replica;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.commitlog.replication.ProduceOutcome;
import com.commitlog.replication.ReplicaRole;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.replication.ReplicationException;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.ReplicationProperties;
import com.commitlog.storage.LogManager;
import com.commitlog.storage.LogRecord;
import com.commitlog.storage.RecordInput;
import com.commitlog.storage.StorageProperties;
import com.commitlog.storage.TopicPartition;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PartitionReplicaTest {

    private static final TopicPartition ORDERS = new TopicPartition("orders", 0);

    @TempDir
    Path tempDir;

    @Test
    void singleReplicaAppendImmediatelyAdvancesTheHighWatermark() {
        try (Fixture fixture = fixture(properties(10_000, 1, 100, 1_000), false)) {
            ProduceOutcome outcome = fixture.leader.append(1, 1, 0, batch(3, "a"));

            assertThat(outcome.baseOffset()).isZero();
            assertThat(outcome.recordCount()).isEqualTo(3);
            assertThat(outcome.logEndOffset()).isEqualTo(3);
            assertThat(outcome.duplicate()).isFalse();
            assertThat(fixture.leader.highWatermark()).isEqualTo(3);
            assertThat(fixture.leader.snapshot().isr()).containsExactly(0);
            assertThat(offsets(fixture.leader.fetchCommitted(0, 1 << 20)))
                    .containsExactly(0L, 1L, 2L);
            assertThatCode(() -> fixture.leader.awaitHighWatermark(3, 100))
                    .doesNotThrowAnyException();
        }
    }

    @Test
    void multiReplicaWaitsForFollowerProgressBeforeExposingRecords() {
        try (Fixture fixture = fixture(properties(10_000, 1, 100, 1_000), true)) {
            fixture.leader.append(1, 1, 0, batch(3, "a"));

            assertThat(fixture.leader.highWatermark()).isZero();
            assertThat(fixture.leader.fetchCommitted(0, 1 << 20)).isEmpty();

            PartitionReplica.ReplicaFetchResult fetch =
                    fixture.leader.fetchReplica(1, 1, 0, 1 << 20);
            assertThat(offsets(fetch.records())).containsExactly(0L, 1L, 2L);
            assertThat(fetch.highWatermark()).isZero();
            assertThat(fetch.leaderLogEndOffset()).isEqualTo(3);

            fixture.follower.appendReplicated(
                    1, 0, fetch.highWatermark(), inputs(fetch.records()));
            assertThat(fixture.follower.logEndOffset()).isEqualTo(3);
            assertThat(fixture.follower.highWatermark()).isZero();

            fixture.leader.acknowledgeFollower(1, 1, 3, System.currentTimeMillis());
            assertThat(fixture.leader.highWatermark()).isEqualTo(3);
            assertThat(offsets(fixture.leader.fetchCommitted(0, 1 << 20)))
                    .containsExactly(0L, 1L, 2L);

            PartitionReplica.ReplicaFetchResult empty =
                    fixture.leader.fetchReplica(1, 1, 3, 1 << 20);
            assertThat(empty.records()).isEmpty();
            assertThat(empty.highWatermark()).isEqualTo(3);

            fixture.follower.appendReplicated(1, 3, empty.highWatermark(), List.of());
            assertThat(fixture.follower.highWatermark()).isEqualTo(3);
        }
    }

    @Test
    void acksAllTimeoutIsFollowedBySuccessOnceTheFollowerCatchesUp() {
        try (Fixture fixture = fixture(properties(10_000, 1, 100, 1_000), true)) {
            fixture.leader.append(1, 1, 0, batch(2, "a"));

            assertThatThrownBy(() -> fixture.leader.awaitHighWatermark(2, 50))
                    .isInstanceOf(ReplicationException.AcksTimeout.class);

            PartitionReplica.ReplicaFetchResult fetch =
                    fixture.leader.fetchReplica(1, 1, 0, 1 << 20);
            fixture.follower.appendReplicated(
                    1, 0, fetch.highWatermark(), inputs(fetch.records()));
            fixture.leader.acknowledgeFollower(1, 1, 2, System.currentTimeMillis());

            assertThatCode(() -> fixture.leader.awaitHighWatermark(2, 1_000))
                    .doesNotThrowAnyException();
        }
    }

    @Test
    void staleLeaderEpochsAreFencedAndFollowersCannotProduce() {
        try (Fixture fixture = fixture(properties(10_000, 1, 100, 1_000), true)) {
            assertThatThrownBy(() -> fixture.leader.append(0, 1, 0, batch(1, "a")))
                    .isInstanceOf(ReplicationException.FencedLeaderEpoch.class);
            assertThatThrownBy(() -> fixture.leader.fetchReplica(1, 0, 0, 1024))
                    .isInstanceOf(ReplicationException.FencedLeaderEpoch.class);
            assertThatThrownBy(() -> fixture.follower.append(1, 1, 0, batch(1, "a")))
                    .isInstanceOf(ReplicationException.NotLeader.class);
            assertThatThrownBy(() -> fixture.follower.appendReplicated(
                    0, 0, 0, batch(1, "a")))
                    .isInstanceOf(ReplicationException.FencedLeaderEpoch.class);
        }
    }

    @Test
    void slowFollowerShrinksOutOfIsrThenRejoinsWhenCaughtUp() {
        try (Fixture fixture = fixture(properties(50, 1, 100, 1_000), true)) {
            fixture.leader.append(1, 1, 0, batch(3, "a"));

            fixture.leader.sweepIsr(System.currentTimeMillis() + 1_000);
            assertThat(fixture.leader.snapshot().isr()).containsExactly(0);
            assertThat(fixture.leader.highWatermark()).isEqualTo(3);
            assertThat(offsets(fixture.leader.fetchCommitted(0, 1 << 20)))
                    .containsExactly(0L, 1L, 2L);

            PartitionReplica.ReplicaFetchResult fetch =
                    fixture.leader.fetchReplica(1, 1, 0, 1 << 20);
            fixture.follower.appendReplicated(
                    1, 0, fetch.highWatermark(), inputs(fetch.records()));
            fixture.leader.acknowledgeFollower(1, 1, 3, System.currentTimeMillis());

            assertThat(fixture.leader.snapshot().isr()).containsExactlyInAnyOrder(0, 1);
            assertThat(fixture.leader.highWatermark()).isEqualTo(3);
        }
    }

    @Test
    void minInsyncReplicasRejectsAcksAllWhenTheIsrIsTooSmall() {
        try (Fixture fixture = fixture(properties(50, 2, 100, 1_000), true)) {
            fixture.leader.append(1, 1, 0, batch(2, "a"));
            fixture.leader.sweepIsr(System.currentTimeMillis() + 1_000);

            assertThat(fixture.leader.snapshot().isr()).containsExactly(0);
            assertThatThrownBy(fixture.leader::requireMinInsyncReplicas)
                    .isInstanceOf(ReplicationException.NotEnoughReplicas.class);
        }
    }

    @Test
    void failoverPromotesFollowerAndTruncatesTheDivergentOldLeader() {
        try (Fixture fixture = fixture(properties(10_000, 1, 100, 1_000), true)) {
            fixture.leader.append(1, 1, 0, batch(3, "a"));
            PartitionReplica.ReplicaFetchResult fetch =
                    fixture.leader.fetchReplica(1, 1, 0, 1 << 20);
            fixture.follower.appendReplicated(
                    1, 0, fetch.highWatermark(), inputs(fetch.records()));
            fixture.leader.acknowledgeFollower(1, 1, 3, System.currentTimeMillis());

            // Uncommitted tail on the old leader: HW is 3, leader LEO becomes 5.
            fixture.leader.append(1, 99, 0, batch(2, "b"));
            assertThat(fixture.leader.logEndOffset()).isEqualTo(5);
            assertThat(fixture.leader.highWatermark()).isEqualTo(3);

            fixture.follower.promoteToLeader(1, 2);
            assertThat(fixture.follower.role()).isEqualTo(ReplicaRole.LEADER);
            assertThat(fixture.follower.leaderEpoch()).isEqualTo(2);
            assertThat(fixture.follower.logEndOffset()).isEqualTo(3);
            assertThat(fixture.follower.highWatermark()).isEqualTo(3);
            assertThat(fixture.follower.snapshot().isr()).containsExactly(1);

            fixture.leader.alignToLeader(1, 2, 3, 3);
            assertThat(fixture.leader.role()).isEqualTo(ReplicaRole.FOLLOWER);
            assertThat(fixture.leader.leaderId()).isEqualTo(1);
            assertThat(fixture.leader.logEndOffset()).isEqualTo(3);
            assertThat(fixture.leader.highWatermark()).isEqualTo(3);

            assertThatThrownBy(() -> fixture.leader.append(2, 1, 0, batch(1, "c")))
                    .isInstanceOf(ReplicationException.NotLeader.class);
            assertThatThrownBy(() -> fixture.leader.append(1, 1, 0, batch(1, "c")))
                    .isInstanceOf(ReplicationException.FencedLeaderEpoch.class);

            ProduceOutcome afterPromotion = fixture.follower.append(2, 1, 0, batch(1, "c"));
            assertThat(afterPromotion.baseOffset()).isEqualTo(3);
            assertThat(fixture.follower.logEndOffset()).isEqualTo(4);
            assertThat(fixture.follower.highWatermark()).isEqualTo(4);
        }
    }

    @Test
    void producerRetriesReturnOriginalOffsetsAndRejectGaps() {
        try (Fixture fixture = fixture(properties(10_000, 1, 100, 1_000), false)) {
            ProduceOutcome first = fixture.leader.append(1, 42, 0, batch(2, "a"));
            assertThat(first.baseOffset()).isZero();
            assertThat(first.recordCount()).isEqualTo(2);

            ProduceOutcome retry = fixture.leader.append(1, 42, 0, batch(2, "a"));
            assertThat(retry.baseOffset()).isZero();
            assertThat(retry.recordCount()).isEqualTo(2);
            assertThat(retry.duplicate()).isTrue();
            assertThat(fixture.leader.logEndOffset()).isEqualTo(2);
            assertThat(fixture.leader.fetchCommitted(0, 1 << 20)).hasSize(2);

            assertThatThrownBy(() -> fixture.leader.append(1, 42, 0, batch(1, "a")))
                    .isInstanceOf(ReplicationException.OutOfOrderSequence.class);
            assertThatThrownBy(() -> fixture.leader.append(1, 42, 1, batch(1, "b")))
                    .isInstanceOf(ReplicationException.OutOfOrderSequence.class);

            ProduceOutcome next = fixture.leader.append(1, 42, 2, batch(2, "b"));
            assertThat(next.baseOffset()).isEqualTo(2);
            assertThat(next.duplicate()).isFalse();

            ProduceOutcome nextRetry = fixture.leader.append(1, 42, 2, batch(2, "b"));
            assertThat(nextRetry.baseOffset()).isEqualTo(2);
            assertThat(nextRetry.duplicate()).isTrue();
        }
    }

    @Test
    void dedupWindowIsBoundedSoEvictedRetriesAreRejected() {
        try (Fixture fixture = fixture(properties(10_000, 1, 1, 2), false)) {
            fixture.leader.append(1, 7, 0, batch(1, "a"));
            fixture.leader.append(1, 7, 1, batch(1, "b"));

            assertThatThrownBy(() -> fixture.leader.append(1, 7, 0, batch(1, "a")))
                    .isInstanceOf(ReplicationException.OutOfOrderSequence.class);
        }
    }

    @Test
    void followerAppendIsIdempotentButRejectsGapsAndPartialOverlap() {
        try (Fixture fixture = fixture(properties(10_000, 1, 100, 1_000), true)) {
            fixture.leader.append(1, 1, 0, batch(2, "a"));
            PartitionReplica.ReplicaFetchResult fetch =
                    fixture.leader.fetchReplica(1, 1, 0, 1 << 20);

            fixture.follower.appendReplicated(
                    1, 0, fetch.highWatermark(), inputs(fetch.records()));
            fixture.follower.appendReplicated(
                    1, 0, fetch.highWatermark(), inputs(fetch.records()));
            assertThat(fixture.follower.logEndOffset()).isEqualTo(2);

            assertThatThrownBy(() -> fixture.follower.appendReplicated(
                    1, 3, 3, batch(1, "gap")))
                    .isInstanceOf(ReplicationException.OutOfOrderSequence.class);
            assertThatThrownBy(() -> fixture.follower.appendReplicated(
                    1, 1, 3, batch(2, "overlap")))
                    .isInstanceOf(ReplicationException.OutOfOrderSequence.class);
        }
    }

    @Test
    void snapshotsAreImmutable() {
        try (Fixture fixture = fixture(properties(10_000, 1, 100, 1_000), false)) {
            ReplicaStateSnapshot before = fixture.leader.snapshot();
            fixture.leader.append(1, 1, 0, batch(1, "a"));
            ReplicaStateSnapshot after = fixture.leader.snapshot();

            assertThat(before.logEndOffset()).isZero();
            assertThat(before.highWatermark()).isZero();
            assertThat(after.logEndOffset()).isEqualTo(1);
            assertThat(after.highWatermark()).isEqualTo(1);
            assertThat(after.isr()).containsExactly(0);
        }
    }

    private Fixture fixture(ReplicationProperties properties, boolean withFollower) {
        StorageProperties leaderStorage = storage(tempDir.resolve("leader"));
        StorageProperties followerStorage = storage(tempDir.resolve("follower"));
        LogManager leaderLogs = new LogManager(leaderStorage);
        LogManager followerLogs = withFollower ? new LogManager(followerStorage) : null;
        ReplicationManager leaderManager =
                new ReplicationManager(leaderLogs, copy(properties, 0));
        ReplicationManager followerManager = withFollower
                ? new ReplicationManager(followerLogs, copy(properties, 1))
                : null;
        Set<Integer> assigned = withFollower ? Set.of(0, 1) : Set.of(0);
        PartitionReplica leader = leaderManager.createLeader(ORDERS, 0, 1, assigned);
        PartitionReplica follower = withFollower
                ? followerManager.createFollower(ORDERS, 1, 0, 1, assigned)
                : null;
        return new Fixture(leaderManager, followerManager, leader, follower);
    }

    private StorageProperties storage(Path dataDir) {
        StorageProperties properties = new StorageProperties();
        properties.setDataDir(dataDir);
        properties.setSegmentMaxBytes(1 << 20);
        properties.setIndexIntervalBytes(16);
        properties.setRetentionMs(0);
        properties.setRetentionBytes(0);
        return properties;
    }

    private static ReplicationProperties properties(
            long lagMs, int minInsyncReplicas, int dedupWindow, int dedupProducers) {
        ReplicationProperties properties = new ReplicationProperties();
        properties.setReplicaLagTimeMaxMs(lagMs);
        properties.setMinInsyncReplicas(minInsyncReplicas);
        properties.setProducerDedupWindowBatches(dedupWindow);
        properties.setProducerDedupMaxProducers(dedupProducers);
        return properties;
    }

    private static ReplicationProperties copy(ReplicationProperties source, int replicaId) {
        ReplicationProperties copy = new ReplicationProperties();
        copy.setReplicaId(replicaId);
        copy.setReplicaLagTimeMaxMs(source.getReplicaLagTimeMaxMs());
        copy.setMinInsyncReplicas(source.getMinInsyncReplicas());
        copy.setProducerDedupWindowBatches(source.getProducerDedupWindowBatches());
        copy.setProducerDedupMaxProducers(source.getProducerDedupMaxProducers());
        return copy;
    }

    private static List<RecordInput> batch(int count, String prefix) {
        List<RecordInput> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(new RecordInput(
                    ("key-" + prefix + "-" + i).getBytes(StandardCharsets.UTF_8),
                    ("value-" + prefix + "-" + i).getBytes(StandardCharsets.UTF_8),
                    1_000L + i));
        }
        return records;
    }

    private static List<RecordInput> inputs(List<LogRecord> records) {
        return records.stream()
                .map(record -> new RecordInput(
                        record.key(), record.value(), record.timestampMs()))
                .toList();
    }

    private static List<Long> offsets(List<LogRecord> records) {
        return records.stream().map(LogRecord::offset).toList();
    }

    private static final class Fixture implements AutoCloseable {
        private final ReplicationManager leaderManager;
        private final ReplicationManager followerManager;
        private final PartitionReplica leader;
        private final PartitionReplica follower;

        private Fixture(
                ReplicationManager leaderManager,
                ReplicationManager followerManager,
                PartitionReplica leader,
                PartitionReplica follower) {
            this.leaderManager = leaderManager;
            this.followerManager = followerManager;
            this.leader = leader;
            this.follower = follower;
        }

        @Override
        public void close() {
            if (followerManager != null) {
                followerManager.close();
            }
            leaderManager.close();
        }
    }
}
