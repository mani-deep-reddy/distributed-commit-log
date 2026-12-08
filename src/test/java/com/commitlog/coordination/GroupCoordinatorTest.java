package com.commitlog.coordination;

import static org.assertj.core.api.Assertions.assertThat;

import com.commitlog.server.GroupApiHandler;
import com.commitlog.storage.LogManager;
import com.commitlog.storage.StorageProperties;
import com.commitlog.storage.TopicPartition;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Group;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Exercises group lifecycle, generation fencing, heartbeat expiry, coordinator routing, and offset
 * commit/fetch through the public coordinator API and the wire adapter.
 */
class GroupCoordinatorTest {

    private static final String GROUP = "orders-group";
    private static final String TOPIC = "orders";

    @TempDir
    Path dataDir;

    private final AtomicLong clock = new AtomicLong(10_000);
    private LogManager logManager;
    private ClusterMetadata metadata;
    private CoordinatorRouter router;
    private OffsetManager offsets;
    private GroupRegistry registry;
    private GroupCoordinator coordinator;

    @BeforeEach
    void setUp() {
        StorageProperties storageProperties = new StorageProperties();
        storageProperties.setDataDir(dataDir);
        logManager = new LogManager(storageProperties);

        metadata = new ClusterMetadata(0);
        metadata.createTopicIfAbsent(OffsetManager.TOPIC_NAME, 4, 1);
        metadata.createTopic(TOPIC, 4, 1);

        CoordinationProperties properties = new CoordinationProperties();
        properties.setOffsetsTopicPartitions(4);
        properties.setOffsetsTopicReplicationFactor(1);

        router = new CoordinatorRouter(
                0,
                properties.getOffsetsTopicPartitions(),
                partition -> metadata.partitionLeader(new TopicPartition(OffsetManager.TOPIC_NAME, partition)));
        offsets = new OffsetManager(logManager, router, properties);
        registry = new GroupRegistry(metadata::partitionCount, 5_000);
        coordinator = new GroupCoordinator(registry, router, offsets, clock::get);
    }

    @AfterEach
    void tearDown() {
        logManager.close();
    }

    @Test
    void firstJoinAssignsMemberAndGenerationOne() {
        Group.JoinResponse response = coordinator.join(join(""));

        assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(response.generationId()).isEqualTo(1);
        assertThat(response.memberId()).isNotBlank();
        assertThat(response.assignments()).hasSize(1);
        assertThat(response.assignments().get(0).topic()).isEqualTo(TOPIC);
        assertThat(response.assignments().get(0).partitionIds())
                .containsExactly(0, 1, 2, 3);
    }

    @Test
    void secondMemberBumpsGenerationAndSplitsPartitionsWithoutOverlap() {
        Group.JoinResponse first = coordinator.join(join(""));
        Group.JoinResponse second = coordinator.join(join(""));

        assertThat(second.generationId()).isEqualTo(first.generationId() + 1);
        assertThat(first.memberId()).isNotEqualTo(second.memberId());

        // The original member missed the rebalance and must rejoin before committing.
        assertThat(coordinator.heartbeat(heartbeat(first)).errorCode())
                .isEqualTo(ErrorCode.REBALANCE_IN_PROGRESS);

        Group.JoinResponse firstRejoin = coordinator.join(
                new Group.JoinRequest(GROUP, first.memberId(), 5_000, List.of(TOPIC)));
        assertThat(firstRejoin.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(firstRejoin.generationId()).isEqualTo(second.generationId());
        assertThat(partitionUnion(firstRejoin, second)).containsExactly(0, 1, 2, 3);
    }

    @Test
    void staleGenerationAndUnknownMemberAreRejected() {
        Group.JoinResponse first = coordinator.join(join(""));
        Group.JoinResponse second = coordinator.join(join(""));
        coordinator.join(new Group.JoinRequest(GROUP, first.memberId(), 5_000, List.of(TOPIC)));

        assertThat(coordinator.heartbeat(new Group.HeartbeatRequest(
                        GROUP, first.generationId(), first.memberId())).errorCode())
                .isEqualTo(ErrorCode.ILLEGAL_GENERATION);
        assertThat(coordinator.heartbeat(new Group.HeartbeatRequest(
                        GROUP, second.generationId(), "member-unknown")).errorCode())
                .isEqualTo(ErrorCode.UNKNOWN_MEMBER_ID);
        assertThat(coordinator.heartbeat(new Group.HeartbeatRequest(
                        "missing-group", 1, "member-any")).errorCode())
                .isEqualTo(ErrorCode.UNKNOWN_MEMBER_ID);
    }

    @Test
    void commitPersistsOffsetAndFetchReturnsIt() {
        Group.JoinResponse joined = coordinator.join(join(""));

        Group.CommitOffsetResponse commit = coordinator.commitOffset(new Group.CommitOffsetRequest(
                GROUP, joined.generationId(), joined.memberId(), TOPIC, 2, 42L));
        assertThat(commit.errorCode()).isEqualTo(ErrorCode.NONE);

        Group.FetchOffsetResponse fetched =
                coordinator.fetchOffset(new Group.FetchOffsetRequest(GROUP, TOPIC, 2));
        assertThat(fetched.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(fetched.committedOffset()).isEqualTo(42L);
        assertThat(fetched.hasCommittedOffset()).isTrue();
    }

    @Test
    void fetchOffsetReturnsMinusOneWhenUncommitted() {
        Group.FetchOffsetResponse fetched =
                coordinator.fetchOffset(new Group.FetchOffsetRequest(GROUP, TOPIC, 3));

        assertThat(fetched.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(fetched.committedOffset()).isEqualTo(-1L);
        assertThat(fetched.hasCommittedOffset()).isFalse();
    }

    @Test
    void commitWithStaleGenerationIsRejectedAndDoesNotPersist() {
        Group.JoinResponse first = coordinator.join(join(""));
        Group.JoinResponse second = coordinator.join(join(""));
        int staleGeneration = first.generationId();

        // Rejoin to clear the pending-rebalance flag, leaving only the generation stale.
        coordinator.join(new Group.JoinRequest(GROUP, first.memberId(), 5_000, List.of(TOPIC)));

        Group.CommitOffsetResponse commit = coordinator.commitOffset(new Group.CommitOffsetRequest(
                GROUP, staleGeneration, first.memberId(), TOPIC, 0, 5L));

        assertThat(commit.errorCode()).isEqualTo(ErrorCode.ILLEGAL_GENERATION);
        assertThat(coordinator.fetchOffset(new Group.FetchOffsetRequest(GROUP, TOPIC, 0))
                .committedOffset()).isEqualTo(-1L);
        assertThat(second.generationId()).isGreaterThan(staleGeneration);
    }

    @Test
    void heartbeatTimeoutReassignsPartitionsToSurvivors() {
        Group.JoinResponse shortLived = coordinator.join(
                new Group.JoinRequest(GROUP, "", 1_000, List.of(TOPIC)));
        Group.JoinResponse survivor = coordinator.join(
                new Group.JoinRequest(GROUP, "", 10_000, List.of(TOPIC)));

        clock.addAndGet(2_000);
        coordinator.sweepExpiredMembers();

        GroupSnapshot snapshot = coordinator.groupSnapshot(GROUP).orElseThrow();
        assertThat(snapshot.members()).extracting(GroupSnapshot.MemberSnapshot::memberId)
                .containsExactly(survivor.memberId());
        assertThat(snapshot.members().get(0).assignments().get(0).partitionIds())
                .containsExactly(0, 1, 2, 3);

        // The survivor was marked pending by the rebalance and rejoins at the current generation.
        assertThat(coordinator.heartbeat(heartbeat(survivor)).errorCode())
                .isEqualTo(ErrorCode.REBALANCE_IN_PROGRESS);
        Group.JoinResponse rejoin = coordinator.join(
                new Group.JoinRequest(GROUP, survivor.memberId(), 10_000, List.of(TOPIC)));
        assertThat(rejoin.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(rejoin.generationId()).isGreaterThan(shortLived.generationId());
    }

    @Test
    void expiringLastMemberMovesGroupToEmptyButKeepsCommittedOffsets() {
        Group.JoinResponse joined = coordinator.join(join(""));
        coordinator.commitOffset(new Group.CommitOffsetRequest(
                GROUP, joined.generationId(), joined.memberId(), TOPIC, 1, 9L));

        clock.addAndGet(10_000);
        coordinator.sweepExpiredMembers();

        GroupSnapshot snapshot = coordinator.groupSnapshot(GROUP).orElseThrow();
        assertThat(snapshot.state()).isEqualTo(GroupState.EMPTY);
        assertThat(snapshot.members()).isEmpty();
        assertThat(coordinator.fetchOffset(new Group.FetchOffsetRequest(GROUP, TOPIC, 1))
                .committedOffset()).isEqualTo(9L);
    }

    @Test
    void unknownTopicJoinsWithoutAssignments() {
        Group.JoinResponse response = coordinator.join(
                new Group.JoinRequest(GROUP, "", 5_000, List.of("missing-topic")));

        assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(response.assignments()).hasSize(1);
        assertThat(response.assignments().get(0).partitionIds()).isEmpty();
    }

    @Test
    void nonCoordinatorRejectsEveryGroupOperation() {
        CoordinatorRouter otherRouter = new CoordinatorRouter(1, 4,
                partition -> metadata.partitionLeader(new TopicPartition(OffsetManager.TOPIC_NAME, partition)));
        GroupRegistry otherRegistry = new GroupRegistry(metadata::partitionCount, 5_000);
        GroupCoordinator other = new GroupCoordinator(
                otherRegistry,
                otherRouter,
                new OffsetManager(logManager, otherRouter, offsetsProperties()),
                clock::get);

        assertThat(other.join(join("")).errorCode()).isEqualTo(ErrorCode.NOT_COORDINATOR);
        assertThat(other.heartbeat(new Group.HeartbeatRequest(GROUP, 1, "member-x")).errorCode())
                .isEqualTo(ErrorCode.NOT_COORDINATOR);
        assertThat(other.commitOffset(new Group.CommitOffsetRequest(
                        GROUP, 1, "member-x", TOPIC, 0, 1L)).errorCode())
                .isEqualTo(ErrorCode.NOT_COORDINATOR);
        Group.FetchOffsetResponse fetched =
                other.fetchOffset(new Group.FetchOffsetRequest(GROUP, TOPIC, 0));
        assertThat(fetched.errorCode()).isEqualTo(ErrorCode.NOT_COORDINATOR);
        assertThat(fetched.committedOffset()).isEqualTo(-1L);
    }

    @Test
    void invalidPartitionOrOffsetValuesReturnInvalidRequest() {
        Group.JoinResponse joined = coordinator.join(join(""));

        assertThat(coordinator.commitOffset(new Group.CommitOffsetRequest(
                        GROUP, joined.generationId(), joined.memberId(), TOPIC, 0, -1L)).errorCode())
                .isEqualTo(ErrorCode.INVALID_REQUEST);
        assertThat(coordinator.fetchOffset(new Group.FetchOffsetRequest(GROUP, TOPIC, -1))
                .errorCode()).isEqualTo(ErrorCode.INVALID_REQUEST);
    }

    @Test
    void wireAdapterDispatchesGroupAndOffsetRequests() {
        GroupApiHandler handler = new GroupApiHandler(coordinator);

        Group.JoinResponse join = (Group.JoinResponse) handler.handle(join(""));
        assertThat(join.errorCode()).isEqualTo(ErrorCode.NONE);

        Group.CommitOffsetResponse commit = (Group.CommitOffsetResponse) handler.handle(
                new Group.CommitOffsetRequest(
                        GROUP, join.generationId(), join.memberId(), TOPIC, 0, 77L));
        assertThat(commit.errorCode()).isEqualTo(ErrorCode.NONE);

        Group.FetchOffsetResponse fetch = (Group.FetchOffsetResponse) handler.handle(
                new Group.FetchOffsetRequest(GROUP, TOPIC, 0));
        assertThat(fetch.committedOffset()).isEqualTo(77L);
    }

    private Group.JoinRequest join(String memberId) {
        return new Group.JoinRequest(GROUP, memberId, 5_000, List.of(TOPIC));
    }

    private static Group.HeartbeatRequest heartbeat(Group.JoinResponse joined) {
        return new Group.HeartbeatRequest(GROUP, joined.generationId(), joined.memberId());
    }

    private static Set<Integer> partitionUnion(Group.JoinResponse left, Group.JoinResponse right) {
        Set<Integer> partitions = new HashSet<>(left.assignments().get(0).partitionIds());
        partitions.addAll(right.assignments().get(0).partitionIds());
        assertThat(left.assignments().get(0).partitionIds())
                .doesNotContainAnyElementsOf(right.assignments().get(0).partitionIds());
        return partitions;
    }

    private static CoordinationProperties offsetsProperties() {
        CoordinationProperties properties = new CoordinationProperties();
        properties.setOffsetsTopicPartitions(4);
        return properties;
    }
}
