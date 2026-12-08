package com.commitlog.coordination;

import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Group;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * Coordinator-facing service for the four consumer-group APIs (api keys 5-8).
 *
 * <p><strong>Routing gate:</strong> every operation first asks {@link CoordinatorRouter} whether
 * this broker owns the group's internal offsets partition. Non-owners answer
 * {@link ErrorCode#NOT_COORDINATOR} without touching group state, which is what lets clients
 * refresh metadata and retry on the right broker.</p>
 *
 * <p><strong>Member fencing:</strong> heartbeat and commit must present the active
 * {@code generationId} and a known {@code memberId}. {@link ConsumerGroup} converts stale or unknown
 * identities into {@link ErrorCode#REBALANCE_IN_PROGRESS},
 * {@link ErrorCode#ILLEGAL_GENERATION}, or {@link ErrorCode#UNKNOWN_MEMBER_ID}.</p>
 *
 * <p><strong>Offset durability:</strong> a commit is written to {@code __consumer_offsets} before
 * the response is built. {@link #fetchOffset} reads the in-memory cache, which is refreshed only
 * after a successful append, so a caller never observes an offset that is not durable.</p>
 *
 * <p>The clock is injectable so timeout and generation tests do not depend on wall time.</p>
 */
public final class GroupCoordinator {

    private final GroupRegistry groups;
    private final CoordinatorRouter router;
    private final OffsetManager offsets;
    private final LongSupplier clock;

    public GroupCoordinator(
            GroupRegistry groups, CoordinatorRouter router, OffsetManager offsets) {
        this(groups, router, offsets, System::currentTimeMillis);
    }

    public GroupCoordinator(
            GroupRegistry groups,
            CoordinatorRouter router,
            OffsetManager offsets,
            LongSupplier clock) {
        this.groups = Objects.requireNonNull(groups, "groups");
        this.router = Objects.requireNonNull(router, "router");
        this.offsets = Objects.requireNonNull(offsets, "offsets");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Join or rejoin; a new member and any subscription change bump the generation. */
    public Group.JoinResponse join(Group.JoinRequest request) {
        Objects.requireNonNull(request, "request");
        if (!router.isLocalCoordinator(request.groupId())) {
            return new Group.JoinResponse(
                    ErrorCode.NOT_COORDINATOR, -1, request.memberId(), List.of());
        }
        ConsumerGroup group = groups.getOrCreate(request.groupId());
        ConsumerGroup.JoinResult result = group.join(
                request.memberId(),
                request.sessionTimeoutMs(),
                request.topics(),
                clock.getAsLong());
        return new Group.JoinResponse(
                result.errorCode(),
                result.generationId(),
                result.memberId(),
                result.assignments().stream()
                        .map(assignment -> new Group.Assignment(
                                assignment.topic(), assignment.partitionIds()))
                        .toList());
    }

    /** Refresh liveness and report whether the member must rejoin before continuing. */
    public Group.HeartbeatResponse heartbeat(Group.HeartbeatRequest request) {
        Objects.requireNonNull(request, "request");
        if (!router.isLocalCoordinator(request.groupId())) {
            return new Group.HeartbeatResponse(ErrorCode.NOT_COORDINATOR);
        }
        Optional<ConsumerGroup> group = groups.find(request.groupId());
        if (group.isEmpty()) {
            return new Group.HeartbeatResponse(ErrorCode.UNKNOWN_MEMBER_ID);
        }
        return new Group.HeartbeatResponse(
                group.get().heartbeat(request.memberId(), request.generationId(), clock.getAsLong()));
    }

    /**
     * Validate the caller's membership, then append the offset record and publish it to the cache.
     * A failed append returns no success code because the exception propagates to the request
     * router, which maps storage failures to {@link ErrorCode#UNKNOWN_SERVER_ERROR}.
     */
    public Group.CommitOffsetResponse commitOffset(Group.CommitOffsetRequest request) {
        Objects.requireNonNull(request, "request");
        if (!router.isLocalCoordinator(request.groupId())) {
            return new Group.CommitOffsetResponse(ErrorCode.NOT_COORDINATOR);
        }
        if (request.partitionId() < 0 || request.nextOffset() < 0 || request.generationId() < 0) {
            return new Group.CommitOffsetResponse(ErrorCode.INVALID_REQUEST);
        }
        Optional<ConsumerGroup> group = groups.find(request.groupId());
        if (group.isEmpty()) {
            return new Group.CommitOffsetResponse(ErrorCode.UNKNOWN_MEMBER_ID);
        }
        ErrorCode validation = group.get().validateMember(
                request.memberId(), request.generationId());
        if (validation != ErrorCode.NONE) {
            return new Group.CommitOffsetResponse(validation);
        }
        offsets.commit(
                request.groupId(),
                request.topic(),
                request.partitionId(),
                request.generationId(),
                request.nextOffset(),
                clock.getAsLong());
        return new Group.CommitOffsetResponse(ErrorCode.NONE);
    }

    /**
     * Return the latest committed next offset, or {@link Group.FetchOffsetResponse#NO_COMMITTED_OFFSET}
     * when the group has never committed this partition. This is a successful lookup, not an
     * {@link ErrorCode#OFFSET_OUT_OF_RANGE} failure.
     */
    public Group.FetchOffsetResponse fetchOffset(Group.FetchOffsetRequest request) {
        Objects.requireNonNull(request, "request");
        if (!router.isLocalCoordinator(request.groupId())) {
            return new Group.FetchOffsetResponse(
                    ErrorCode.NOT_COORDINATOR, Group.FetchOffsetResponse.NO_COMMITTED_OFFSET);
        }
        if (request.partitionId() < 0) {
            return new Group.FetchOffsetResponse(
                    ErrorCode.INVALID_REQUEST, Group.FetchOffsetResponse.NO_COMMITTED_OFFSET);
        }
        return offsets.lookup(request.groupId(), request.topic(), request.partitionId())
                .map(offset -> new Group.FetchOffsetResponse(ErrorCode.NONE, offset.offset()))
                .orElseGet(() -> new Group.FetchOffsetResponse(
                        ErrorCode.NONE, Group.FetchOffsetResponse.NO_COMMITTED_OFFSET));
    }

    /** Expire silent members; invoked by {@link GroupHeartbeatSweeper} and by tests. */
    public void sweepExpiredMembers() {
        groups.sweepExpired(clock.getAsLong());
    }

    /** Immutable snapshots for the admin API, sorted by group id. */
    public List<GroupSnapshot> groupSnapshots() {
        return groups.snapshots();
    }

    public Optional<GroupSnapshot> groupSnapshot(String groupId) {
        Objects.requireNonNull(groupId, "groupId");
        return groups.snapshot(groupId);
    }
}
