package com.commitlog.coordination;

import java.util.Objects;
import java.util.OptionalInt;
import java.util.function.IntFunction;

/**
 * Maps a consumer group to the broker that coordinates it.
 *
 * <p>Groups hash deterministically onto an internal offsets-topic partition
 * ({@code floorMod(groupId.hashCode(), partitionCount)}); the leader of that partition is the
 * coordinator. Requests handled by any other broker must return {@code NOT_COORDINATOR} so clients
 * refresh coordinator metadata and retry on the right node.</p>
 */
public final class CoordinatorRouter {

    private final int localBrokerId;
    private final int offsetsTopicPartitions;
    private final IntFunction<OptionalInt> partitionLeaderLookup;

    public CoordinatorRouter(
            int localBrokerId,
            int offsetsTopicPartitions,
            IntFunction<OptionalInt> partitionLeaderLookup) {
        if (localBrokerId < 0) {
            throw new IllegalArgumentException("localBrokerId must be >= 0");
        }
        if (offsetsTopicPartitions <= 0) {
            throw new IllegalArgumentException("offsetsTopicPartitions must be > 0");
        }
        this.localBrokerId = localBrokerId;
        this.offsetsTopicPartitions = offsetsTopicPartitions;
        this.partitionLeaderLookup = Objects.requireNonNull(
                partitionLeaderLookup, "partitionLeaderLookup");
    }

    public int localBrokerId() {
        return localBrokerId;
    }

    public int offsetsTopicPartitions() {
        return offsetsTopicPartitions;
    }

    /** Internal offsets partition that owns every commit for this group. */
    public int offsetPartition(String groupId) {
        Objects.requireNonNull(groupId, "groupId");
        return Math.floorMod(groupId.hashCode(), offsetsTopicPartitions);
    }

    /** Current coordinator, or empty when metadata has no leader for the offsets partition. */
    public OptionalInt coordinatorFor(String groupId) {
        return partitionLeaderLookup.apply(offsetPartition(groupId));
    }

    public boolean isLocalCoordinator(String groupId) {
        return coordinatorFor(groupId).orElse(-1) == localBrokerId;
    }
}
