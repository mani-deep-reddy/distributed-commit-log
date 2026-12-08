package com.commitlog.coordination;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToIntFunction;

/**
 * Registry and lifecycle owner for all consumer groups coordinated by this broker.
 *
 * <p>Groups are created lazily on their first JOIN_GROUP and kept after becoming empty so committed
 * offsets remain queryable. Each group owns its own lock inside {@link ConsumerGroup}; this registry
 * only provides atomic lookup/creation and periodic sweep fan-out.</p>
 */
final class GroupRegistry implements AutoCloseable {

    private final ConcurrentHashMap<String, ConsumerGroup> groups = new ConcurrentHashMap<>();
    private final ToIntFunction<String> partitionCounts;
    private final long defaultSessionTimeoutMs;

    GroupRegistry(ToIntFunction<String> partitionCounts, long defaultSessionTimeoutMs) {
        this.partitionCounts = partitionCounts;
        this.defaultSessionTimeoutMs = defaultSessionTimeoutMs;
    }

    ConsumerGroup getOrCreate(String groupId) {
        return groups.computeIfAbsent(groupId,
                id -> new ConsumerGroup(id, partitionCounts, defaultSessionTimeoutMs));
    }

    Optional<ConsumerGroup> find(String groupId) {
        return Optional.ofNullable(groups.get(groupId));
    }

    List<GroupSnapshot> snapshots() {
        return groups.values().stream()
                .map(ConsumerGroup::snapshot)
                .sorted((left, right) -> left.groupId().compareTo(right.groupId()))
                .toList();
    }

    Optional<GroupSnapshot> snapshot(String groupId) {
        ConsumerGroup group = groups.get(groupId);
        return group == null ? Optional.empty() : Optional.of(group.snapshot());
    }

    void sweepExpired(long nowMs) {
        groups.values().forEach(group -> group.sweepExpired(nowMs));
    }

    @Override
    public void close() {
        groups.values().forEach(ConsumerGroup::markDead);
        groups.clear();
    }
}
