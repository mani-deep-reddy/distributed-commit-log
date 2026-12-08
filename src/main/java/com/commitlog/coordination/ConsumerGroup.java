package com.commitlog.coordination;

import com.commitlog.wire.ErrorCode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.ToIntFunction;

/**
 * One group's membership, generation, and assignment state machine.
 *
 * <p><strong>Single-writer guard:</strong> every mutating method is {@code synchronized} on this
 * instance, so concurrent joins, heartbeats, sweeps, and commits never race a generation bump.
 * Read paths go through immutable {@link GroupSnapshot}s.</p>
 *
 * <p><strong>Generation fencing:</strong> a JOIN_GROUP that adds a member, changes a subscription,
 * or survives a heartbeat expiry increments {@code generationId}, recomputes assignments, and marks
 * every member except the one that just joined as needing to rejoin. Such members receive
 * {@link ErrorCode#REBALANCE_IN_PROGRESS} until they rejoin; after that, a stale generation gets
 * {@link ErrorCode#ILLEGAL_GENERATION} and an unknown member gets
 * {@link ErrorCode#UNKNOWN_MEMBER_ID}.</p>
 *
 * <p><strong>Heartbeat timeouts:</strong> {@link #sweepExpired(long)} removes silent members and
 * rebalances the survivors. The last member leaving moves the group to {@link GroupState#EMPTY};
 * committed offsets are intentionally retained.</p>
 */
final class ConsumerGroup {

    record JoinResult(ErrorCode errorCode, int generationId, String memberId,
                      List<GroupSnapshot.Assignment> assignments) {

        static JoinResult error(ErrorCode errorCode, String memberId) {
            return new JoinResult(errorCode, -1, memberId == null ? "" : memberId, List.of());
        }
    }

    private static final class Member {

        private final String memberId;
        private final Set<String> topics;
        private long sessionTimeoutMs;
        private long lastHeartbeatMs;
        private List<GroupSnapshot.Assignment> assignments = List.of();

        private Member(String memberId, Set<String> topics, long sessionTimeoutMs, long nowMs) {
            this.memberId = memberId;
            this.topics = topics;
            this.sessionTimeoutMs = sessionTimeoutMs;
            this.lastHeartbeatMs = nowMs;
        }
    }

    private final String groupId;
    private final ToIntFunction<String> partitionCounts;
    private final long defaultSessionTimeoutMs;
    private final Map<String, Member> members = new LinkedHashMap<>();
    private final Set<String> pendingRejoin = new HashSet<>();
    private final Map<String, List<GroupSnapshot.Assignment>> assignments = new HashMap<>();

    private GroupState state = GroupState.EMPTY;
    private int generationId;

    ConsumerGroup(String groupId, ToIntFunction<String> partitionCounts,
                  long defaultSessionTimeoutMs) {
        this.groupId = Objects.requireNonNull(groupId, "groupId");
        this.partitionCounts = Objects.requireNonNull(partitionCounts, "partitionCounts");
        if (defaultSessionTimeoutMs <= 0) {
            throw new IllegalArgumentException("defaultSessionTimeoutMs must be > 0");
        }
        this.defaultSessionTimeoutMs = defaultSessionTimeoutMs;
    }

    /**
     * Join or rejoin the group.
     *
     * <p>An empty {@code requestedMemberId} creates a new member id. A non-empty id that the group
     * does not know is rejected so clients cannot resurrect arbitrary identities.</p>
     */
    synchronized JoinResult join(
            String requestedMemberId, long sessionTimeoutMs, List<String> topics, long nowMs) {
        if (state == GroupState.DEAD) {
            return JoinResult.error(ErrorCode.UNKNOWN_MEMBER_ID, requestedMemberId);
        }
        boolean newMember = requestedMemberId == null || requestedMemberId.isBlank();
        if (!newMember && !members.containsKey(requestedMemberId)) {
            return JoinResult.error(ErrorCode.UNKNOWN_MEMBER_ID, requestedMemberId);
        }

        String memberId = newMember ? newMemberId() : requestedMemberId;
        long effectiveTimeout = sessionTimeoutMs > 0 ? sessionTimeoutMs : defaultSessionTimeoutMs;
        Set<String> subscription = new TreeSet<>(topics);

        Member existing = members.get(memberId);
        if (existing != null && existing.topics.equals(subscription)) {
            existing.sessionTimeoutMs = effectiveTimeout;
            existing.lastHeartbeatMs = nowMs;
            // A pending member has now caught up with the current generation; no extra bump.
            pendingRejoin.remove(memberId);
            state = GroupState.STABLE;
            return success(memberId);
        }

        members.put(memberId, new Member(memberId, subscription, effectiveTimeout, nowMs));
        rebalance(Set.of(memberId));
        return success(memberId);
    }

    /** Record a heartbeat and report whether the member must rejoin before committing again. */
    synchronized ErrorCode heartbeat(String memberId, int requestGenerationId, long nowMs) {
        Member member = members.get(memberId);
        if (member == null) {
            return ErrorCode.UNKNOWN_MEMBER_ID;
        }
        // Pending members are still alive; refreshing the timer keeps them from expiring mid-rejoin.
        member.lastHeartbeatMs = nowMs;
        if (pendingRejoin.contains(memberId)) {
            return ErrorCode.REBALANCE_IN_PROGRESS;
        }
        if (requestGenerationId != generationId) {
            return ErrorCode.ILLEGAL_GENERATION;
        }
        return ErrorCode.NONE;
    }

    /** Validate a COMMIT_OFFSET member/generation pair. Commits do not refresh the heartbeat. */
    synchronized ErrorCode validateMember(String memberId, int requestGenerationId) {
        if (!members.containsKey(memberId)) {
            return ErrorCode.UNKNOWN_MEMBER_ID;
        }
        if (pendingRejoin.contains(memberId)) {
            return ErrorCode.REBALANCE_IN_PROGRESS;
        }
        if (requestGenerationId != generationId) {
            return ErrorCode.ILLEGAL_GENERATION;
        }
        return ErrorCode.NONE;
    }

    /**
     * Expire members whose session timer elapsed, then reassign partitions to the survivors.
     *
     * @return ids of members removed by this sweep
     */
    synchronized List<String> sweepExpired(long nowMs) {
        if (members.isEmpty()) {
            if (state != GroupState.DEAD) {
                state = GroupState.EMPTY;
            }
            return List.of();
        }
        List<String> expired = members.values().stream()
                .filter(member -> nowMs - member.lastHeartbeatMs > member.sessionTimeoutMs)
                .map(member -> member.memberId)
                .toList();
        if (expired.isEmpty()) {
            return List.of();
        }

        expired.forEach(members::remove);
        pendingRejoin.removeAll(expired);
        if (members.isEmpty()) {
            assignments.clear();
            state = GroupState.EMPTY;
            return expired;
        }
        // Survivors are marked pending by rebalance so they rejoin and learn the new assignment.
        rebalance(Set.of());
        return expired;
    }

    synchronized void markDead() {
        state = GroupState.DEAD;
        members.clear();
        pendingRejoin.clear();
        assignments.clear();
    }

    synchronized GroupSnapshot snapshot() {
        List<GroupSnapshot.MemberSnapshot> memberSnapshots = members.values().stream()
                .sorted((left, right) -> left.memberId.compareTo(right.memberId))
                .map(member -> new GroupSnapshot.MemberSnapshot(
                        member.memberId, List.copyOf(member.topics), member.assignments))
                .toList();
        return new GroupSnapshot(groupId, state, generationId, memberSnapshots);
    }

    synchronized int generationId() {
        return generationId;
    }

    synchronized GroupState state() {
        return state;
    }

    private JoinResult success(String memberId) {
        return new JoinResult(
                ErrorCode.NONE,
                generationId,
                memberId,
                assignments.getOrDefault(memberId, List.of()));
    }

    private void rebalance(Set<String> justJoined) {
        state = GroupState.PREPARING_REBALANCE;
        generationId++;
        assignments.clear();
        assignments.putAll(computeAssignments());
        for (Member member : members.values()) {
            member.assignments = assignments.getOrDefault(member.memberId, List.of());
        }
        state = GroupState.COMPLETING_REBALANCE;
        pendingRejoin.clear();
        pendingRejoin.addAll(members.keySet());
        pendingRejoin.removeAll(justJoined);
        state = GroupState.STABLE;
    }

    /**
     * Deterministic range assignment per topic over sorted member ids: contiguous partition ranges,
     * with the first {@code partitions % members} members receiving one extra partition.
     */
    private Map<String, List<GroupSnapshot.Assignment>> computeAssignments() {
        Map<String, List<GroupSnapshot.Assignment>> result = new HashMap<>();
        Map<String, List<String>> subscribersByTopic = new TreeMap<>();
        for (Member member : members.values()) {
            result.put(member.memberId, new ArrayList<>());
            for (String topic : member.topics) {
                subscribersByTopic.computeIfAbsent(topic, ignored -> new ArrayList<>())
                        .add(member.memberId);
            }
        }

        for (Map.Entry<String, List<String>> entry : subscribersByTopic.entrySet()) {
            List<String> subscribers = entry.getValue().stream().sorted().toList();
            int partitionCount = Math.max(0, partitionCounts.applyAsInt(entry.getKey()));
            int base = partitionCount / subscribers.size();
            int extra = partitionCount % subscribers.size();
            int nextPartition = 0;
            for (int index = 0; index < subscribers.size(); index++) {
                int take = base + (index < extra ? 1 : 0);
                List<Integer> partitions = new ArrayList<>(take);
                for (int offset = 0; offset < take; offset++) {
                    partitions.add(nextPartition++);
                }
                result.get(subscribers.get(index))
                        .add(new GroupSnapshot.Assignment(entry.getKey(), partitions));
            }
        }

        result.replaceAll((memberId, list) -> list.stream()
                .sorted((left, right) -> left.topic().compareTo(right.topic()))
                .toList());
        return result;
    }

    private String newMemberId() {
        String memberId;
        do {
            memberId = "member-" + UUID.randomUUID();
        } while (members.containsKey(memberId));
        return memberId;
    }
}
