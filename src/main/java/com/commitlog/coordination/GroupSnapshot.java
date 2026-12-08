package com.commitlog.coordination;

import java.util.List;
import java.util.Objects;

/**
 * Immutable point-in-time view of one consumer group, used by the admin API and tests.
 *
 * <p>Snapshots are copied under the group's lock, so readers never observe a half-applied
 * generation bump or a partially recomputed assignment.</p>
 */
public record GroupSnapshot(
        String groupId,
        GroupState state,
        int generationId,
        List<MemberSnapshot> members) {

    public GroupSnapshot {
        Objects.requireNonNull(groupId, "groupId");
        Objects.requireNonNull(state, "state");
        members = List.copyOf(Objects.requireNonNull(members, "members"));
    }

    public record MemberSnapshot(
            String memberId,
            List<String> topics,
            List<Assignment> assignments) {

        public MemberSnapshot {
            Objects.requireNonNull(memberId, "memberId");
            topics = List.copyOf(Objects.requireNonNull(topics, "topics"));
            assignments = List.copyOf(Objects.requireNonNull(assignments, "assignments"));
        }
    }

    public record Assignment(String topic, List<Integer> partitionIds) {

        public Assignment {
            Objects.requireNonNull(topic, "topic");
            partitionIds = List.copyOf(Objects.requireNonNull(partitionIds, "partitionIds"));
        }
    }
}
