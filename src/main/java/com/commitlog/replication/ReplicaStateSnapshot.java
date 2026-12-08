package com.commitlog.replication;

import com.commitlog.storage.TopicPartition;
import java.util.Set;

/**
 * Immutable point-in-time view of a partition replica.
 *
 * <p>Metadata and fetch paths read this snapshot instead of taking the replication lock. {@code HW}
 * is always {@code 0 <= HW <= LEO}; consumer reads use {@code HW}, replica reads use {@code LEO}.</p>
 */
public record ReplicaStateSnapshot(
        TopicPartition topicPartition,
        ReplicaRole role,
        int leaderId,
        int leaderEpoch,
        long logEndOffset,
        long highWatermark,
        Set<Integer> isr,
        int minInsyncReplicas) {

    public ReplicaStateSnapshot {
        isr = Set.copyOf(isr);
    }
}
