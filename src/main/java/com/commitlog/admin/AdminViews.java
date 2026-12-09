package com.commitlog.admin;

import java.util.List;

/**
 * Small HTTP-facing view records for the admin API.
 *
 * <p>Keeping request/response shapes here keeps {@link AdminController} a thin adapter over the
 * coordination and metadata services. Domain records such as {@code TopicMetadata},
 * {@code GroupSnapshot}, and {@code CommittedOffset} are serialized directly because they are
 * already immutable snapshots.</p>
 */
public final class AdminViews {

    private AdminViews() {
    }

    /** Topic creation payload; validation lives in {@code ClusterMetadata}. */
    public record CreateTopicRequest(String name, int partitionCount, int replicationFactor) {
    }

    /** Cluster summary used by operators and the Slice 4 harness. */
    public record ClusterView(int localBrokerId, int controllerId, List<Integer> brokerIds) {

        public ClusterView {
            brokerIds = List.copyOf(brokerIds);
        }
    }

    /** Stable JSON error body for admin failures. */
    public record ApiError(String message) {
    }
}
