package com.commitlog.coordination;

/**
 * Consumer-group lifecycle states from {@code docs/lld/coordination-and-service-interfaces.md}.
 *
 * <p>v1 completes a rebalance synchronously inside JOIN_GROUP: Empty -> PreparingRebalance ->
 * CompletingRebalance -> Stable. Members that missed the bump are flagged for rejoin and receive
 * {@code REBALANCE_IN_PROGRESS} on heartbeat/commit until they rejoin at the new generation.</p>
 */
public enum GroupState {
    EMPTY,
    PREPARING_REBALANCE,
    COMPLETING_REBALANCE,
    STABLE,
    DEAD
}
