package com.commitlog.replication;

/**
 * Successful produce outcome.
 *
 * <p>{@code duplicate} is true when the same {@code (producerId, baseSequence)} batch was retried.
 * The original {@code baseOffset}/{@code recordCount} are returned and no new offsets are written,
 * which is the idempotent success path required by v1.</p>
 */
public record ProduceOutcome(
        long baseOffset,
        int recordCount,
        long logEndOffset,
        int leaderEpoch,
        boolean duplicate) {
}
