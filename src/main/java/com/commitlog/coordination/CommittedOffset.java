package com.commitlog.coordination;

/**
 * Latest durable offset committed by a consumer group for one partition.
 *
 * <p>{@code offset} is the next offset the consumer will read, not the last processed offset.
 * Records are append-only in {@code __consumer_offsets}; the newest record per key wins.</p>
 */
public record CommittedOffset(
        String groupId,
        String topic,
        int partitionId,
        long offset,
        int generationId,
        long timestampMs) {

    public CommittedOffset {
        if (partitionId < 0) {
            throw new IllegalArgumentException("partitionId must be >= 0");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        if (generationId < 0) {
            throw new IllegalArgumentException("generationId must be >= 0");
        }
    }
}
