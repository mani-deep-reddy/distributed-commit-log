package com.commitlog.storage;

/**
 * Result of a successful append.
 *
 * <p>{@code logEndOffset} is the next offset to write (LEO), not the last written offset.</p>
 */
public record AppendResult(long baseOffset, int recordCount, long logEndOffset, int leaderEpoch) {
}
