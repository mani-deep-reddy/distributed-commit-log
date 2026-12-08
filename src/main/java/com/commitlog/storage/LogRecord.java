package com.commitlog.storage;

/**
 * A record read from a partition log. Offsets are absolute partition offsets.
 */
public record LogRecord(long offset, long timestampMs, byte[] key, byte[] value) {
}
