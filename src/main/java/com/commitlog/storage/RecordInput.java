package com.commitlog.storage;

/**
 * A record supplied by a producer. The partition log assigns the real offset when appending.
 *
 * <p>Null and empty key/value byte arrays must remain distinct all the way to disk.</p>
 */
public record RecordInput(byte[] key, byte[] value, long timestampMs) {
}
