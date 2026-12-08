package com.commitlog.storage;

/**
 * The requested offset is outside the retained log range.
 *
 * <p>This is the storage-layer signal that maps to {@code OFFSET_OUT_OF_RANGE} on the wire. It is
 * unrelated to the valid {@code -1} "no committed offset" sentinel used by FETCH_OFFSET.</p>
 */
public final class OffsetOutOfRangeException extends StorageException {

    private final long fetchOffset;
    private final long earliestOffset;
    private final long logEndOffset;

    public OffsetOutOfRangeException(long fetchOffset, long earliestOffset, long logEndOffset) {
        super("Offset " + fetchOffset + " outside retained range [" + earliestOffset + ", "
                + logEndOffset + "]");
        this.fetchOffset = fetchOffset;
        this.earliestOffset = earliestOffset;
        this.logEndOffset = logEndOffset;
    }

    public long fetchOffset() {
        return fetchOffset;
    }

    public long earliestOffset() {
        return earliestOffset;
    }

    public long logEndOffset() {
        return logEndOffset;
    }
}
