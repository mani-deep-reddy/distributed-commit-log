package com.commitlog.wire;

/**
 * Big-endian reader with bounds checks against the current frame payload.
 *
 * <p>Every length and array count is validated against {@link #remaining()} before allocating or
 * iterating. This is the first line of defence against malformed frames causing OOM or unbounded
 * loops. Reader instances are single-use and not thread-safe.</p>
 */
public final class WireReader {

    @FunctionalInterface
    public interface Decoder<T> {
        T decode(WireReader reader);
    }

    private final byte[] buffer;
    private final int limit;
    private int position;

    public WireReader(byte[] buffer) {
        this(buffer, 0, buffer.length);
    }

    /** Read a slice of an existing buffer without copying it, for example a batch record section. */
    public WireReader(byte[] buffer, int offset, int length) {
        if (offset < 0 || length < 0 || offset > buffer.length - length) {
            throw new IllegalArgumentException("Invalid buffer slice");
        }
        this.buffer = buffer;
        this.position = offset;
        this.limit = offset + length;
    }

    public int remaining() {
        return limit - position;
    }

    public byte readInt8() {
        requireRemaining(1);
        return buffer[position++];
    }

    public short readInt16() {
        requireRemaining(2);
        short value = (short) (((buffer[position] & 0xFF) << 8)
                | (buffer[position + 1] & 0xFF));
        position += 2;
        return value;
    }

    public int readInt32() {
        requireRemaining(4);
        int value = ((buffer[position] & 0xFF) << 24)
                | ((buffer[position + 1] & 0xFF) << 16)
                | ((buffer[position + 2] & 0xFF) << 8)
                | (buffer[position + 3] & 0xFF);
        position += 4;
        return value;
    }

    public long readInt64() {
        requireRemaining(8);
        long value = ((long) (buffer[position] & 0xFF) << 56)
                | ((long) (buffer[position + 1] & 0xFF) << 48)
                | ((long) (buffer[position + 2] & 0xFF) << 40)
                | ((long) (buffer[position + 3] & 0xFF) << 32)
                | ((long) (buffer[position + 4] & 0xFF) << 24)
                | ((long) (buffer[position + 5] & 0xFF) << 16)
                | ((long) (buffer[position + 6] & 0xFF) << 8)
                | (long) (buffer[position + 7] & 0xFF);
        position += 8;
        return value;
    }

    /** {@code BOOLEAN} is exactly 0x00 or 0x01; all other byte values are invalid. */
    public boolean readBoolean() {
        byte value = readInt8();
        if (value == 0) {
            return false;
        }
        if (value == 1) {
            return true;
        }
        throw ProtocolException.malformed("Invalid BOOLEAN value: " + value);
    }

    public String readString() {
        short length = readInt16();
        if (length < 0) {
            throw ProtocolException.malformed("Negative STRING length: " + length);
        }
        return new String(readRaw(length), java.nio.charset.StandardCharsets.UTF_8);
    }

    public byte[] readBytes() {
        int length = readInt32();
        if (length < 0) {
            throw ProtocolException.malformed("Negative BYTES length: " + length);
        }
        return readRaw(length);
    }

    /**
     * {@code -1} is the only null sentinel. {@code 0} is a valid empty array, not null.
     */
    public byte[] readNullableBytes() {
        int length = readInt32();
        if (length < -1) {
            throw ProtocolException.malformed("Invalid NULLABLE_BYTES length: " + length);
        }
        return length == -1 ? null : readRaw(length);
    }

    /**
     * Read an {@code ARRAY<T>}.
     *
     * @param minElementBytes lower bound on the encoded size of one element, used to reject
     *     impossible counts (for example a count of 1,000,000 with only 10 payload bytes left)
     *     before allocating the list.
     */
    public <T> java.util.List<T> readArray(int minElementBytes, Decoder<T> decoder) {
        int count = readInt32();
        if (count < 0) {
            throw ProtocolException.malformed("Negative ARRAY count: " + count);
        }
        if (minElementBytes > 0 && count > remaining() / minElementBytes) {
            throw ProtocolException.malformed(
                    "ARRAY count " + count + " cannot fit in remaining " + remaining() + " bytes");
        }
        java.util.List<T> values = new java.util.ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            values.add(decoder.decode(this));
        }
        return java.util.List.copyOf(values);
    }

    /** Reject payloads that decode only partially; v1 has no forward-compatible trailing fields. */
    public void requireFullyConsumed() {
        if (remaining() != 0) {
            throw ProtocolException.malformed("Trailing payload bytes: " + remaining());
        }
    }

    private byte[] readRaw(int length) {
        requireRemaining(length);
        byte[] value = java.util.Arrays.copyOfRange(buffer, position, position + length);
        position += length;
        return value;
    }

    private void requireRemaining(int bytesNeeded) {
        if (bytesNeeded < 0 || bytesNeeded > remaining()) {
            throw ProtocolException.malformed(
                    "Truncated payload: need " + bytesNeeded + " bytes, have " + remaining());
        }
    }
}
