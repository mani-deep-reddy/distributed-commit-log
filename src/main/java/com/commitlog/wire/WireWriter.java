package com.commitlog.wire;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/**
 * Big-endian writer for v1 wire primitives.
 *
 * <p>All multi-byte values use network byte order. Length-prefixed fields validate Java-side size
 * limits (for example STRING uses an INT16 length) before writing so malformed values fail at the
 * producer instead of producing an undecodable frame.</p>
 */
public final class WireWriter {

    @FunctionalInterface
    public interface Encoder<T> {
        void encode(WireWriter writer, T value);
    }

    private final ByteArrayOutputStream output = new ByteArrayOutputStream();

    public WireWriter writeInt8(int value) {
        if (value < Byte.MIN_VALUE || value > Byte.MAX_VALUE) {
            throw ProtocolException.malformed("INT8 out of range: " + value);
        }
        output.write(value);
        return this;
    }

    public WireWriter writeInt16(int value) {
        if (value < Short.MIN_VALUE || value > Short.MAX_VALUE) {
            throw ProtocolException.malformed("INT16 out of range: " + value);
        }
        output.write((value >>> 8) & 0xFF);
        output.write(value & 0xFF);
        return this;
    }

    public WireWriter writeInt32(int value) {
        output.write((value >>> 24) & 0xFF);
        output.write((value >>> 16) & 0xFF);
        output.write((value >>> 8) & 0xFF);
        output.write(value & 0xFF);
        return this;
    }

    public WireWriter writeInt64(long value) {
        output.write((int) (value >>> 56) & 0xFF);
        output.write((int) (value >>> 48) & 0xFF);
        output.write((int) (value >>> 40) & 0xFF);
        output.write((int) (value >>> 32) & 0xFF);
        output.write((int) (value >>> 24) & 0xFF);
        output.write((int) (value >>> 16) & 0xFF);
        output.write((int) (value >>> 8) & 0xFF);
        output.write((int) value & 0xFF);
        return this;
    }

    public WireWriter writeBoolean(boolean value) {
        output.write(value ? 1 : 0);
        return this;
    }

    public WireWriter writeString(String value) {
        Objects.requireNonNull(value, "STRING value");
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > Short.MAX_VALUE) {
            throw ProtocolException.malformed("STRING too long for INT16 length: " + bytes.length);
        }
        writeInt16(bytes.length);
        output.writeBytes(bytes);
        return this;
    }

    public WireWriter writeBytes(byte[] value) {
        Objects.requireNonNull(value, "BYTES value");
        writeInt32(value.length);
        output.writeBytes(value);
        return this;
    }

    /** Null is encoded as the {@code -1} sentinel; empty arrays are encoded with length {@code 0}. */
    public WireWriter writeNullableBytes(byte[] value) {
        if (value == null) {
            return writeInt32(-1);
        }
        return writeBytes(value);
    }

    public <T> WireWriter writeArray(List<T> values, Encoder<T> encoder) {
        Objects.requireNonNull(values, "ARRAY values");
        writeInt32(values.size());
        for (T value : values) {
            encoder.encode(this, value);
        }
        return this;
    }

    public byte[] toByteArray() {
        return output.toByteArray();
    }
}
