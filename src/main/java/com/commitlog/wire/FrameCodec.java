package com.commitlog.wire;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.Optional;

/**
 * Length-prefixed v1 frame codec.
 *
 * <pre>
 * +----------------+------------+--------------+-----------------+-------------------+
 * | frameLength(4) | apiKey(2)  | apiVersion(2)| correlationId(4)| payload(variable) |
 * +----------------+------------+--------------+-----------------+-------------------+
 * </pre>
 *
 * <p>{@code frameLength} covers the 8-byte header after itself plus the payload. It is validated
 * against {@code 8 <= frameLength <= maxFrameBytes} before any body buffer is allocated. Instances
 * are stateless and safe to share, but each stream should be read by one owner.</p>
 */
public final class FrameCodec {

    /** apiKey (2) + apiVersion (2) + correlationId (4). */
    public static final int HEADER_BYTES = 8;

    /** v1 default upper bound; protects broker memory from untrusted frame lengths. */
    public static final int DEFAULT_MAX_FRAME_BYTES = 16 * 1024 * 1024;

    private final int maxFrameBytes;

    public FrameCodec() {
        this(DEFAULT_MAX_FRAME_BYTES);
    }

    public FrameCodec(int maxFrameBytes) {
        if (maxFrameBytes < HEADER_BYTES) {
            throw new IllegalArgumentException(
                    "maxFrameBytes must be >= " + HEADER_BYTES + " but was " + maxFrameBytes);
        }
        this.maxFrameBytes = maxFrameBytes;
    }

    public int maxFrameBytes() {
        return maxFrameBytes;
    }

    /**
     * Read one frame.
     *
     * @return {@link Optional#empty()} only for a clean EOF before the next length prefix; a
     *     partially read length prefix or body is a protocol error.
     */
    public Optional<Frame> readFrame(InputStream input) throws IOException {
        byte[] lengthBytes = input.readNBytes(4);
        if (lengthBytes.length == 0) {
            return Optional.empty();
        }
        if (lengthBytes.length != 4) {
            throw ProtocolException.malformed("Truncated frameLength prefix");
        }

        int frameLength = readInt32(lengthBytes, 0);
        if (frameLength < HEADER_BYTES) {
            throw ProtocolException.malformed("frameLength below minimum: " + frameLength);
        }
        if (frameLength > maxFrameBytes) {
            throw ProtocolException.frameTooLarge(frameLength, maxFrameBytes);
        }

        // Allocation happens only after the length passed both bounds checks above.
        byte[] body = input.readNBytes(frameLength);
        if (body.length != frameLength) {
            throw ProtocolException.malformed(
                    "Truncated frame body: expected " + frameLength + " bytes, got " + body.length);
        }

        ApiKey apiKey = ApiKey.fromId(readInt16(body, 0));
        int apiVersion = readInt16(body, 2);
        int correlationId = readInt32(body, 4);
        byte[] payload = Arrays.copyOfRange(body, HEADER_BYTES, body.length);
        return Optional.of(new Frame(apiKey, apiVersion, correlationId, payload));
    }

    /**
     * Write one frame. Callers writing from multiple threads must serialize access; use
     * {@link FrameWriter}, which owns the per-connection write lock.
     */
    public void writeFrame(OutputStream output, Frame frame) throws IOException {
        int payloadLength = frame.payload().length;
        if (payloadLength > maxFrameBytes - HEADER_BYTES) {
            throw ProtocolException.frameTooLarge(HEADER_BYTES + payloadLength, maxFrameBytes);
        }

        int frameLength = HEADER_BYTES + payloadLength;
        WireWriter header = new WireWriter()
                .writeInt32(frameLength)
                .writeInt16(frame.apiKey().id())
                .writeInt16(frame.apiVersion())
                .writeInt32(frame.correlationId());

        output.write(header.toByteArray());
        output.write(frame.payload());
    }

    private static short readInt16(byte[] bytes, int offset) {
        return (short) (((bytes[offset] & 0xFF) << 8) | (bytes[offset + 1] & 0xFF));
    }

    private static int readInt32(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24)
                | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8)
                | (bytes[offset + 3] & 0xFF);
    }
}
