package com.commitlog.wire;

import java.util.Objects;

/**
 * A decoded length-prefixed frame.
 *
 * <p>{@code frameLength} on the wire is {@code 8 + payload.length}: apiKey (2), apiVersion (2), and
 * correlationId (4) are included, but the frameLength field itself is not. The payload array is
 * treated as immutable by this layer once constructed.</p>
 */
public record Frame(ApiKey apiKey, int apiVersion, int correlationId, byte[] payload) {

    public Frame {
        Objects.requireNonNull(apiKey, "apiKey");
        Objects.requireNonNull(payload, "payload");
    }

    public int frameLength() {
        return FrameCodec.HEADER_BYTES + payload.length;
    }
}
