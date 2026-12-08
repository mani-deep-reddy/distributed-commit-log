package com.commitlog.wire;

/**
 * Marker for all v1 response payloads.
 *
 * <p>Message records live in {@code com.commitlog.wire.message}, grouped by operation. The
 * {@link ProtocolCodec} dispatch switches on the concrete record types and rejects unknown ones
 * defensively, so a future message type cannot be silently encoded with the wrong layout.</p>
 */
public interface WireResponse {

    ApiKey apiKey();
}
