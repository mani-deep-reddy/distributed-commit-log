package com.commitlog.wire;

/**
 * A malformed or unsupported wire input.
 *
 * <p>These exceptions are connection-fatal for inbound frames. Frame length, primitive length, and
 * array-count validation all fail here <em>before</em> allocating based on untrusted lengths.</p>
 */
public final class ProtocolException extends RuntimeException {

    private final ErrorCode errorCode;

    public ProtocolException(ErrorCode errorCode, String message) {
        super(message);
        this.errorCode = errorCode;
    }

    public ProtocolException(ErrorCode errorCode, String message, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
    }

    public ErrorCode errorCode() {
        return errorCode;
    }

    public static ProtocolException malformed(String message) {
        return new ProtocolException(ErrorCode.INVALID_REQUEST, message);
    }

    public static ProtocolException unsupportedVersion(int apiVersion) {
        return new ProtocolException(
                ErrorCode.UNSUPPORTED_VERSION,
                "Unsupported apiVersion " + apiVersion + " (v1 supports only version 1)");
    }

    public static ProtocolException frameTooLarge(int frameLength, int maxFrameBytes) {
        return ProtocolException.malformed(
                "frameLength " + frameLength + " exceeds maxFrameBytes " + maxFrameBytes);
    }
}
