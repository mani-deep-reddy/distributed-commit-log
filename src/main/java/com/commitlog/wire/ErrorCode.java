package com.commitlog.wire;

/**
 * v1 wire error codes.
 *
 * <p>Codes are stable wire values. The retryable flag describes whether a client may retry after
 * refreshing state; it does not mean the same request should be replayed forever. Clients must
 * still enforce a bounded retry budget and timeout.</p>
 */
public enum ErrorCode {
    NONE(0, false),
    UNKNOWN_SERVER_ERROR(1, true),
    CORRUPT_MESSAGE(2, false),
    UNKNOWN_TOPIC_OR_PARTITION(3, true),
    NOT_LEADER_FOR_PARTITION(4, true),
    FENCED_LEADER_EPOCH(5, true),
    OFFSET_OUT_OF_RANGE(6, false),
    REQUEST_TIMED_OUT(7, true),
    NOT_ENOUGH_REPLICAS(8, true),
    DUPLICATE_SEQUENCE(9, false),
    OUT_OF_ORDER_SEQUENCE(10, false),
    NOT_COORDINATOR(11, true),
    REBALANCE_IN_PROGRESS(12, true),
    UNKNOWN_MEMBER_ID(13, true),
    ILLEGAL_GENERATION(14, true),
    INVALID_REQUEST(15, false),
    UNSUPPORTED_VERSION(16, false);

    private final short code;
    private final boolean retryable;

    ErrorCode(int code, boolean retryable) {
        this.code = (short) code;
        this.retryable = retryable;
    }

    public short code() {
        return code;
    }

    public boolean retryable() {
        return retryable;
    }

    public static ErrorCode fromCode(int code) {
        for (ErrorCode errorCode : values()) {
            if (errorCode.code == code) {
                return errorCode;
            }
        }
        throw ProtocolException.malformed("Unknown error code: " + code);
    }
}
