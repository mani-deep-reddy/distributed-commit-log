package com.commitlog.wire;

/**
 * v1 protocol API keys.
 *
 * <p>The numeric ids are part of the wire contract and must never be renumbered.</p>
 */
public enum ApiKey {
    METADATA(1),
    PRODUCE(2),
    FETCH(3),
    REPLICA_FETCH(4),
    JOIN_GROUP(5),
    HEARTBEAT(6),
    COMMIT_OFFSET(7),
    FETCH_OFFSET(8);

    private final short id;

    ApiKey(int id) {
        this.id = (short) id;
    }

    public short id() {
        return id;
    }

    /**
     * Resolve a wire api key. Unknown keys are a malformed/unrequestable operation in v1, so the
     * connection is treated as protocol-fatal rather than guessing at a handler.
     */
    public static ApiKey fromId(int id) {
        for (ApiKey apiKey : values()) {
            if (apiKey.id == id) {
                return apiKey;
            }
        }
        throw ProtocolException.malformed("Unknown apiKey: " + id);
    }
}
