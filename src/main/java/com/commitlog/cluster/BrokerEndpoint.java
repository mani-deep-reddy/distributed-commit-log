package com.commitlog.cluster;

import java.util.Objects;

/**
 * Advertised TCP data-plane address of one broker.
 *
 * <p>Metadata responses carry this value so producers, consumers, and follower brokers can route
 * directly to a partition leader. The HTTP/admin plane is intentionally separate and never appears
 * in the binary protocol.</p>
 */
public record BrokerEndpoint(int brokerId, String host, int port) {

    public BrokerEndpoint {
        if (brokerId < 0) {
            throw new IllegalArgumentException("brokerId must be >= 0");
        }
        Objects.requireNonNull(host, "host");
        if (host.isBlank()) {
            throw new IllegalArgumentException("host must not be blank");
        }
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException("port must be in [0, 65535]");
        }
    }
}
