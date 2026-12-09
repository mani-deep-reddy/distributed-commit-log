package com.commitlog;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Broker identity and TCP data-plane settings bound from {@code commitlog.broker.*}.
 *
 * <p>The TCP port is separate from the Spring HTTP port: record traffic must never share the
 * control/observability plane. Port {@code 0} asks the OS for an ephemeral port, which tests use to
 * avoid collisions; the actually bound port is advertised in metadata after startup.</p>
 */
@ConfigurationProperties(prefix = "commitlog.broker")
public class BrokerProperties {

    /** Advertised host used by Metadata responses and peers. */
    private String host = "localhost";

    /** TCP data-plane port; zero binds an ephemeral port. */
    private int tcpPort = 9090;

    /** Upper bound for one consumer/follower fetch response. */
    private int fetchMaxBytes = 1 << 20;

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getTcpPort() {
        return tcpPort;
    }

    public void setTcpPort(int tcpPort) {
        this.tcpPort = tcpPort;
    }

    public int getFetchMaxBytes() {
        return fetchMaxBytes;
    }

    public void setFetchMaxBytes(int fetchMaxBytes) {
        this.fetchMaxBytes = fetchMaxBytes;
    }

    public void validate() {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("commitlog.broker.host must be set");
        }
        if (tcpPort < 0 || tcpPort > 65_535) {
            throw new IllegalArgumentException("commitlog.broker.tcp-port must be in [0, 65535]");
        }
        if (fetchMaxBytes <= 0) {
            throw new IllegalArgumentException("commitlog.broker.fetch-max-bytes must be > 0");
        }
    }
}
