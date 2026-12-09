package com.commitlog;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Entry point for a distributed commit-log broker.
 *
 * <p>The binary TCP data plane, segmented storage engine, replication/failover state,
 * consumer-group services, and observability wiring are configured by {@code BrokerConfiguration}
 * and {@code CoordinationConfiguration}. The Spring HTTP plane is limited to admin, health, and
 * metrics; record traffic stays on the TCP listener.</p>
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class CommitLogApplication {

    public static void main(String[] args) {
        SpringApplication.run(CommitLogApplication.class, args);
    }
}
