package com.commitlog;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Entry point for a distributed commit-log broker.
 *
 * <p>Checkpoint 0 contains only the Spring Boot scaffold. The binary TCP data plane, partition
 * storage engine, replication/failover state, and consumer-group services are added in the
 * documented slice order.</p>
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class CommitLogApplication {

    public static void main(String[] args) {
        SpringApplication.run(CommitLogApplication.class, args);
    }
}
