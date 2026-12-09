package com.commitlog.admin;

import com.commitlog.coordination.ClusterMetadata;
import java.util.Objects;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * {@code clusterMetadata} health indicator.
 *
 * <p>UP means this broker has a valid metadata snapshot: a non-negative controller id and its own
 * id present in the known broker set. Before cluster join (or after an unrecoverable metadata
 * loss) the indicator reports DOWN so a load balancer does not route clients to a stale node.</p>
 */
public final class ClusterMetadataHealthIndicator implements HealthIndicator {

    private final ClusterMetadata metadata;

    public ClusterMetadataHealthIndicator(ClusterMetadata metadata) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
    }

    @Override
    public Health health() {
        int controllerId = metadata.controllerId();
        boolean localMember = metadata.brokerIds().contains(metadata.localBrokerId());
        if (controllerId < 0 || !localMember) {
            return Health.down()
                    .withDetail("controllerId", controllerId)
                    .withDetail("localBrokerId", metadata.localBrokerId())
                    .withDetail("brokers", metadata.sortedBrokerIds())
                    .build();
        }
        return Health.up()
                .withDetail("controllerId", controllerId)
                .withDetail("localBrokerId", metadata.localBrokerId())
                .withDetail("brokers", metadata.sortedBrokerIds())
                .build();
    }
}
