package com.commitlog.admin;

import com.commitlog.coordination.OffsetManager;
import com.commitlog.replication.ReplicationManager;
import java.util.Objects;
import org.springframework.beans.factory.InitializingBean;

/**
 * Attaches durable-offset observation to the Spring broker.
 *
 * <p>Running in {@link #afterPropertiesSet()} guarantees the commit listener is installed after the
 * coordination beans exist but before {@code BrokerRuntime} opens the TCP listener, so the first
 * consumer commit already creates a lag gauge.</p>
 */
public final class BrokerMetricsBinder implements InitializingBean {

    private final OffsetManager offsets;
    private final ReplicationManager replication;
    private final BrokerMetrics metrics;

    public BrokerMetricsBinder(
            OffsetManager offsets, ReplicationManager replication, BrokerMetrics metrics) {
        this.offsets = Objects.requireNonNull(offsets, "offsets");
        this.replication = Objects.requireNonNull(replication, "replication");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    @Override
    public void afterPropertiesSet() {
        offsets.setCommitListener(committed ->
                ConsumerLagMetrics.register(metrics, offsets, replication, committed));
    }
}
