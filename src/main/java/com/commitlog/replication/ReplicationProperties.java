package com.commitlog.replication;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Replication settings bound from {@code commitlog.replication.*}.
 *
 * <p>All external keys are kebab-case and live under a single {@code commitlog.replication} prefix:
 * {@code replica-id}, {@code replica-lag-time-max-ms}, {@code min-insync-replicas},
 * {@code producer-dedup-window-batches}, and {@code producer-dedup-max-producers}. Spring Boot
 * relaxed binding maps them to the camelCase setters below. Do not also expose dotted aliases such
 * as {@code replica.lag.time.max.ms}; one naming style keeps YAML, docs, and tests aligned.</p>
 */
@ConfigurationProperties(prefix = "commitlog.replication")
public class ReplicationProperties {

    /** Broker id of this process; used by the convenience replica-creation overloads. */
    private int replicaId = 0;

    /** A follower not caught up for this long is removed from the ISR. */
    private long replicaLagTimeMaxMs = 10_000;

    /** Minimum ISR size required before an {@code acks=all} produce may complete. */
    private int minInsyncReplicas = 1;

    /** Bounded per-producer batch window used to recognize retried batches. */
    private int producerDedupWindowBatches = 100;

    /** Bounded number of producer ids retained per partition. */
    private int producerDedupMaxProducers = 1_000;

    public int getReplicaId() {
        return replicaId;
    }

    public void setReplicaId(int replicaId) {
        this.replicaId = replicaId;
    }

    public long getReplicaLagTimeMaxMs() {
        return replicaLagTimeMaxMs;
    }

    public void setReplicaLagTimeMaxMs(long replicaLagTimeMaxMs) {
        this.replicaLagTimeMaxMs = replicaLagTimeMaxMs;
    }

    public int getMinInsyncReplicas() {
        return minInsyncReplicas;
    }

    public void setMinInsyncReplicas(int minInsyncReplicas) {
        this.minInsyncReplicas = minInsyncReplicas;
    }

    public int getProducerDedupWindowBatches() {
        return producerDedupWindowBatches;
    }

    public void setProducerDedupWindowBatches(int producerDedupWindowBatches) {
        this.producerDedupWindowBatches = producerDedupWindowBatches;
    }

    public int getProducerDedupMaxProducers() {
        return producerDedupMaxProducers;
    }

    public void setProducerDedupMaxProducers(int producerDedupMaxProducers) {
        this.producerDedupMaxProducers = producerDedupMaxProducers;
    }

    /** Fail fast on values that would otherwise remove every replica or disable progress. */
    public void validate() {
        if (replicaId < 0) {
            throw new IllegalArgumentException("commitlog.replication.replica-id must be >= 0");
        }
        if (replicaLagTimeMaxMs <= 0) {
            throw new IllegalArgumentException(
                    "commitlog.replication.replica-lag-time-max-ms must be > 0");
        }
        if (minInsyncReplicas <= 0) {
            throw new IllegalArgumentException(
                    "commitlog.replication.min-insync-replicas must be > 0");
        }
        if (producerDedupWindowBatches <= 0) {
            throw new IllegalArgumentException(
                    "commitlog.replication.producer-dedup-window-batches must be > 0");
        }
        if (producerDedupMaxProducers <= 0) {
            throw new IllegalArgumentException(
                    "commitlog.replication.producer-dedup-max-producers must be > 0");
        }
    }
}
