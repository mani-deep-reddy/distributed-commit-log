package com.commitlog.admin;

import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.storage.TopicPartition;
import com.commitlog.wire.ErrorCode;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Operational metrics sink used by the TCP handlers and replication loop.
 *
 * <p>The interface is deliberately small and domain-shaped so the hot path never depends on a
 * concrete meter registry. Brokers use {@link MicrometerBrokerMetrics}; tests and lightweight
 * handlers can use {@link #noop()}.</p>
 */
public interface BrokerMetrics {

    /** A produce request finished (success or a wire error) after the given elapsed time. */
    void produceCompleted(
            String topic, int partition, short acks, ErrorCode status, long durationNanos);

    /** Fetch/replica-fetch bytes served for one partition. {@code type} is consumer or replica. */
    void fetchCompleted(String topic, int partition, String type, long bytes);

    /** A consumer-group rebalance generation was created. */
    void rebalance(String groupId);

    /** Register LEO/HW/ISR/epoch gauges for a partition once its replica exists. */
    void registerPartition(TopicPartition topicPartition, Supplier<ReplicaStateSnapshot> snapshot);

    /** Register a consumer-lag gauge for one committed group partition. */
    void registerConsumerLag(String groupId, TopicPartition topicPartition, LongSupplier lag);

    /** No-op implementation for unit tests and degraded wiring. */
    static BrokerMetrics noop() {
        return new BrokerMetrics() {
            @Override
            public void produceCompleted(
                    String topic, int partition, short acks, ErrorCode status, long durationNanos) {
            }

            @Override
            public void fetchCompleted(String topic, int partition, String type, long bytes) {
            }

            @Override
            public void rebalance(String groupId) {
            }

            @Override
            public void registerPartition(
                    TopicPartition topicPartition, Supplier<ReplicaStateSnapshot> snapshot) {
            }

            @Override
            public void registerConsumerLag(
                    String groupId, TopicPartition topicPartition, LongSupplier lag) {
            }
        };
    }
}
