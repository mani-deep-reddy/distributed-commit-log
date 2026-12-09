package com.commitlog.admin;

import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.storage.TopicPartition;
import com.commitlog.wire.ErrorCode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Micrometer-backed {@link BrokerMetrics}.
 *
 * <p>Every meter carries a {@code brokerId} tag so a Prometheus scrape can distinguish nodes in a
 * 3-broker cluster. Partition gauges hold a strong reference to the snapshot supplier; without that
 * Micrometer's default weak reference would let the meter disappear after a GC while the partition
 * is still live.</p>
 *
 * <p>Meter cardinality is bounded by the number of partitions, acks modes, and consumer groups.
 * Hot-path calls only create a meter the first time a tag combination is seen.</p>
 */
public final class MicrometerBrokerMetrics implements BrokerMetrics {

    private final MeterRegistry registry;
    private final String brokerId;

    public MicrometerBrokerMetrics(MeterRegistry registry, int brokerId) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.brokerId = Integer.toString(brokerId);
    }

    @Override
    public void produceCompleted(
            String topic, int partition, short acks, ErrorCode status, long durationNanos) {
        String partitionTag = Integer.toString(partition);
        String acksTag = Short.toString(acks);
        Counter.builder("commitlog.produce.requests")
                .tags(
                        "brokerId", brokerId,
                        "topic", topic,
                        "partition", partitionTag,
                        "acks", acksTag,
                        "status", status.name())
                .register(registry)
                .increment();
        Timer.builder("commitlog.produce.latency")
                .tags("brokerId", brokerId, "topic", topic, "partition", partitionTag, "acks", acksTag)
                .register(registry)
                .record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
    }

    @Override
    public void fetchCompleted(String topic, int partition, String type, long bytes) {
        if (bytes <= 0) {
            return;
        }
        Counter.builder("commitlog.fetch.bytes")
                .tags(
                        "brokerId", brokerId,
                        "topic", topic,
                        "partition", Integer.toString(partition),
                        "type", type)
                .register(registry)
                .increment(bytes);
    }

    @Override
    public void rebalance(String groupId) {
        Counter.builder("commitlog.group.rebalances")
                .tags("brokerId", brokerId, "groupId", groupId)
                .register(registry)
                .increment();
    }

    @Override
    public void registerPartition(
            TopicPartition topicPartition, Supplier<ReplicaStateSnapshot> snapshot) {
        Objects.requireNonNull(topicPartition, "topicPartition");
        Objects.requireNonNull(snapshot, "snapshot");
        String topic = topicPartition.topic();
        String partition = Integer.toString(topicPartition.partition());

        registryGauge("commitlog.partition.leo", topic, partition, snapshot,
                state -> state.logEndOffset());
        registryGauge("commitlog.partition.hw", topic, partition, snapshot,
                state -> state.highWatermark());
        registryGauge("commitlog.partition.isr.size", topic, partition, snapshot,
                state -> state.isr().size());
        registryGauge("commitlog.partition.leader.epoch", topic, partition, snapshot,
                state -> state.leaderEpoch());
    }

    @Override
    public void registerConsumerLag(
            String groupId, TopicPartition topicPartition, LongSupplier lag) {
        Objects.requireNonNull(groupId, "groupId");
        Objects.requireNonNull(topicPartition, "topicPartition");
        Objects.requireNonNull(lag, "lag");
        Gauge.builder("commitlog.consumer.lag", lag, source -> Math.max(0L, source.getAsLong()))
                .tags(
                        "brokerId", brokerId,
                        "groupId", groupId,
                        "topic", topicPartition.topic(),
                        "partition", Integer.toString(topicPartition.partition()))
                .strongReference(true)
                .register(registry);
    }

    private void registryGauge(
            String name,
            String topic,
            String partition,
            Supplier<ReplicaStateSnapshot> snapshot,
            java.util.function.ToDoubleFunction<ReplicaStateSnapshot> value) {
        Gauge.builder(name, snapshot, source -> value.applyAsDouble(source.get()))
                .tags("brokerId", brokerId, "topic", topic, "partition", partition)
                .strongReference(true)
                .register(registry);
    }
}
