package com.commitlog.admin;

import com.commitlog.coordination.CommittedOffset;
import com.commitlog.coordination.OffsetManager;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.replica.PartitionReplica;
import com.commitlog.storage.TopicPartition;
import java.util.Objects;

/**
 * Registers the {@code commitlog.consumer.lag} gauge for a durable offset commit.
 *
 * <p>Lag is evaluated lazily by Micrometer as {@code HW - committedOffset}, so it always reflects
 * the current high watermark without polling the storage engine on the commit path. The Spring
 * broker and the in-process harness share this helper so both expose identical lag semantics.</p>
 */
public final class ConsumerLagMetrics {

    private ConsumerLagMetrics() {
    }

    public static void register(
            BrokerMetrics metrics,
            OffsetManager offsets,
            ReplicationManager replication,
            CommittedOffset committed) {
        Objects.requireNonNull(metrics, "metrics");
        Objects.requireNonNull(offsets, "offsets");
        Objects.requireNonNull(replication, "replication");
        Objects.requireNonNull(committed, "committed");

        TopicPartition topicPartition =
                new TopicPartition(committed.topic(), committed.partitionId());
        metrics.registerConsumerLag(committed.groupId(), topicPartition, () -> {
            long highWatermark = replication.get(topicPartition)
                    .map(PartitionReplica::highWatermark)
                    .orElse(0L);
            long nextOffset = offsets
                    .lookup(committed.groupId(), committed.topic(), committed.partitionId())
                    .map(CommittedOffset::offset)
                    .orElse(committed.offset());
            return Math.max(0L, highWatermark - nextOffset);
        });
    }
}
