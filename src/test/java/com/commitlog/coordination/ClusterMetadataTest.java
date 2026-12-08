package com.commitlog.coordination;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.commitlog.storage.TopicPartition;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Covers deterministic topic assignment, internal-topic clamping, and metadata error reporting used
 * by the admin API.
 */
class ClusterMetadataTest {

    @Test
    void partitionsAreAssignedRoundRobinWithReplicaSetsInIsr() {
        ClusterMetadata metadata = new ClusterMetadata(0);
        metadata.registerBroker(1);
        metadata.registerBroker(2);

        ClusterMetadata.TopicMetadata topic = metadata.createTopic("orders", 3, 2);

        assertThat(topic.partitions()).hasSize(3);
        assertThat(topic.partitions()).extracting(ClusterMetadata.PartitionMetadata::leaderId)
                .containsExactly(0, 1, 2);
        assertThat(topic.partitions().get(0).replicaIds()).containsExactly(0, 1);
        assertThat(topic.partitions().get(2).replicaIds()).containsExactly(2, 0);
        assertThat(topic.partitions()).allSatisfy(partition -> {
            assertThat(partition.isrIds()).isEqualTo(partition.replicaIds());
            assertThat(partition.leaderEpoch()).isEqualTo(ClusterMetadata.INITIAL_LEADER_EPOCH);
        });
        assertThat(metadata.partitionCount("orders")).isEqualTo(3);
        assertThat(metadata.partitionLeader(new TopicPartition("orders", 1)))
                .hasValue(1);
        assertThat(metadata.partitionLeader(new TopicPartition("orders", 9))).isEmpty();
    }

    @Test
    void duplicateTopicAndOversizedReplicationFactorAreRejected() {
        ClusterMetadata metadata = new ClusterMetadata(0);
        metadata.createTopic("orders", 1, 1);

        assertThatThrownBy(() -> metadata.createTopic("orders", 1, 1))
                .isInstanceOf(CoordinationException.TopicAlreadyExists.class);
        assertThatThrownBy(() -> metadata.createTopic("payments", 1, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds known brokers");
        assertThatThrownBy(() -> metadata.createTopic("bad name", 1, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void createIfAbsentClampsReplicationToKnownBrokersAndIsIdempotent() {
        ClusterMetadata metadata = new ClusterMetadata(0);

        ClusterMetadata.TopicMetadata first = metadata.createTopicIfAbsent(
                OffsetManager.TOPIC_NAME, 4, 3);
        ClusterMetadata.TopicMetadata second = metadata.createTopicIfAbsent(
                OffsetManager.TOPIC_NAME, 8, 3);

        assertThat(first.partitionCount()).isEqualTo(4);
        assertThat(first.partitions().get(0).replicaIds()).containsExactly(0);
        assertThat(second).isSameAs(first);
    }

    @Test
    void lowestBrokerIdActsAsController() {
        ClusterMetadata metadata = new ClusterMetadata(2);
        assertThat(metadata.controllerId()).isEqualTo(2);
        assertThat(metadata.isLocalController()).isTrue();

        metadata.registerBroker(1);
        assertThat(metadata.controllerId()).isEqualTo(1);
        assertThat(metadata.isLocalController()).isFalse();
        assertThat(metadata.sortedBrokerIds()).isEqualTo(List.of(1, 2));
        assertThat(metadata.topics()).isEmpty();
    }
}
