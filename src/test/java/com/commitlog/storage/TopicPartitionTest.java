package com.commitlog.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class TopicPartitionTest {

    @Test
    void internalTopicUsesTheSameDirectoryFormat() {
        TopicPartition partition = new TopicPartition("__consumer_offsets", 3);

        assertThat(partition.directoryName()).isEqualTo("__consumer_offsets-3");
        assertThat(TopicPartition.fromDirectoryName("__consumer_offsets-3")).isEqualTo(partition);
    }

    @Test
    void parsesTopicNamesContainingHyphensFromTheLastSeparator() {
        TopicPartition partition = new TopicPartition("orders-eu-west", 12);

        assertThat(TopicPartition.fromDirectoryName(partition.directoryName())).isEqualTo(partition);
    }

    @Test
    void rejectsPathTraversalAndInvalidDirectoryNames() {
        assertThatThrownBy(() -> new TopicPartition("../escape", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TopicPartition("a/b", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TopicPartition(".", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TopicPartition("..", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TopicPartition("orders", -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TopicPartition.fromDirectoryName("orders"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TopicPartition.fromDirectoryName("orders-x"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
