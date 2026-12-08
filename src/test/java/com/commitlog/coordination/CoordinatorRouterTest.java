package com.commitlog.coordination;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

/** Deterministic group-to-offsets-partition hashing and ownership checks. */
class CoordinatorRouterTest {

    @Test
    void sameGroupAlwaysMapsToSamePartition() {
        CoordinatorRouter router = new CoordinatorRouter(0, 8, partition -> OptionalInt.of(0));

        int partition = router.offsetPartition("orders-group");

        assertThat(partition).isBetween(0, 7);
        assertThat(router.offsetPartition("orders-group")).isEqualTo(partition);
        assertThat(router.offsetsTopicPartitions()).isEqualTo(8);
    }

    @Test
    void ownershipFollowsTheOffsetsPartitionLeader() {
        int[] leader = {0};
        CoordinatorRouter router = new CoordinatorRouter(1, 8, partition -> OptionalInt.of(leader[0]));
        int partition = router.offsetPartition("orders-group");
        assertThat(router.coordinatorFor("orders-group")).hasValue(leader[0]);
        assertThat(router.isLocalCoordinator("orders-group")).isFalse();

        leader[0] = 1;
        assertThat(router.coordinatorFor("orders-group")).hasValue(1);
        assertThat(router.isLocalCoordinator("orders-group")).isTrue();

        CoordinatorRouter unknownLeader = new CoordinatorRouter(1, 8, p -> OptionalInt.empty());
        assertThat(unknownLeader.coordinatorFor("orders-group")).isEmpty();
        assertThat(unknownLeader.isLocalCoordinator("orders-group")).isFalse();
        assertThat(unknownLeader.offsetPartition("orders-group")).isEqualTo(partition);
    }

    @Test
    void invalidConfigurationIsRejected() {
        assertThatThrownBy(() -> new CoordinatorRouter(-1, 8, p -> OptionalInt.of(0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CoordinatorRouter(0, 0, p -> OptionalInt.of(0)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
