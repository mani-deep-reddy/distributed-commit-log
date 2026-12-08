package com.commitlog.coordination;

import static org.assertj.core.api.Assertions.assertThat;

import com.commitlog.storage.LogManager;
import com.commitlog.storage.StorageProperties;
import java.nio.file.Path;
import java.util.List;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies that committed offsets are durable in {@code __consumer_offsets} and that the fast cache
 * can be rebuilt purely from disk after a broker restart.
 */
class OffsetManagerTest {

    @TempDir
    Path dataDir;

    @Test
    void latestCommitSurvivesRestartAndWinsOverOlderRecords() {
        StorageProperties storage = storageProperties();
        CoordinationProperties properties = coordinationProperties();

        try (LogManager logManager = new LogManager(storage)) {
            OffsetManager offsets = new OffsetManager(logManager, router(), properties);
            offsets.commit("group-a", "orders", 0, 1, 10L, 1_000L);
            offsets.commit("group-a", "orders", 0, 2, 25L, 2_000L);
            offsets.commit("group-a", "orders", 1, 2, 4L, 2_100L);
        }

        try (LogManager reopened = new LogManager(storage)) {
            OffsetManager hydrated = new OffsetManager(reopened, router(), properties);

            assertThat(hydrated.lookup("group-a", "orders", 0)).hasValueSatisfying(offset -> {
                assertThat(offset.offset()).isEqualTo(25L);
                assertThat(offset.generationId()).isEqualTo(2);
                assertThat(offset.timestampMs()).isEqualTo(2_000L);
            });
            assertThat(hydrated.lookup("group-a", "orders", 1))
                    .hasValueSatisfying(offset -> assertThat(offset.offset()).isEqualTo(4L));
            assertThat(hydrated.lookup("group-a", "orders", 2)).isEmpty();
        }
    }

    @Test
    void offsetsForOneGroupAreSortedAndIsolatedFromOtherGroups() {
        try (LogManager logManager = new LogManager(storageProperties())) {
            OffsetManager offsets = new OffsetManager(logManager, router(), coordinationProperties());
            offsets.commit("group-a", "zeta", 1, 1, 11L, 1L);
            offsets.commit("group-a", "alpha", 3, 1, 33L, 1L);
            offsets.commit("group-a", "alpha", 0, 1, 30L, 1L);
            offsets.commit("group-b", "alpha", 0, 1, 99L, 1L);

            List<CommittedOffset> groupA = offsets.offsetsFor("group-a");

            assertThat(groupA)
                    .extracting(CommittedOffset::topic, CommittedOffset::partitionId)
                    .containsExactly(
                            org.assertj.core.groups.Tuple.tuple("alpha", 0),
                            org.assertj.core.groups.Tuple.tuple("alpha", 3),
                            org.assertj.core.groups.Tuple.tuple("zeta", 1));
            assertThat(offsets.offsetsFor("group-b")).singleElement()
                    .satisfies(offset -> assertThat(offset.offset()).isEqualTo(99L));
            assertThat(offsets.offsetsFor("missing")).isEmpty();
        }
    }

    private StorageProperties storageProperties() {
        StorageProperties storage = new StorageProperties();
        storage.setDataDir(dataDir);
        return storage;
    }

    private static CoordinationProperties coordinationProperties() {
        CoordinationProperties properties = new CoordinationProperties();
        properties.setOffsetsTopicPartitions(8);
        return properties;
    }

    private static CoordinatorRouter router() {
        return new CoordinatorRouter(0, 8, partition -> OptionalInt.of(0));
    }
}
