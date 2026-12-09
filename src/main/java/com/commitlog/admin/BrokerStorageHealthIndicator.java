package com.commitlog.admin;

import com.commitlog.replication.ReplicaRole;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.storage.LogManager;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * {@code brokerStorage} health indicator.
 *
 * <p>UP requires the configured data directory to be a readable/writable directory and no local
 * replica to be stuck {@link ReplicaRole#OFFLINE}. Disk permissions are checked without creating a
 * probe file so a metrics scrape cannot perturb retention or recovery.</p>
 */
public final class BrokerStorageHealthIndicator implements HealthIndicator {

    private final LogManager logManager;
    private final ReplicationManager replicationManager;

    public BrokerStorageHealthIndicator(
            LogManager logManager, ReplicationManager replicationManager) {
        this.logManager = Objects.requireNonNull(logManager, "logManager");
        this.replicationManager = Objects.requireNonNull(replicationManager, "replicationManager");
    }

    @Override
    public Health health() {
        Path dataDir = logManager.dataDir();
        if (!Files.isDirectory(dataDir) || !Files.isReadable(dataDir) || !Files.isWritable(dataDir)) {
            return Health.down()
                    .withDetail("dataDir", dataDir.toString())
                    .withDetail("reason", "data directory is not readable and writable")
                    .build();
        }
        List<ReplicaStateSnapshot> offline = replicationManager.snapshots().stream()
                .filter(snapshot -> snapshot.role() == ReplicaRole.OFFLINE)
                .toList();
        if (!offline.isEmpty()) {
            return Health.down()
                    .withDetail("dataDir", dataDir.toString())
                    .withDetail("offlinePartitions", offline.size())
                    .build();
        }
        return Health.up()
                .withDetail("dataDir", dataDir.toString())
                .withDetail("openPartitions", logManager.openPartitionCount())
                .build();
    }
}
