package com.commitlog.replication;

import com.commitlog.storage.LogManager;
import com.commitlog.storage.TopicPartition;
import com.commitlog.storage.log.PartitionLog;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodic delete-only cleanup for closed log segments.
 *
 * <p>Retention is intentionally separated from the append path: a batch never blocks on file
 * deletion, and a broker that is not the leader still trims its own replica using the local high
 * watermark. The committed watermark is a safe bound because every ISR follower has acknowledged up
 * to it, so deleting segments entirely below HW cannot remove a record the leader may still serve.</p>
 *
 * <p>The active segment is never deleted by {@link PartitionLog#applyRetention(long, long)}, so the
 * tail remains readable even when {@code retention.bytes} is smaller than one segment.</p>
 */
public final class LogRetentionService implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(LogRetentionService.class);

    private final LogManager logManager;
    private final ReplicationManager replicationManager;
    private final long intervalMs;
    private final ScheduledExecutorService scheduler;

    private volatile boolean running;

    public LogRetentionService(
            LogManager logManager, ReplicationManager replicationManager, long intervalMs) {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("intervalMs must be > 0");
        }
        this.logManager = Objects.requireNonNull(logManager, "logManager");
        this.replicationManager = Objects.requireNonNull(replicationManager, "replicationManager");
        this.intervalMs = intervalMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "log-retention");
            thread.setDaemon(true);
            return thread;
        });
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        scheduler.scheduleWithFixedDelay(
                this::sweepSafely, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    /** One deterministic pass; exposed for tests and on-demand admin maintenance. */
    public int sweepOnce() {
        long now = System.currentTimeMillis();
        int deleted = 0;
        for (TopicPartition topicPartition : logManager.listPartitions()) {
            long highWatermark = replicationManager.get(topicPartition)
                    .map(replica -> replica.snapshot().highWatermark())
                    .orElse(0L);
            if (highWatermark <= 0) {
                continue;
            }
            PartitionLog log = logManager.get(topicPartition).orElse(null);
            if (log == null) {
                continue;
            }
            int removed = log.applyRetention(now, highWatermark);
            if (removed > 0) {
                deleted += removed;
                LOG.info(
                        "Segment retention brokerId={} topic={} partition={} deletedSegments={} highWatermark={}",
                        replicationManager.properties().getReplicaId(),
                        topicPartition.topic(),
                        topicPartition.partition(),
                        removed,
                        highWatermark);
            }
        }
        return deleted;
    }

    private void sweepSafely() {
        if (!running) {
            return;
        }
        try {
            sweepOnce();
        } catch (RuntimeException e) {
            LOG.warn("Log retention sweep failed", e);
        }
    }

    @Override
    public synchronized void close() {
        running = false;
        scheduler.shutdownNow();
    }
}
