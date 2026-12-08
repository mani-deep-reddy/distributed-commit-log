package com.commitlog.coordination;

import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodic heartbeat-timeout sweeper for all locally coordinated groups.
 *
 * <p>A single daemon thread walks every group on a fixed delay. Sweeps are cheap because each
 * {@link ConsumerGroup} takes only its own lock and returns immediately when nothing expired, so a
 * large group count cannot block the TCP request path.</p>
 *
 * <p>The field is created here and closed deterministically via {@link #close()} (Spring registers
 * the bean's destroy method), never relying on JVM exit to stop the thread.</p>
 */
public final class GroupHeartbeatSweeper implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(GroupHeartbeatSweeper.class);

    private final GroupCoordinator coordinator;
    private final long sweepIntervalMs;
    private final ScheduledExecutorService scheduler;

    private volatile boolean started;

    public GroupHeartbeatSweeper(GroupCoordinator coordinator, long sweepIntervalMs) {
        if (sweepIntervalMs <= 0) {
            throw new IllegalArgumentException("sweepIntervalMs must be > 0");
        }
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.sweepIntervalMs = sweepIntervalMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "group-heartbeat-sweeper");
            thread.setDaemon(true);
            return thread;
        });
    }

    public synchronized void start() {
        if (started) {
            return;
        }
        scheduler.scheduleWithFixedDelay(
                this::sweepSafely, sweepIntervalMs, sweepIntervalMs, TimeUnit.MILLISECONDS);
        started = true;
    }

    private void sweepSafely() {
        try {
            coordinator.sweepExpiredMembers();
        } catch (RuntimeException e) {
            // One failed sweep must not permanently cancel the scheduled task.
            LOG.warn("Consumer-group heartbeat sweep failed", e);
        }
    }

    @Override
    public synchronized void close() {
        scheduler.shutdownNow();
    }
}
