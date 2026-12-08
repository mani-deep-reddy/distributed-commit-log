package com.commitlog.coordination;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Coordination settings bound from {@code commitlog.coordination.*}.
 *
 * <p>Keys stay kebab-case under the single {@code commitlog} prefix used by the rest of the
 * application. The internal offsets topic defaults to 50 partitions so groups spread across
 * coordinators while remaining cheap to hydrate on startup.</p>
 */
@ConfigurationProperties(prefix = "commitlog.coordination")
public class CoordinationProperties {

    /** Partition count of the internal {@code __consumer_offsets} topic. */
    private int offsetsTopicPartitions = 50;

    /** Replication factor requested for the internal offsets topic; clamped to known brokers. */
    private int offsetsTopicReplicationFactor = 3;

    /** Session timeout applied when a JOIN_GROUP request does not supply a positive value. */
    private long groupDefaultSessionTimeoutMs = 10_000;

    /** Delay between heartbeat-timeout sweeps that expire silent group members. */
    private long groupHeartbeatSweepMs = 1_000;

    public int getOffsetsTopicPartitions() {
        return offsetsTopicPartitions;
    }

    public void setOffsetsTopicPartitions(int offsetsTopicPartitions) {
        this.offsetsTopicPartitions = offsetsTopicPartitions;
    }

    public int getOffsetsTopicReplicationFactor() {
        return offsetsTopicReplicationFactor;
    }

    public void setOffsetsTopicReplicationFactor(int offsetsTopicReplicationFactor) {
        this.offsetsTopicReplicationFactor = offsetsTopicReplicationFactor;
    }

    public long getGroupDefaultSessionTimeoutMs() {
        return groupDefaultSessionTimeoutMs;
    }

    public void setGroupDefaultSessionTimeoutMs(long groupDefaultSessionTimeoutMs) {
        this.groupDefaultSessionTimeoutMs = groupDefaultSessionTimeoutMs;
    }

    public long getGroupHeartbeatSweepMs() {
        return groupHeartbeatSweepMs;
    }

    public void setGroupHeartbeatSweepMs(long groupHeartbeatSweepMs) {
        this.groupHeartbeatSweepMs = groupHeartbeatSweepMs;
    }

    /** Fail fast on values that would disable routing or expire every member immediately. */
    public void validate() {
        if (offsetsTopicPartitions <= 0) {
            throw new IllegalArgumentException(
                    "commitlog.coordination.offsets-topic-partitions must be > 0");
        }
        if (offsetsTopicReplicationFactor <= 0) {
            throw new IllegalArgumentException(
                    "commitlog.coordination.offsets-topic-replication-factor must be > 0");
        }
        if (groupDefaultSessionTimeoutMs <= 0) {
            throw new IllegalArgumentException(
                    "commitlog.coordination.group-default-session-timeout-ms must be > 0");
        }
        if (groupHeartbeatSweepMs <= 0) {
            throw new IllegalArgumentException(
                    "commitlog.coordination.group-heartbeat-sweep-ms must be > 0");
        }
    }
}
