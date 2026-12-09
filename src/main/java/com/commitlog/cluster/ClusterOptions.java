package com.commitlog.cluster;

import com.commitlog.coordination.CoordinationProperties;
import com.commitlog.replication.ReplicationProperties;
import com.commitlog.storage.StorageProperties;
import java.nio.file.Path;

/**
 * Knobs for an in-process multi-broker test cluster.
 *
 * <p>Fluent setters keep test setup readable while each broker still receives its own copies of the
 * Spring configuration property objects, so changing one node's storage directory cannot mutate a
 * peer's configuration.</p>
 */
public final class ClusterOptions {

    private int brokerCount = 3;
    private String host = "localhost";
    private long segmentMaxBytes = 64L * 1024 * 1024;
    private int indexIntervalBytes = 4_096;
    private long retentionMs = 7L * 24 * 60 * 60 * 1000;
    private long retentionBytes = 1024L * 1024 * 1024;
    private long replicaLagTimeMaxMs = 5_000;
    private int minInsyncReplicas = 1;
    private int producerDedupWindowBatches = 100;
    private int producerDedupMaxProducers = 1_000;
    private int offsetsTopicPartitions = 4;
    private int offsetsTopicReplicationFactor = 3;
    private long groupDefaultSessionTimeoutMs = 10_000;
    private long groupHeartbeatSweepMs = 1_000;
    private long replicationIntervalMs = 20;
    private long retentionSweepMs = 1_000;
    private int fetchMaxBytes = 1 << 20;

    public static ClusterOptions defaults() {
        return new ClusterOptions();
    }

    public int brokerCount() {
        return brokerCount;
    }

    public ClusterOptions brokerCount(int brokerCount) {
        this.brokerCount = brokerCount;
        return this;
    }

    public String host() {
        return host;
    }

    public ClusterOptions host(String host) {
        this.host = host;
        return this;
    }

    public long segmentMaxBytes() {
        return segmentMaxBytes;
    }

    public ClusterOptions segmentMaxBytes(long segmentMaxBytes) {
        this.segmentMaxBytes = segmentMaxBytes;
        return this;
    }

    public ClusterOptions indexIntervalBytes(int indexIntervalBytes) {
        this.indexIntervalBytes = indexIntervalBytes;
        return this;
    }

    public ClusterOptions retentionMs(long retentionMs) {
        this.retentionMs = retentionMs;
        return this;
    }

    public ClusterOptions retentionBytes(long retentionBytes) {
        this.retentionBytes = retentionBytes;
        return this;
    }

    public ClusterOptions replicaLagTimeMaxMs(long replicaLagTimeMaxMs) {
        this.replicaLagTimeMaxMs = replicaLagTimeMaxMs;
        return this;
    }

    public ClusterOptions minInsyncReplicas(int minInsyncReplicas) {
        this.minInsyncReplicas = minInsyncReplicas;
        return this;
    }

    public int offsetsTopicPartitions() {
        return offsetsTopicPartitions;
    }

    public ClusterOptions offsetsTopicPartitions(int offsetsTopicPartitions) {
        this.offsetsTopicPartitions = offsetsTopicPartitions;
        return this;
    }

    public int offsetsTopicReplicationFactor() {
        return offsetsTopicReplicationFactor;
    }

    public ClusterOptions offsetsTopicReplicationFactor(int offsetsTopicReplicationFactor) {
        this.offsetsTopicReplicationFactor = offsetsTopicReplicationFactor;
        return this;
    }

    public ClusterOptions groupDefaultSessionTimeoutMs(long groupDefaultSessionTimeoutMs) {
        this.groupDefaultSessionTimeoutMs = groupDefaultSessionTimeoutMs;
        return this;
    }

    public ClusterOptions groupHeartbeatSweepMs(long groupHeartbeatSweepMs) {
        this.groupHeartbeatSweepMs = groupHeartbeatSweepMs;
        return this;
    }

    public long retentionSweepMs() {
        return retentionSweepMs;
    }

    public ClusterOptions retentionSweepMs(long retentionSweepMs) {
        this.retentionSweepMs = retentionSweepMs;
        return this;
    }

    public long replicationIntervalMs() {
        return replicationIntervalMs;
    }

    public ClusterOptions replicationIntervalMs(long replicationIntervalMs) {
        this.replicationIntervalMs = replicationIntervalMs;
        return this;
    }

    public int fetchMaxBytes() {
        return fetchMaxBytes;
    }

    public ClusterOptions fetchMaxBytes(int fetchMaxBytes) {
        this.fetchMaxBytes = fetchMaxBytes;
        return this;
    }

    public StorageProperties storageProperties(Path dataDir) {
        StorageProperties properties = new StorageProperties();
        properties.setDataDir(dataDir);
        properties.setSegmentMaxBytes(segmentMaxBytes);
        properties.setIndexIntervalBytes(indexIntervalBytes);
        properties.setRetentionMs(retentionMs);
        properties.setRetentionBytes(retentionBytes);
        properties.validate();
        return properties;
    }

    public ReplicationProperties replicationProperties(int brokerId) {
        ReplicationProperties properties = new ReplicationProperties();
        properties.setReplicaId(brokerId);
        properties.setReplicaLagTimeMaxMs(replicaLagTimeMaxMs);
        properties.setMinInsyncReplicas(minInsyncReplicas);
        properties.setProducerDedupWindowBatches(producerDedupWindowBatches);
        properties.setProducerDedupMaxProducers(producerDedupMaxProducers);
        properties.validate();
        return properties;
    }

    public CoordinationProperties coordinationProperties() {
        CoordinationProperties properties = new CoordinationProperties();
        properties.setOffsetsTopicPartitions(offsetsTopicPartitions);
        properties.setOffsetsTopicReplicationFactor(offsetsTopicReplicationFactor);
        properties.setGroupDefaultSessionTimeoutMs(groupDefaultSessionTimeoutMs);
        properties.setGroupHeartbeatSweepMs(groupHeartbeatSweepMs);
        properties.validate();
        return properties;
    }
}
