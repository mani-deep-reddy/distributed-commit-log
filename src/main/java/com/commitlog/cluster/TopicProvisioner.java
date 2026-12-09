package com.commitlog.cluster;

import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.replication.ReplicationManager;
import com.commitlog.replication.replica.PartitionReplica;
import com.commitlog.storage.TopicPartition;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Creates this broker's local replicas for a cluster-approved topic assignment.
 *
 * <p>Metadata decides <em>where</em> replicas live; this service only opens the matching
 * {@link PartitionReplica}s. Keeping provisioning out of the HTTP controller preserves the rule
 * that admin handlers contain no storage logic, and lets the cluster harness call the same code on
 * every node.</p>
 *
 * <p>Provisioning is idempotent: a partition already assigned to this broker is skipped, so a
 * restart can replay all topic metadata safely.</p>
 */
public class TopicProvisioner {

    private final ClusterMetadata metadata;
    private final ReplicationManager replication;

    public TopicProvisioner(ClusterMetadata metadata, ReplicationManager replication) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.replication = Objects.requireNonNull(replication, "replication");
    }

    /** Create cluster metadata for a topic, then open this broker's assigned replicas. */
    public ClusterMetadata.TopicMetadata createTopic(
            String name, int partitionCount, int replicationFactor) {
        ClusterMetadata.TopicMetadata topic =
                metadata.createTopic(name, partitionCount, replicationFactor);
        provision(topic);
        return topic;
    }

    /** Provision every topic currently known to this broker (used after restart). */
    public synchronized List<PartitionReplica> provisionAll() {
        List<PartitionReplica> created = new ArrayList<>();
        for (ClusterMetadata.TopicMetadata topic : metadata.topics()) {
            created.addAll(provision(topic));
        }
        return List.copyOf(created);
    }

    /** Open local leader/follower replicas for the partitions assigned to this broker. */
    public synchronized List<PartitionReplica> provision(ClusterMetadata.TopicMetadata topic) {
        Objects.requireNonNull(topic, "topic");
        int localBrokerId = metadata.localBrokerId();
        List<PartitionReplica> created = new ArrayList<>();
        for (ClusterMetadata.PartitionMetadata partition : topic.partitions()) {
            if (!partition.replicaIds().contains(localBrokerId)) {
                continue;
            }
            TopicPartition topicPartition =
                    new TopicPartition(topic.name(), partition.partitionId());
            if (replication.isAssigned(topicPartition)) {
                continue;
            }
            Set<Integer> replicas = Set.copyOf(partition.replicaIds());
            PartitionReplica replica = partition.leaderId() == localBrokerId
                    ? replication.createLeader(
                            topicPartition, partition.leaderId(), partition.leaderEpoch(), replicas)
                    : replication.createFollower(
                            topicPartition,
                            localBrokerId,
                            partition.leaderId(),
                            partition.leaderEpoch(),
                            replicas);
            created.add(replica);
        }
        return List.copyOf(created);
    }
}
