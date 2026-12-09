package com.commitlog.server;

import com.commitlog.cluster.BrokerEndpoint;
import com.commitlog.cluster.BrokerEndpointRegistry;
import com.commitlog.coordination.ClusterMetadata;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.message.Metadata;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Metadata discovery branch of the TCP router.
 *
 * <p>Responses are built entirely from the broker's local immutable metadata cache; no storage or
 * replication lock is taken. An empty request topic list returns every known topic, while a named
 * unknown topic is reported per topic with {@link ErrorCode#UNKNOWN_TOPIC_OR_PARTITION} instead of
 * failing the whole request.</p>
 */
public final class MetadataApiHandler {

    private final ClusterMetadata metadata;
    private final BrokerEndpointRegistry endpoints;

    public MetadataApiHandler(ClusterMetadata metadata, BrokerEndpointRegistry endpoints) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.endpoints = Objects.requireNonNull(endpoints, "endpoints");
    }

    public Metadata.Response handle(Metadata.Request request) {
        Objects.requireNonNull(request, "request");
        List<Metadata.BrokerMetadata> brokers = endpoints.all().stream()
                .map(endpoint -> new Metadata.BrokerMetadata(
                        endpoint.brokerId(), endpoint.host(), endpoint.port()))
                .toList();

        List<Metadata.TopicMetadata> topics = new ArrayList<>();
        if (request.topics().isEmpty()) {
            for (ClusterMetadata.TopicMetadata topic : metadata.topics()) {
                topics.add(toWireTopic(topic));
            }
        } else {
            for (String name : request.topics()) {
                Optional<ClusterMetadata.TopicMetadata> topic = metadata.topic(name);
                topics.add(topic.map(this::toWireTopic)
                        .orElseGet(() -> new Metadata.TopicMetadata(
                                ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, name, List.of())));
            }
        }
        return new Metadata.Response(metadata.controllerId(), brokers, topics);
    }

    private Metadata.TopicMetadata toWireTopic(ClusterMetadata.TopicMetadata topic) {
        List<Metadata.PartitionMetadata> partitions = topic.partitions().stream()
                .map(partition -> new Metadata.PartitionMetadata(
                        ErrorCode.NONE,
                        partition.partitionId(),
                        partition.leaderId(),
                        partition.leaderEpoch(),
                        partition.replicaIds(),
                        partition.isrIds()))
                .toList();
        return new Metadata.TopicMetadata(ErrorCode.NONE, topic.name(), partitions);
    }

    /** Convenience for callers that need to know whether an advertised endpoint exists. */
    public Optional<BrokerEndpoint> endpoint(int brokerId) {
        return endpoints.find(brokerId);
    }
}
