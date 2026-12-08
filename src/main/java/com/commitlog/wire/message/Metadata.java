package com.commitlog.wire.message;

import com.commitlog.wire.ApiKey;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.WireRequest;
import com.commitlog.wire.WireResponse;
import java.util.List;
import java.util.Objects;

/**
 * Metadata discovery (api key 1).
 *
 * <p>A request with an empty topic list asks for all topics. Cluster metadata is intentionally a
 * snapshot: clients route produce/fetch calls directly to the leader named here and refresh when
 * they receive {@code NOT_LEADER_FOR_PARTITION}.</p>
 */
public final class Metadata {

    private Metadata() {
    }

    public record Request(List<String> topics) implements WireRequest {

        public Request {
            topics = List.copyOf(Objects.requireNonNull(topics, "topics"));
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.METADATA;
        }
    }

    public record Response(int controllerId, List<BrokerMetadata> brokers, List<TopicMetadata> topics)
            implements WireResponse {

        public Response {
            brokers = List.copyOf(Objects.requireNonNull(brokers, "brokers"));
            topics = List.copyOf(Objects.requireNonNull(topics, "topics"));
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.METADATA;
        }
    }

    public record BrokerMetadata(int nodeId, String host, int port) {

        public BrokerMetadata {
            Objects.requireNonNull(host, "host");
        }
    }

    public record TopicMetadata(ErrorCode errorCode, String topic, List<PartitionMetadata> partitions) {

        public TopicMetadata {
            Objects.requireNonNull(errorCode, "errorCode");
            Objects.requireNonNull(topic, "topic");
            partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions"));
        }
    }

    public record PartitionMetadata(
            ErrorCode errorCode,
            int partitionId,
            int leaderId,
            int leaderEpoch,
            List<Integer> replicaIds,
            List<Integer> isrIds) {

        public PartitionMetadata {
            Objects.requireNonNull(errorCode, "errorCode");
            replicaIds = List.copyOf(Objects.requireNonNull(replicaIds, "replicaIds"));
            isrIds = List.copyOf(Objects.requireNonNull(isrIds, "isrIds"));
        }
    }
}
