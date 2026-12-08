package com.commitlog.wire.message;

import com.commitlog.wire.ApiKey;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.WireRequest;
import com.commitlog.wire.WireResponse;
import java.util.List;
import java.util.Objects;

/**
 * Consumer fetch (api key 3) and follower replication fetch (api key 4).
 *
 * <p>Consumer fetches are gated by the high watermark ({@code offset < highWatermark}); follower
 * replica fetches may read up to {@code leaderLeo}. That visibility decision belongs to the storage
 * engine, not this codec.</p>
 */
public final class Fetch {

    private Fetch() {
    }

    public record Request(String topic, int partitionId, long fetchOffset, int maxBytes)
            implements WireRequest {

        public Request {
            Objects.requireNonNull(topic, "topic");
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.FETCH;
        }
    }

    public record Response(
            ErrorCode errorCode,
            String topic,
            int partitionId,
            long highWatermark,
            List<Record> records) implements WireResponse {

        public Response {
            Objects.requireNonNull(errorCode, "errorCode");
            Objects.requireNonNull(topic, "topic");
            records = List.copyOf(Objects.requireNonNull(records, "records"));
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.FETCH;
        }
    }

    public record ReplicaFetchRequest(
            int replicaId,
            String topic,
            int partitionId,
            int leaderEpoch,
            long fetchOffset,
            int maxBytes) implements WireRequest {

        public ReplicaFetchRequest {
            Objects.requireNonNull(topic, "topic");
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.REPLICA_FETCH;
        }
    }

    public record ReplicaFetchResponse(
            ErrorCode errorCode,
            int leaderEpoch,
            long highWatermark,
            long leaderLeo,
            List<Record> records) implements WireResponse {

        public ReplicaFetchResponse {
            Objects.requireNonNull(errorCode, "errorCode");
            records = List.copyOf(Objects.requireNonNull(records, "records"));
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.REPLICA_FETCH;
        }
    }

    /**
     * A record returned by either fetch path.
     *
     * <p>{@code offset} is the absolute partition offset, not a delta. Null keys/values are
     * preserved exactly as written by the producer.</p>
     */
    public record Record(long offset, long timestampMs, byte[] key, byte[] value) {
    }
}
