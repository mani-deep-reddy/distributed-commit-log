package com.commitlog.wire.message;

import com.commitlog.wire.ApiKey;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.WireRequest;
import com.commitlog.wire.WireResponse;
import java.util.List;
import java.util.Objects;

/**
 * Consumer group membership and offset operations (api keys 5-8).
 *
 * <p>Group state transitions and coordinator routing are implemented in the coordination slice.
 * These records define only the wire contract.</p>
 */
public final class Group {

    private Group() {
    }

    public record JoinRequest(String groupId, String memberId, int sessionTimeoutMs, List<String> topics)
            implements WireRequest {

        public JoinRequest {
            Objects.requireNonNull(groupId, "groupId");
            Objects.requireNonNull(memberId, "memberId");
            topics = List.copyOf(Objects.requireNonNull(topics, "topics"));
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.JOIN_GROUP;
        }
    }

    public record JoinResponse(
            ErrorCode errorCode,
            int generationId,
            String memberId,
            List<Assignment> assignments) implements WireResponse {

        public JoinResponse {
            Objects.requireNonNull(errorCode, "errorCode");
            Objects.requireNonNull(memberId, "memberId");
            assignments = List.copyOf(Objects.requireNonNull(assignments, "assignments"));
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.JOIN_GROUP;
        }
    }

    public record Assignment(String topic, List<Integer> partitionIds) {

        public Assignment {
            Objects.requireNonNull(topic, "topic");
            partitionIds = List.copyOf(Objects.requireNonNull(partitionIds, "partitionIds"));
        }
    }

    public record HeartbeatRequest(String groupId, int generationId, String memberId)
            implements WireRequest {

        public HeartbeatRequest {
            Objects.requireNonNull(groupId, "groupId");
            Objects.requireNonNull(memberId, "memberId");
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.HEARTBEAT;
        }
    }

    public record HeartbeatResponse(ErrorCode errorCode) implements WireResponse {

        public HeartbeatResponse {
            Objects.requireNonNull(errorCode, "errorCode");
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.HEARTBEAT;
        }
    }

    public record CommitOffsetRequest(
            String groupId,
            int generationId,
            String memberId,
            String topic,
            int partitionId,
            long nextOffset) implements WireRequest {

        public CommitOffsetRequest {
            Objects.requireNonNull(groupId, "groupId");
            Objects.requireNonNull(memberId, "memberId");
            Objects.requireNonNull(topic, "topic");
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.COMMIT_OFFSET;
        }
    }

    public record CommitOffsetResponse(ErrorCode errorCode) implements WireResponse {

        public CommitOffsetResponse {
            Objects.requireNonNull(errorCode, "errorCode");
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.COMMIT_OFFSET;
        }
    }

    public record FetchOffsetRequest(String groupId, String topic, int partitionId)
            implements WireRequest {

        public FetchOffsetRequest {
            Objects.requireNonNull(groupId, "groupId");
            Objects.requireNonNull(topic, "topic");
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.FETCH_OFFSET;
        }
    }

    /**
     * Committed offset lookup response.
     *
     * <p>{@link #NO_COMMITTED_OFFSET} (-1) is a valid {@code NONE} sentinel meaning this group has
     * never committed an offset for the partition. It is <em>not</em> an error and must not be
     * confused with {@link ErrorCode#OFFSET_OUT_OF_RANGE}, which is reported through
     * {@code errorCode} on a failed fetch. The two dimensions are independent: {@code errorCode}
     * describes the operation result, while {@code committedOffset} describes the stored progress.</p>
     */
    public record FetchOffsetResponse(ErrorCode errorCode, long committedOffset)
            implements WireResponse {

        /** Valid sentinel for "no offset has been committed". Distinct from OFFSET_OUT_OF_RANGE. */
        public static final long NO_COMMITTED_OFFSET = -1L;

        public FetchOffsetResponse {
            Objects.requireNonNull(errorCode, "errorCode");
        }

        public boolean hasCommittedOffset() {
            return committedOffset != NO_COMMITTED_OFFSET;
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.FETCH_OFFSET;
        }
    }
}
