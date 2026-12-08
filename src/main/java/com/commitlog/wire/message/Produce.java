package com.commitlog.wire.message;

import com.commitlog.wire.ApiKey;
import com.commitlog.wire.ErrorCode;
import com.commitlog.wire.WireRequest;
import com.commitlog.wire.WireResponse;
import java.util.List;
import java.util.Objects;

/**
 * Produce writes (api key 2).
 *
 * <p>{@code acks} is one of 0 (fire-and-forget), 1 (leader append), or -1 (all ISR replicas).
 * Invalid values are rejected by the wire validation layer with {@code INVALID_REQUEST}; the
 * connection handler suppresses the response frame only for a valid {@code acks=0} request.</p>
 */
public final class Produce {

    private Produce() {
    }

    public record Request(
            short acks,
            int timeoutMs,
            String topic,
            int partitionId,
            int leaderEpoch,
            long producerId,
            int baseSequence,
            List<Record> records) implements WireRequest {

        public Request {
            Objects.requireNonNull(topic, "topic");
            records = List.copyOf(Objects.requireNonNull(records, "records"));
        }

        /** True only for the valid fire-and-forget mode; the connection sends no response frame. */
        public boolean isFireAndForget() {
            return acks == 0;
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.PRODUCE;
        }
    }

    /**
     * One record inside a produce batch.
     *
     * <p>{@code key} and {@code value} use NULLABLE_BYTES: null is distinct from an empty byte
     * array. Callers must treat the arrays as immutable while a request is being encoded.</p>
     */
    public record Record(byte[] key, byte[] value, long timestampMs) {
    }

    public record Response(
            ErrorCode errorCode,
            String topic,
            int partitionId,
            long baseOffset,
            int recordCount,
            int leaderEpoch) implements WireResponse {

        public Response {
            Objects.requireNonNull(errorCode, "errorCode");
            Objects.requireNonNull(topic, "topic");
        }

        @Override
        public ApiKey apiKey() {
            return ApiKey.PRODUCE;
        }
    }
}
