package com.commitlog.wire;

import com.commitlog.wire.message.Produce;
import java.util.Optional;

/**
 * Structural request validation that belongs to the wire contract rather than the storage or
 * coordination domains.
 *
 * <p>Only values explicitly constrained by the protocol are checked here. For example, a
 * topic/partition exists, leader ownership, ISR state, and leader epochs are domain checks handled
 * by later slices.</p>
 */
public final class ProtocolValidator {

    private ProtocolValidator() {
    }

    /**
     * @return an error response when the request is structurally invalid, otherwise empty.
     */
    public static Optional<WireResponse> validate(WireRequest request) {
        if (request instanceof Produce.Request produce && !isValidAcks(produce.acks())) {
            // No append happened, so baseOffset is -1 and recordCount is 0. The request's epoch is
            // echoed because the spec does not define an error sentinel for that field.
            return Optional.of(new Produce.Response(
                    ErrorCode.INVALID_REQUEST,
                    produce.topic(),
                    produce.partitionId(),
                    -1L,
                    0,
                    produce.leaderEpoch()));
        }
        return Optional.empty();
    }

    public static boolean isValidAcks(short acks) {
        return acks == 0 || acks == 1 || acks == -1;
    }
}
