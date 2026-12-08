package com.commitlog.replication;

/**
 * Replication-layer failures. Nested types keep the engine's small set of error paths together
 * instead of scattering one-line exception classes across the package.
 */
public class ReplicationException extends RuntimeException {

    public ReplicationException(String message) {
        super(message);
    }

    public ReplicationException(String message, Throwable cause) {
        super(message, cause);
    }

    /** A Produce/ReplicaFetch carried an epoch that is not the partition's current epoch. */
    public static final class FencedLeaderEpoch extends ReplicationException {

        private final int requestEpoch;
        private final int currentEpoch;

        public FencedLeaderEpoch(int requestEpoch, int currentEpoch) {
            super("Fenced leader epoch " + requestEpoch + "; current epoch is " + currentEpoch);
            this.requestEpoch = requestEpoch;
            this.currentEpoch = currentEpoch;
        }

        public int requestEpoch() {
            return requestEpoch;
        }

        public int currentEpoch() {
            return currentEpoch;
        }
    }

    /** This broker is not the leader for the partition. */
    public static final class NotLeader extends ReplicationException {

        public NotLeader(String message) {
            super(message);
        }
    }

    /** The active ISR is smaller than {@code min.insync.replicas}. */
    public static final class NotEnoughReplicas extends ReplicationException {

        private final int isrSize;
        private final int required;

        public NotEnoughReplicas(int isrSize, int required) {
            super("ISR size " + isrSize + " is below min.insync.replicas " + required);
            this.isrSize = isrSize;
            this.required = required;
        }

        public int isrSize() {
            return isrSize;
        }

        public int required() {
            return required;
        }
    }

    /** An {@code acks=all} produce did not reach the high watermark before its timeout. */
    public static final class AcksTimeout extends ReplicationException {

        private final long targetOffset;
        private final long highWatermark;

        public AcksTimeout(long targetOffset, long highWatermark) {
            super("High watermark " + highWatermark + " did not reach " + targetOffset
                    + " before the acks=all timeout");
            this.targetOffset = targetOffset;
            this.highWatermark = highWatermark;
        }

        public long targetOffset() {
            return targetOffset;
        }

        public long highWatermark() {
            return highWatermark;
        }
    }

    /** A producer sequence is a gap, too old for the bounded window, or inconsistent. */
    public static final class OutOfOrderSequence extends ReplicationException {

        public OutOfOrderSequence(String message) {
            super(message);
        }
    }
}
