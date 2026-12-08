package com.commitlog.replication.replica;

import com.commitlog.replication.ReplicationException;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Bounded per-partition tracker for producer batch sequences.
 *
 * <p>A producer sends {@code producerId}, {@code baseSequence}, and a record count. The next batch
 * from that producer must start at {@code lastSequence + lastRecordCount}; a retry of a recent
 * batch returns the original offsets and is treated as idempotent success. Sequences older than the
 * bounded window, gaps, and mismatched retries are rejected with
 * {@link ReplicationException.OutOfOrderSequence}.</p>
 *
 * <p><strong>Memory bound:</strong> at most {@code maxBatchesPerProducer} recent batches are kept
 * per producer and at most {@code maxProducers} producers are tracked, evicting least-recently-used
 * entries first. Without these bounds a long-lived broker would retain every producer id forever.</p>
 *
 * <p>Methods are synchronized because callers may invoke from different request threads; the
 * owning {@link PartitionReplica} also serializes appends, but the tracker is safe on its own.</p>
 */
final class ProducerSequenceTracker {

    record BatchRecord(int baseSequence, int recordCount, long baseOffset, long logEndOffset) {
    }

    private static final class ProducerState {
        private boolean hasAppended;
        private int nextSequence;
        private final LinkedHashMap<Integer, BatchRecord> recent = new LinkedHashMap<>();
    }

    private final int maxProducers;
    private final int maxBatchesPerProducer;
    private final LinkedHashMap<Long, ProducerState> producers =
            new LinkedHashMap<>(16, 0.75f, true);

    ProducerSequenceTracker(int maxProducers, int maxBatchesPerProducer) {
        if (maxProducers <= 0 || maxBatchesPerProducer <= 0) {
            throw new IllegalArgumentException("Producer dedup bounds must be > 0");
        }
        this.maxProducers = maxProducers;
        this.maxBatchesPerProducer = maxBatchesPerProducer;
    }

    /** Return the original batch when the retry exactly matches a batch still in the window. */
    synchronized Optional<BatchRecord> findDuplicate(
            long producerId, int baseSequence, int recordCount) {
        ProducerState state = producers.get(producerId);
        if (state == null) {
            return Optional.empty();
        }
        BatchRecord record = state.recent.get(baseSequence);
        if (record == null) {
            return Optional.empty();
        }
        if (record.recordCount() != recordCount) {
            throw new ReplicationException.OutOfOrderSequence(
                    "Retried batch at sequence " + baseSequence + " changed record count from "
                            + record.recordCount() + " to " + recordCount);
        }
        return Optional.of(record);
    }

    /**
     * Validate a new (non-duplicate) batch. A producer's first observed batch may start at any
     * sequence; after that, gaps and stale evicted sequences are rejected.
     */
    synchronized void validateNew(long producerId, int baseSequence, int recordCount) {
        if (baseSequence < 0) {
            throw new ReplicationException.OutOfOrderSequence(
                    "Negative base sequence " + baseSequence);
        }
        if ((long) baseSequence + recordCount > Integer.MAX_VALUE) {
            throw new ReplicationException.OutOfOrderSequence(
                    "Sequence range overflows INT32 at " + baseSequence + " + " + recordCount);
        }
        ProducerState state = producers.get(producerId);
        if (state == null || !state.hasAppended) {
            return;
        }
        if (baseSequence < state.nextSequence) {
            throw new ReplicationException.OutOfOrderSequence(
                    "Sequence " + baseSequence + " is older than next expected "
                            + state.nextSequence + " and is no longer in the dedup window");
        }
        if (baseSequence > state.nextSequence) {
            throw new ReplicationException.OutOfOrderSequence(
                    "Sequence gap: expected " + state.nextSequence + " but received "
                            + baseSequence);
        }
    }

    /** Record a successfully appended batch and evict anything outside the configured bounds. */
    synchronized void record(
            long producerId,
            int baseSequence,
            int recordCount,
            long baseOffset,
            long logEndOffset) {
        ProducerState state = producers.computeIfAbsent(producerId, ignored -> new ProducerState());
        state.hasAppended = true;
        state.nextSequence = baseSequence + recordCount;
        state.recent.put(baseSequence,
                new BatchRecord(baseSequence, recordCount, baseOffset, logEndOffset));
        while (state.recent.size() > maxBatchesPerProducer) {
            Iterator<Map.Entry<Integer, BatchRecord>> iterator =
                    state.recent.entrySet().iterator();
            iterator.next();
            iterator.remove();
        }
        while (producers.size() > maxProducers) {
            Iterator<Long> iterator = producers.keySet().iterator();
            iterator.next();
            iterator.remove();
        }
    }
}
