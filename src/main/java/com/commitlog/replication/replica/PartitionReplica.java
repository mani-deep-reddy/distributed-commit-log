package com.commitlog.replication.replica;

import com.commitlog.replication.ProduceOutcome;
import com.commitlog.replication.ReplicaRole;
import com.commitlog.replication.ReplicaStateSnapshot;
import com.commitlog.replication.ReplicationException;
import com.commitlog.replication.ReplicationProperties;
import com.commitlog.storage.AppendResult;
import com.commitlog.storage.LogRecord;
import com.commitlog.storage.OffsetOutOfRangeException;
import com.commitlog.storage.RecordInput;
import com.commitlog.storage.TopicPartition;
import com.commitlog.storage.log.PartitionLog;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Replication state and log access for one partition on this broker.
 *
 * <p><strong>Locking:</strong> a single non-fair {@link ReentrantLock} serializes role changes,
 * appends, follower progress, HW advancement, and truncation for this partition. The underlying
 * {@link PartitionLog} has its own per-partition lock; the only nesting order is replica lock then
 * log lock, never the reverse. Different partitions use independent locks, so the hot path never
 * takes a global lock.</p>
 *
 * <p><strong>Watermark invariant:</strong> {@code HW = min(LEO of every ISR member)} capped at the
 * leader LEO. Consumers read {@code offset < HW}; replica fetches may read up to leader LEO. A
 * follower in ISR that stops catching up for {@code replica-lag-time-max-ms} is removed, allowing
 * HW to advance over the remaining ISR. A caught-up follower re-enters ISR and can raise the
 * watermark again.</p>
 *
 * <p><strong>Epoch fencing:</strong> every leader-scoped operation must carry the current
 * {@code leaderEpoch}. A lower or higher epoch is rejected with
 * {@link ReplicationException.FencedLeaderEpoch}; only an explicit promotion may advance the
 * epoch.</p>
 *
 * <p><strong>Visibility:</strong> {@link #snapshot()} is an immutable volatile view for metadata
 * and fetch readers. It is refreshed after every state transition while the lock is held.</p>
 */
public final class PartitionReplica {

    private static final Logger LOG = LoggerFactory.getLogger(PartitionReplica.class);

    /** Result of a follower replica fetch. */
    public record ReplicaFetchResult(
            int leaderEpoch,
            long highWatermark,
            long leaderLogEndOffset,
            List<LogRecord> records) {

        public ReplicaFetchResult {
            records = List.copyOf(records);
        }
    }

    private static final class FollowerProgress {
        private final int replicaId;
        private long logEndOffset;
        private long lastFetchMs;
        private long lastCaughtUpMs;

        private FollowerProgress(int replicaId, long initialLeo, long nowMs) {
            this.replicaId = replicaId;
            this.logEndOffset = initialLeo;
            this.lastFetchMs = nowMs;
            this.lastCaughtUpMs = nowMs;
        }
    }

    private final TopicPartition topicPartition;
    private final PartitionLog log;
    private final ReplicationProperties properties;
    private final int localReplicaId;
    private final Set<Integer> assignedReplicas;
    private final Map<Integer, FollowerProgress> followers = new HashMap<>();
    private final ProducerSequenceTracker deduplicator;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition highWatermarkChanged = lock.newCondition();
    private final LinkedHashSet<Integer> isr = new LinkedHashSet<>();

    private ReplicaRole role;
    private int leaderId;
    private int leaderEpoch;
    private volatile ReplicaStateSnapshot snapshot;

    private PartitionReplica(
            PartitionLog log,
            ReplicationProperties properties,
            ReplicaRole role,
            int localReplicaId,
            int leaderId,
            int leaderEpoch,
            Set<Integer> assignedReplicas) {
        this.log = Objects.requireNonNull(log, "log");
        this.topicPartition = log.topicPartition();
        this.properties = Objects.requireNonNull(properties, "properties");
        this.localReplicaId = localReplicaId;
        this.role = role;
        this.leaderId = leaderId;
        this.leaderEpoch = leaderEpoch;
        this.assignedReplicas = Set.copyOf(assignedReplicas);
        this.deduplicator = new ProducerSequenceTracker(
                properties.getProducerDedupMaxProducers(),
                properties.getProducerDedupWindowBatches());
        if (localReplicaId < 0) {
            throw new IllegalArgumentException("localReplicaId must be >= 0");
        }
        if (!this.assignedReplicas.contains(leaderId)) {
            throw new IllegalArgumentException(
                    "Leader " + leaderId + " is not in assigned replicas " + assignedReplicas);
        }
        if (properties.getMinInsyncReplicas() > this.assignedReplicas.size()) {
            throw new IllegalArgumentException(
                    "min.insync.replicas " + properties.getMinInsyncReplicas()
                            + " exceeds assigned replicas " + this.assignedReplicas.size());
        }
        long now = System.currentTimeMillis();
        for (int replicaId : this.assignedReplicas) {
            if (replicaId != localReplicaId) {
                // A follower's persisted LEO is not known to the leader. Start conservatively at
                // 0 so a restarted leader cannot mark existing data committed until followers
                // actually report catching up.
                followers.put(replicaId, new FollowerProgress(replicaId, 0L, now));
            }
        }
        if (role == ReplicaRole.LEADER) {
            // Kafka-style startup: all assigned replicas begin in ISR. They are removed only when
            // the lag timer proves they stopped catching up.
            isr.addAll(this.assignedReplicas);
            log.updateHighWatermark(Math.min(log.highWatermark(), log.logEndOffset()));
        }
        publishSnapshotLocked();
    }

    /** Create this broker's leader replica. Epochs are monotonic and start at {@code >= 1} in v1. */
    public static PartitionReplica leader(
            PartitionLog log,
            ReplicationProperties properties,
            int leaderId,
            int leaderEpoch,
            Set<Integer> assignedReplicas) {
        properties.validate();
        if (leaderEpoch < 1) {
            throw new IllegalArgumentException("leaderEpoch must be >= 1");
        }
        if (!assignedReplicas.contains(leaderId)) {
            throw new IllegalArgumentException(
                    "Leader " + leaderId + " is not in assigned replicas " + assignedReplicas);
        }
        return new PartitionReplica(
                log, properties, ReplicaRole.LEADER, leaderId, leaderId, leaderEpoch, assignedReplicas);
    }

    /** Create this broker's follower replica for an already-known leader. */
    public static PartitionReplica follower(
            PartitionLog log,
            ReplicationProperties properties,
            int localReplicaId,
            int leaderId,
            int leaderEpoch,
            Set<Integer> assignedReplicas) {
        properties.validate();
        if (leaderEpoch < 0) {
            throw new IllegalArgumentException("leaderEpoch must be >= 0");
        }
        if (localReplicaId == leaderId) {
            throw new IllegalArgumentException("A follower cannot be its own leader");
        }
        if (!assignedReplicas.contains(localReplicaId)) {
            throw new IllegalArgumentException(
                    "Replica " + localReplicaId + " is not in assigned replicas "
                            + assignedReplicas);
        }
        if (!assignedReplicas.contains(leaderId)) {
            throw new IllegalArgumentException(
                    "Leader " + leaderId + " is not in assigned replicas " + assignedReplicas);
        }
        return new PartitionReplica(
                log,
                properties,
                ReplicaRole.FOLLOWER,
                localReplicaId,
                leaderId,
                leaderEpoch,
                assignedReplicas);
    }

    public TopicPartition topicPartition() {
        return topicPartition;
    }

    public PartitionLog log() {
        return log;
    }

    public int localReplicaId() {
        return localReplicaId;
    }

    public Set<Integer> assignedReplicas() {
        return assignedReplicas;
    }

    public ReplicaStateSnapshot snapshot() {
        return snapshot;
    }

    public ReplicaRole role() {
        return snapshot.role();
    }

    public int leaderId() {
        return snapshot.leaderId();
    }

    public int leaderEpoch() {
        return snapshot.leaderEpoch();
    }

    public long highWatermark() {
        return snapshot.highWatermark();
    }

    public long logEndOffset() {
        return snapshot.logEndOffset();
    }

    /**
     * Append a leader batch. Retries with the same {@code (producerId, baseSequence)} return the
     * original offsets without writing new records.
     */
    public ProduceOutcome append(
            int requestLeaderEpoch, long producerId, int baseSequence, List<RecordInput> records) {
        Objects.requireNonNull(records, "records");
        if (records.isEmpty()) {
            throw new IllegalArgumentException("Cannot append an empty batch");
        }
        lock.lock();
        try {
            requireLeader(requestLeaderEpoch);

            Optional<ProducerSequenceTracker.BatchRecord> duplicate =
                    deduplicator.findDuplicate(producerId, baseSequence, records.size());
            if (duplicate.isPresent()) {
                ProducerSequenceTracker.BatchRecord previous = duplicate.get();
                return new ProduceOutcome(
                        previous.baseOffset(),
                        previous.recordCount(),
                        log.logEndOffset(),
                        leaderEpoch,
                        true);
            }
            deduplicator.validateNew(producerId, baseSequence, records.size());

            AppendResult result = log.append(leaderEpoch, records);
            deduplicator.record(
                    producerId, baseSequence, records.size(), result.baseOffset(), result.logEndOffset());

            advanceHighWatermarkLocked(System.currentTimeMillis());
            publishSnapshotLocked();
            return new ProduceOutcome(
                    result.baseOffset(),
                    result.recordCount(),
                    result.logEndOffset(),
                    leaderEpoch,
                    false);
        } finally {
            lock.unlock();
        }
    }

    /** Consumer read gated by the high watermark. Only the partition leader serves this path. */
    public List<LogRecord> fetchCommitted(long fetchOffset, int maxBytes) {
        lock.lock();
        try {
            if (role != ReplicaRole.LEADER || leaderId != localReplicaId) {
                throw new ReplicationException.NotLeader(
                        "Replica " + localReplicaId + " is not leader for " + topicPartition);
            }
            return log.readCommitted(fetchOffset, maxBytes);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Follower pull. The reported {@code fetchOffset} is the follower's LEO before this response;
     * the leader records it, advances HW over the ISR, and returns records up to leader LEO.
     */
    public ReplicaFetchResult fetchReplica(
            int replicaId, int requestLeaderEpoch, long fetchOffset, int maxBytes) {
        lock.lock();
        try {
            requireLeader(requestLeaderEpoch);
            FollowerProgress progress = requireFollower(replicaId);
            if (fetchOffset < log.earliestOffset() || fetchOffset > log.logEndOffset()) {
                throw new OffsetOutOfRangeException(
                        fetchOffset, log.earliestOffset(), log.logEndOffset());
            }
            updateFollowerLocked(progress, fetchOffset, System.currentTimeMillis());
            List<LogRecord> records = log.readReplica(fetchOffset, maxBytes);
            advanceHighWatermarkLocked(System.currentTimeMillis());
            publishSnapshotLocked();
            return new ReplicaFetchResult(
                    leaderEpoch, log.highWatermark(), log.logEndOffset(), records);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Record a follower's LEO after it appended a fetched batch. Safe to call on every pull; the
     * leader is the only writer of follower progress.
     */
    public void acknowledgeFollower(
            int replicaId, int requestLeaderEpoch, long followerLeo, long nowMs) {
        lock.lock();
        try {
            requireLeader(requestLeaderEpoch);
            FollowerProgress progress = requireFollower(replicaId);
            if (followerLeo < 0 || followerLeo > log.logEndOffset()) {
                throw new IllegalArgumentException(
                        "Follower LEO " + followerLeo + " outside [0, " + log.logEndOffset() + "]");
            }
            updateFollowerLocked(progress, followerLeo, nowMs);
            advanceHighWatermarkLocked(nowMs);
            publishSnapshotLocked();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Remove an assigned replica from the ISR immediately.
     *
     * <p>Used when a broker has definitively left (crash/stop) so the remaining replicas are not
     * blocked until the lag timer notices. A returning replica re-enters ISR through the normal
     * caught-up path in {@link #updateFollowerLocked}.</p>
     */
    public void removeFollowerFromIsr(int replicaId) {
        lock.lock();
        try {
            if (replicaId == localReplicaId) {
                throw new IllegalArgumentException("Cannot remove the local leader from its own ISR");
            }
            if (isr.remove(replicaId)) {
                LOG.warn(
                        "ISR shrink brokerId={} topic={} partition={} leaderEpoch={} removedReplica={} isr={}",
                        localReplicaId, topicPartition.topic(), topicPartition.partition(),
                        leaderEpoch, replicaId, isr);
                highWatermarkChanged.signalAll();
                publishSnapshotLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Pre-append durability gate for {@code acks=all}. If the active ISR is below
     * {@code min.insync.replicas}, the broker must reject the write before assigning offsets.
     */
    public void requireMinInsyncReplicas() {
        lock.lock();
        try {
            if (role != ReplicaRole.LEADER || leaderId != localReplicaId) {
                throw new ReplicationException.NotLeader(
                        "Replica " + localReplicaId + " is not leader for " + topicPartition);
            }
            if (isr.size() < properties.getMinInsyncReplicas()) {
                throw new ReplicationException.NotEnoughReplicas(
                        isr.size(), properties.getMinInsyncReplicas());
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Wait until HW reaches {@code targetOffsetExclusive}, which is the batch end offset
     * ({@code baseOffset + recordCount}). This is the {@code acks=all} completion point.
     */
    public void awaitHighWatermark(long targetOffsetExclusive, long timeoutMs) {
        if (targetOffsetExclusive < 0) {
            throw new IllegalArgumentException("targetOffsetExclusive must be >= 0");
        }
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(
                Math.max(0, timeoutMs));
        long lagSliceNanos = TimeUnit.MILLISECONDS.toNanos(
                Math.max(1, properties.getReplicaLagTimeMaxMs()));
        lock.lock();
        try {
            advanceHighWatermarkLocked(System.currentTimeMillis());
            publishSnapshotLocked();
            if (log.highWatermark() >= targetOffsetExclusive) {
                return;
            }
            while (true) {
                if (role != ReplicaRole.LEADER) {
                    throw new ReplicationException.NotLeader(
                            "Partition " + topicPartition + " is no longer led by this broker");
                }
                if (isr.size() < properties.getMinInsyncReplicas()) {
                    throw new ReplicationException.NotEnoughReplicas(
                            isr.size(), properties.getMinInsyncReplicas());
                }
                if (log.highWatermark() >= targetOffsetExclusive) {
                    return;
                }
                long remaining = deadlineNanos - System.nanoTime();
                if (remaining <= 0) {
                    throw new ReplicationException.AcksTimeout(
                            targetOffsetExclusive, log.highWatermark());
                }
                try {
                    highWatermarkChanged.awaitNanos(Math.min(remaining, lagSliceNanos));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new ReplicationException(
                            "Interrupted while awaiting high watermark " + targetOffsetExclusive, e);
                }
                // Time-based ISR shrinking can advance HW without a follower signal, so re-evaluate
                // even when the condition wake-up was spurious.
                advanceHighWatermarkLocked(System.currentTimeMillis());
                publishSnapshotLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Append a batch fetched from the leader. The batch must start at this follower's current LEO;
     * a retried range that is already present is ignored idempotently. Gaps are rejected because
     * they would leave holes in the follower log.
     */
    public void appendReplicated(
            int requestLeaderEpoch,
            long baseOffset,
            long leaderHighWatermark,
            List<RecordInput> records) {
        Objects.requireNonNull(records, "records");
        lock.lock();
        try {
            if (role != ReplicaRole.FOLLOWER) {
                throw new ReplicationException.NotLeader(
                        "Replica " + localReplicaId + " is not a follower for " + topicPartition);
            }
            if (requestLeaderEpoch < leaderEpoch) {
                throw new ReplicationException.FencedLeaderEpoch(requestLeaderEpoch, leaderEpoch);
            }
            if (requestLeaderEpoch > leaderEpoch) {
                // Seeing a newer epoch is how a follower learns about a controller election.
                leaderEpoch = requestLeaderEpoch;
            }
            if (records.isEmpty()) {
                // Empty pulls still carry the leader's HW and must advance follower visibility.
                resetFollowerWatermarkLocked(leaderHighWatermark);
                publishSnapshotLocked();
                return;
            }

            long localLeo = log.logEndOffset();
            if (baseOffset + records.size() <= localLeo) {
                resetFollowerWatermarkLocked(leaderHighWatermark);
                publishSnapshotLocked();
                return;
            }
            if (baseOffset > localLeo) {
                throw new ReplicationException.OutOfOrderSequence(
                        "Follower append gap: expected base offset " + localLeo + " but got "
                                + baseOffset);
            }
            if (baseOffset < localLeo) {
                throw new ReplicationException.OutOfOrderSequence(
                        "Follower batch " + baseOffset + " partially overlaps local LEO " + localLeo);
            }

            AppendResult result = log.append(leaderEpoch, records);
            if (result.baseOffset() != baseOffset) {
                throw new ReplicationException(
                        "Follower appended at " + result.baseOffset() + " instead of " + baseOffset);
            }
            resetFollowerWatermarkLocked(leaderHighWatermark);
            publishSnapshotLocked();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Promote this replica to leader with a strictly higher epoch. The new leader preserves its
     * local log; the surviving ISR starts as just this replica so HW can advance to its LEO.
     */
    public void promoteToLeader(int newLeaderId, int newLeaderEpoch) {
        lock.lock();
        try {
            if (newLeaderEpoch <= leaderEpoch) {
                throw new IllegalArgumentException(
                        "New epoch " + newLeaderEpoch + " must be greater than " + leaderEpoch);
            }
            if (newLeaderId != localReplicaId) {
                throw new IllegalArgumentException(
                        "Replica " + localReplicaId + " cannot promote replica " + newLeaderId);
            }
            if (!assignedReplicas.contains(newLeaderId)) {
                throw new IllegalArgumentException(
                        "Leader " + newLeaderId + " is not assigned to " + topicPartition);
            }
            int previousEpoch = leaderEpoch;
            role = ReplicaRole.LEADER;
            leaderId = newLeaderId;
            leaderEpoch = newLeaderEpoch;
            isr.clear();
            isr.add(newLeaderId);
            log.updateHighWatermark(log.logEndOffset());
            highWatermarkChanged.signalAll();
            publishSnapshotLocked();
            LOG.info(
                    "Leader election brokerId={} topic={} partition={} leaderEpoch={} previousEpoch={} leo={}",
                    localReplicaId, topicPartition.topic(), topicPartition.partition(),
                    leaderEpoch, previousEpoch, log.logEndOffset());
        } finally {
            lock.unlock();
        }
    }

    /**
     * Demote this replica and align its log to the new leader.
     *
     * <p>Any local tail beyond {@code leaderEndOffset} is uncommitted/divergent and is truncated to
     * the common point. A lower local LEO is left alone; the follower pull loop catches it up. The
     * local HW is lowered to {@code min(leaderHighWatermark, localLEO)} because the new leader is
     * authoritative.</p>
     */
    public void alignToLeader(
            int newLeaderId, int newLeaderEpoch, long leaderEndOffset, long leaderHighWatermark) {
        lock.lock();
        try {
            if (newLeaderEpoch < leaderEpoch) {
                throw new ReplicationException.FencedLeaderEpoch(newLeaderEpoch, leaderEpoch);
            }
            if (newLeaderId == localReplicaId) {
                throw new IllegalArgumentException(
                        "Replica " + localReplicaId + " cannot align to itself");
            }
            if (!assignedReplicas.contains(newLeaderId)) {
                throw new IllegalArgumentException(
                        "Leader " + newLeaderId + " is not assigned to " + topicPartition);
            }
            if (leaderEndOffset < 0 || leaderHighWatermark < 0
                    || leaderHighWatermark > leaderEndOffset) {
                throw new IllegalArgumentException("Invalid leader LEO/HW");
            }
            long previousLeo = log.logEndOffset();
            role = ReplicaRole.FOLLOWER;
            leaderId = newLeaderId;
            leaderEpoch = newLeaderEpoch;
            isr.clear();
            if (previousLeo > leaderEndOffset) {
                log.truncateTo(leaderEndOffset);
                LOG.warn(
                        "Log truncation brokerId={} topic={} partition={} leaderEpoch={} oldLeo={} truncatedLeo={}",
                        localReplicaId, topicPartition.topic(), topicPartition.partition(),
                        leaderEpoch, previousLeo, leaderEndOffset);
            }
            resetFollowerWatermarkLocked(leaderHighWatermark);
            highWatermarkChanged.signalAll();
            publishSnapshotLocked();
        } finally {
            lock.unlock();
        }
    }

    /** Mark this replica offline, for example after a disk failure or graceful unload. */
    public void markOffline() {
        lock.lock();
        try {
            role = ReplicaRole.OFFLINE;
            isr.clear();
            highWatermarkChanged.signalAll();
            publishSnapshotLocked();
        } finally {
            lock.unlock();
        }
    }

    /** Truncate to a batch boundary and clamp HW. Used during recovery/failover alignment. */
    public void truncateTo(long offset) {
        lock.lock();
        try {
            log.truncateTo(offset);
            publishSnapshotLocked();
            highWatermarkChanged.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Periodic sweep for time-based ISR shrink and HW advancement. */
    public void sweepIsr(long nowMs) {
        lock.lock();
        try {
            advanceHighWatermarkLocked(nowMs);
            publishSnapshotLocked();
        } finally {
            lock.unlock();
        }
    }

    private void requireLeader(int requestLeaderEpoch) {
        if (requestLeaderEpoch != leaderEpoch) {
            throw new ReplicationException.FencedLeaderEpoch(requestLeaderEpoch, leaderEpoch);
        }
        if (role != ReplicaRole.LEADER) {
            throw new ReplicationException.NotLeader(
                    "Replica " + localReplicaId + " is not leader for " + topicPartition);
        }
        if (leaderId != localReplicaId) {
            throw new ReplicationException.NotLeader(
                    "Leader for " + topicPartition + " is broker " + leaderId);
        }
    }

    private FollowerProgress requireFollower(int replicaId) {
        FollowerProgress progress = followers.get(replicaId);
        if (progress == null) {
            throw new IllegalArgumentException(
                    "Replica " + replicaId + " is not assigned to " + topicPartition);
        }
        return progress;
    }

    private void updateFollowerLocked(FollowerProgress progress, long followerLeo, long nowMs) {
        progress.logEndOffset = followerLeo;
        progress.lastFetchMs = nowMs;
        if (followerLeo >= log.logEndOffset()) {
            progress.lastCaughtUpMs = nowMs;
            isr.add(progress.replicaId);
        }
    }

    private void advanceHighWatermarkLocked(long nowMs) {
        // Followers learn HW from the leader response; only a leader derives it from ISR LEOs.
        if (role != ReplicaRole.LEADER) {
            return;
        }
        shrinkLaggingIsrLocked(nowMs);

        long candidate = log.logEndOffset();
        Iterator<Integer> iterator = isr.iterator();
        while (iterator.hasNext()) {
            int replicaId = iterator.next();
            if (replicaId == localReplicaId) {
                continue;
            }
            FollowerProgress progress = followers.get(replicaId);
            if (progress == null) {
                iterator.remove();
                continue;
            }
            candidate = Math.min(candidate, progress.logEndOffset);
        }
        if (candidate > log.highWatermark()) {
            log.updateHighWatermark(candidate);
            highWatermarkChanged.signalAll();
        }
    }

    private void shrinkLaggingIsrLocked(long nowMs) {
        long lagLimit = properties.getReplicaLagTimeMaxMs();
        for (Map.Entry<Integer, FollowerProgress> entry : followers.entrySet()) {
            int replicaId = entry.getKey();
            FollowerProgress progress = entry.getValue();
            boolean caughtUp = progress.logEndOffset >= log.logEndOffset();
            if (caughtUp && nowMs - progress.lastFetchMs <= lagLimit) {
                progress.lastCaughtUpMs = nowMs;
                if (isr.add(replicaId)) {
                    LOG.info(
                            "ISR expand brokerId={} topic={} partition={} leaderEpoch={} replicaId={} isr={}",
                            localReplicaId, topicPartition.topic(), topicPartition.partition(),
                            leaderEpoch, replicaId, isr);
                }
            } else if (isr.contains(replicaId) && nowMs - progress.lastCaughtUpMs > lagLimit) {
                // The follower may still be fetching but cannot keep up; remove it so acks=all
                // progresses on the remaining ISR instead of blocking forever.
                isr.remove(replicaId);
                LOG.warn(
                        "ISR shrink brokerId={} topic={} partition={} leaderEpoch={} laggingReplica={} isr={}",
                        localReplicaId, topicPartition.topic(), topicPartition.partition(),
                        leaderEpoch, replicaId, isr);
            }
        }
        // The leader is always in ISR; losing it means the partition is offline.
        if (role == ReplicaRole.LEADER) {
            isr.add(localReplicaId);
        }
    }

    private void resetFollowerWatermarkLocked(long leaderHighWatermark) {
        long bounded = Math.min(leaderHighWatermark, log.logEndOffset());
        if (bounded != log.highWatermark()) {
            log.resetHighWatermark(bounded);
        }
    }

    private void publishSnapshotLocked() {
        snapshot = new ReplicaStateSnapshot(
                topicPartition,
                role,
                leaderId,
                leaderEpoch,
                log.logEndOffset(),
                log.highWatermark(),
                new TreeSet<>(isr),
                properties.getMinInsyncReplicas());
    }
}
