# 02 — Storage & Replication Engine (`distributed-commit-log` v1 LLD)

## 1. Scope & Components Covered

This document defines the **on-disk segment and index layouts, log append/read/roll/retention behavior, LEO/HW/ISR state rules, `leaderEpoch` fencing and truncation, and concurrency/locking rules** for `distributed-commit-log` v1.

- **Components Covered:**
  - **Partition Log & Segment Manager:** Manages `<data-dir>/<topic>-<partitionId>/` directories, `<baseOffset>.log` append-only batch files, sparse `<baseOffset>.index` files, segment rolling, retention cleanup, and crash/CRC32 recovery.
  - **Replica State Tracker:** Tracks local `LEO`, `leaderEpoch`, role (`Leader` vs. `Follower`), and `ISR` membership/lag per partition.
  - **Replication & Watermark Engine:** Drives follower `ReplicaFetch` pull loops, advances `HW`, fences stale epochs, and truncates divergent tails on leader change or recovery.
  - **Producer Sequence Deduplicator:** Tracks `(producerId, sequenceNumber)` state per partition to reject or deduplicate retried batches cleanly.
- **Out of Scope Here:**
  - TCP wire framing and request/response binary schemas (`protocol-and-wire-format.md`)
  - Consumer group coordinator state machines, internal offset topic routing, and Spring Boot HTTP endpoints (`coordination-and-service-interfaces.md`)
  - Full multi-broker chaos scenarios and observability suites (`integration-and-observability.md`)

---

## 2. Layouts, States & Transitions

### 2.1 On-Disk Directory & Segment Naming

- **Partition Directory:** `<data-dir>/<topic>-<partitionId>/`
- **Segment Pair:** For each segment starting at 64-bit `baseOffset` (zero-padded 20 digits):
  - `<20-digit-baseOffset>.log` — Sequential record batches.
  - `<20-digit-baseOffset>.index` — Sparse offset-to-byte-offset index entries.
- **Active vs. Closed Segment:** Only the highest-`baseOffset` segment is active for appends; earlier segments are closed/immutable except for retention deletion.

### 2.2 Binary Layouts (Big-Endian)

#### Log Batch Header & Record Layout (`.log`)
Each batch appended to `.log` carries a header followed by `recordCount` records and a batch CRC32 covering the batch payload/header fields after `crc32`:

```text
+--------------------+--------------------+--------------------+--------------------+
| baseOffset (8B)    | batchLength (4B)   | leaderEpoch (4B)   | crc32 (4B)         |
+--------------------+--------------------+--------------------+--------------------+
| attributes (1B)    | recordCount (4B)   | records[0..N-1] (variable)              |
+--------------------+--------------------+-----------------------------------------+
```

Each record inside a batch stores:
- `offsetDelta` (`INT32` — offset relative to `baseOffset`, so actual offset = `baseOffset + offsetDelta`)
- `timestampMs` (`INT64`) — **absolute** epoch-millisecond timestamp in v1. The batch header has no
  base timestamp, so storing an absolute value is what lets `PRODUCE` → `FETCH` round-trip exactly.
- `key` (`NULLABLE_BYTES`)
- `value` (`NULLABLE_BYTES`)

#### Sparse Index Entry Layout (`.index`)
Each fixed-size index entry is **12 bytes**:

```text
+--------------------+--------------------+
| relativeOffset (4B)| positionBytes (8B) |
+--------------------+--------------------+
```

- `relativeOffset` (`INT32`): `recordOffset - segmentBaseOffset` (`>= 0`).
- `positionBytes` (`INT64`): Byte offset of that batch from the start of the matching `.log` file.
- **Sparse Stride Rule:** Append an index entry only when `bytesSinceLastIndexEntry >= indexIntervalBytes` (e.g., `4096` bytes) or on the first batch of a new segment.
- **Lookup Rule:** Binary-search `.index` for the largest `relativeOffset <= targetRelativeOffset`, seek to `positionBytes` in `.log`, and scan forward sequentially to find the exact batch/record.

### 2.3 Segment Rolling, Retention & Crash Recovery

- **Primary Rolling Rule:** Roll to a new segment (`<nextOffset>.log` and `<nextOffset>.index`) when the active `.log` size reaches `commitlog.storage.segment-max-bytes` (e.g., `64 MiB` default, smaller in tests).
- **Retention Rule:** A separate scheduled sweep inspects only closed segments and deletes a segment
  only when its entire offset range is below both the retention thresholds and
  `min(minRetainedOffset, HW)`. Age (`commitlog.storage.retention-ms`) and total partition size
  (`commitlog.storage.retention-bytes`) are the eligibility thresholds. The active segment is never
  deleted, and retention does not run on the append path.
- **Startup Recovery:** On broker startup, scan `.log` segments from earliest to latest:
  1. Verify batch `crc32` and structural bounds.
  2. Truncate any partial/corrupt trailing batch left by an ungraceful crash.
  3. Rebuild or reconcile `.index` entries so index positions match valid `.log` batches.
  4. Set initial local `LEO` to the end of the last valid batch (or `baseOffset` if empty). HW is not
     persisted, so it starts at `0` and is re-established by ISR reporting.

### 2.4 Replica, ISR & Watermark State Rules

- **Replica Roles:** A broker holds a `ReplicaState` per assigned partition: `LEADER`, `FOLLOWER`, or `OFFLINE` (unloaded/recovering).
- **ISR Membership:**
  - `IN_SYNC`: Replica has fetched/replicated within `commitlog.replication.replica-lag-time-max-ms` and is within allowed lag of the leader.
  - `OUT_OF_SYNC`: Replica exceeded `commitlog.replication.replica-lag-time-max-ms` or has not caught up yet.
  - When a follower lags past the threshold, the leader removes it from `ISR` (shrinking `ISR`). When a follower catches up to the leader's replication frontier, it re-enters `ISR` (expanding `ISR`).
- **LEO & HW Rules:**
  - Every replica tracks its own local `LEO` (offset of next record to be written).
  - The leader tracks each follower's reported `LEO` and last-caught-up timestamp.
  - `HW` equals the minimum `LEO` across all replicas currently in `ISR` (and never exceeds `leaderLEO`).
  - Consumer `Fetch` reads only offsets `< HW`. Follower `ReplicaFetch` can read up to `leaderLEO`.
  - `HW` is in-memory in v1 (no checkpoint file). A restarted leader starts at `HW = 0`; ISR
    followers then report their LEOs and HW advances again.

### 2.5 `leaderEpoch` Fencing & Truncation on Failover

```mermaid
stateDiagram-v2
    [*] --> Follower: Initial Replica Assignment
    Follower --> Leader: Controller Promotes (epoch + 1)
    Leader --> Follower: Demoted / New Epoch Observed
    Leader --> Fenced: Stale Epoch Rejected
    Fenced --> Follower: Align Log & Resume Fetch
    Follower --> Offline: Broker Crash / Disk Error
    Offline --> Follower: Startup CRC Recovery & Truncation
```

- **Epoch Monotonicity:** `leaderEpoch` increases strictly (`1, 2, 3, ...`) on every leader change. Any `Produce` or `ReplicaFetch` carrying a `leaderEpoch` lower than the partition's current `leaderEpoch` is rejected with `FENCED_LEADER_EPOCH`.
- **Promotion & Truncation:**
  - The controller elects a new leader from `ISR` (preferring highest `LEO`) and increments `leaderEpoch`. If no ISR candidate is available, the partition goes `OFFLINE` rather than promoting a replica that might drop `acks=-1` data.
  - The newly promoted leader preserves its existing log up to its own `LEO` and updates `HW` based on the surviving `ISR`.
  - Any follower or recovering old leader whose local log has uncommitted/divergent entries beyond the new leader's valid log/epoch boundary truncates its local log back to the common/committed point before continuing `ReplicaFetch`.

---

## 3. Responsibilities & Code-Level Design Decisions

- **Per-Partition Serialization:** Serialize appends, segment rolls, and truncation per `(topic, partitionId)` (using a dedicated lock per partition) so offset assignment, `.log` writes, and `.index` appends stay in lockstep without blocking unrelated partitions.
- **Immutable Metadata & State Snapshots:** Expose `leaderId`, `leaderEpoch`, `ISR`, and `HW` as immutable snapshots or volatile/atomic fields so concurrent `Fetch` and `Metadata` readers do not contend with writers.
- **Explicit `acks=-1` Completion:** When a leader accepts a `Produce` request with `acks = -1`, complete the producer response only after `HW` advances past the batch's last offset (or fail with `REQUEST_TIMED_OUT` / `NOT_ENOUGH_REPLICAS` if not met in time).
- **Bounded Producer Sequence Window:** Keep a bounded recent-sequence tracker per `producerId` (e.g., last `N` batches per partition) so retried batches with a duplicate sequence return idempotent success (`DUPLICATE_SEQUENCE` handled cleanly as success) without unbounded memory growth.
- **Configurable Knobs:** Expose `commitlog.storage.data-dir`, `commitlog.storage.segment-max-bytes`,
  `commitlog.storage.index-interval-bytes`, `commitlog.storage.retention-ms`,
  `commitlog.storage.retention-bytes`, `commitlog.replication.replica-lag-time-max-ms`, and
  `commitlog.replication.min-insync-replicas` via broker configuration.

---

## 4. Component Verification (`02` Storage & Replication)

- **Append, Offsets & CRC32:** Verify sequential gap-free offset assignment, valid `crc32` on written batches, and `CORRUPT_MESSAGE` detection when bytes are tampered with.
- **Sparse Index & Segment Rolling:** Verify `.log` rolls at `commitlog.storage.segment-max-bytes`, `.index` writes sparse 12-byte entries, and offset lookups find exact records across multiple rolled segments.
- **Retention & Crash Recovery:** Verify closed segments expire by `commitlog.storage.retention-ms` and `commitlog.storage.retention-bytes` while active segments and committed data at/above HW remain untouched; simulate a crash leaving a partial/corrupt tail batch and confirm startup truncates the tail, rebuilds/reconciles the index, and preserves valid prior data.
- **HW, ISR & Failover Truncation:** Verify consumers cannot read `offset >= HW`, slow followers drop out of `ISR` and rejoin when caught up, `acks=-1` advances `HW` before acking, stale `leaderEpoch` requests are rejected, and a recovering old leader truncates its divergent tail.