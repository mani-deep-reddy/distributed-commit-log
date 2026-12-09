# 00 — Requirements & Design Decisions (`distributed-commit-log` v1)

## 1. Functional Requirements
- **Topics & Partitions:** Create topics with a configurable partition count and replication factor; route records to partitions by key hash (or round-robin when key is absent) and reject writes to unknown partitions or non-leader brokers.
- **Append-Only Log & Retention:** Persist records to per-partition append-only `.log` segments with sparse `.index` offset lookups, CRC32 checksums, segment rolling by size, and time/size-based segment retention.
- **Producer Writes & Acks:** Support batched writes over a custom binary TCP protocol with configurable acknowledgments (`acks=0` fire-and-forget, `acks=1` leader append, `acks=all` replicated across in-sync replicas) plus producer batch sequence deduplication on retry.
- **Leader-Follower Replication & High Watermark:** Replicate partition logs from leader to followers via pull fetches, maintain the In-Sync Replica (ISR) set, promote an ISR follower with a monotonic leader epoch on leader failure, and advance the High Watermark (HW) so consumers only read committed records below HW.
- **Consumer Groups & Offsets:** Support pull-based consumers fetching by offset, consumer group membership/heartbeats with partition reassignment on failure, and durable offset commits/lookups.
- **Control & Observability:** Expose Spring Boot Actuator health/metrics (throughput, latency, active segments, ISR count, consumer lag) and basic topic/cluster inspection endpoints.
- **Out of Scope (v1):** Distributed transactions / exactly-once semantics (EOS), message compression codecs, schema registry, tiered object storage, cross-region replication, and TLS/ACL hardening.

## 2. Non-Functional / System Requirements
- **Durability & Consistency over Latency:** Prefer explicit durability/consistency rules (`acks=all` waiting on ISR, HW gating consumer reads, CRC32 validation) over raw speed; surface replica/leader errors clearly rather than serving uncommitted or corrupt data.
- **Throughput & Batch Efficiency:** Use sequential log appends, batched writes/fetches, and bounded concurrency (Java 21 virtual threads / NIO) to handle steady multi-batch streams and burst tests on a local machine or the automated in-process 3-broker cluster.
- **Availability & Crash Recovery:** Tolerate a single broker crash in a 3-broker setup (`RF=3`) with automatic leader failover and broker restart log/index recovery without manual intervention.
- **Resource-Conscious Footprint (Cost):** Runs locally as one Spring Boot process per broker or as the in-process 3-broker test harness, with zero cloud spend, bounded memory/disk budgets, and configurable segment sizes/retention.
- **Testability & Observability:** Every core invariant (`acks` behavior, HW visibility, leader failover, consumer group reassignment, restart recovery) is backed by repeatable integration/chaos tests and metrics.

## 3. Key Design Decisions & Trade-Offs

| Decision Area | Choice | Rationale |
| :--- | :--- | :--- |
| **Data Plane vs. Control Plane** | Custom binary TCP wire protocol + Spring Boot actuator/admin | Keeps message framing, batching, and replication lightweight and explicit while leveraging Spring Boot for health, metrics, and admin endpoints. |
| **Storage Format** | Segmented `.log` + sparse `.index` + CRC32 | Models real commit-log sequential I/O, offset indexing, and segment retention simply without external DB/engine overhead. |
| **Replication & Visibility** | Pull-based follower fetch + ISR + High Watermark | Matches Kafka's pull replication model, naturally paces slow followers, and prevents consumers from reading uncommitted data. |
| **Cluster Coordination** | Built-in controller/epoch leader election | Avoids external ZooKeeper while enforcing leader epochs against stale leaders. |
| **Delivery & Retries** | At-least-once consumer reads + producer batch deduplication | Prevents duplicate appends on producer retry timeouts without the complexity of distributed EOS transactions in v1. |

## 4. v1 Implementation Decisions (as Built)

These decisions resolve ambiguities in the high-level requirements and are implemented consistently
across the wire, storage, replication, coordination, and test layers:

1. **Connection-fatal decode errors:** An unknown `apiKey` or unsupported `apiVersion` closes the TCP
   connection without a response envelope. Invalid `acks` returns `INVALID_REQUEST` with
   `baseOffset = -1`, `recordCount = 0`, and the request `leaderEpoch` echoed. `acks = 0` requests
   are handled but produce no response frame.
2. **Absolute timestamps:** The on-disk record stores absolute `timestampMs` in the 8-byte timestamp
   slot (the LLD calls it `timestampDeltaMs`) so `PRODUCE` → `FETCH` round-trips exactly.
3. **In-memory High Watermark:** HW is not persisted. A restarted leader begins at `HW = 0` and
   advances as ISR replicas report their LEOs. Retention deletes only closed segments entirely below
   `min(minRetainedOffset, HW)` and never the active segment.
4. **Synchronous rebalance:** `JOIN_GROUP` completes the rebalance before responding. Pending
   members receive `REBALANCE_IN_PROGRESS` until they rejoin. `FETCH_OFFSET` returns `-1` with
   `NONE` when no offset is committed, distinct from `OFFSET_OUT_OF_RANGE`.
5. **Offset persistence:** Commits append to the local `__consumer_offsets` leader log and replicate
   to followers via `ReplicaFetch`; there is no separate offset replication protocol in v1.
6. **Verification topology:** Multi-broker tests use the in-process `InProcessCluster` harness
   (separate storage directories, TCP listeners, and state per node) with a harness-owned controller
   role. v1 does not define a Docker Compose topology or an inter-broker control/metadata wire
   protocol.