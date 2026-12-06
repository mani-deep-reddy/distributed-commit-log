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
- **Throughput & Batch Efficiency:** Use sequential log appends, batched writes/fetches, and bounded concurrency (Java 21 virtual threads / NIO) to handle steady multi-batch streams and burst tests on a local machine or Docker Compose cluster.
- **Availability & Crash Recovery:** Tolerate a single broker crash in a 3-broker setup (`RF=3`) with automatic leader failover and broker restart log/index recovery without manual intervention.
- **Resource-Conscious Footprint (Cost):** Runs locally or in Docker Compose with zero cloud spend, bounded memory/disk budgets, and configurable segment sizes/retention.
- **Testability & Observability:** Every core invariant (`acks` behavior, HW visibility, leader failover, consumer group reassignment, restart recovery) is backed by repeatable integration/chaos tests and metrics.

## 3. Key Design Decisions & Trade-Offs

| Decision Area | Choice | Rationale |
| :--- | :--- | :--- |
| **Data Plane vs. Control Plane** | Custom binary TCP wire protocol + Spring Boot actuator/admin | Keeps message framing, batching, and replication lightweight and explicit while leveraging Spring Boot for health, metrics, and admin endpoints. |
| **Storage Format** | Segmented `.log` + sparse `.index` + CRC32 | Models real commit-log sequential I/O, offset indexing, and segment retention simply without external DB/engine overhead. |
| **Replication & Visibility** | Pull-based follower fetch + ISR + High Watermark | Matches Kafka's pull replication model, naturally paces slow followers, and prevents consumers from reading uncommitted data. |
| **Cluster Coordination** | Built-in controller/epoch leader election | Avoids external ZooKeeper in local/Docker runs while enforcing leader epochs against stale leaders. |
| **Delivery & Retries** | At-least-once consumer reads + producer batch deduplication | Prevents duplicate appends on producer retry timeouts without the complexity of distributed EOS transactions in v1. |