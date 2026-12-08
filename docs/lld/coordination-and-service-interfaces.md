# 03 — Coordination & Service Interfaces (`distributed-commit-log` v1 LLD)

## 1. Scope & Components Covered

This document defines the **consumer group coordination state machine, internal offset persistence/routing, Spring Boot control-plane/service boundaries, and key Java module responsibilities** for `distributed-commit-log` v1.

- **Components Covered:**
  - **Group Coordinator:** Manages consumer group membership, heartbeats, generation IDs, and partition reassignments for each `group.id`.
  - **Offset Manager & Internal Offsets Log:** Persists and retrieves committed consumer offsets per `(groupId, topic, partitionId)` using an internal log/store.
  - **Coordinator Routing Resolver:** Maps a `groupId` (and controller/metadata queries) to the responsible broker node so non-coordinator brokers can return `NOT_COORDINATOR` cleanly.
  - **Spring Boot Control & Service Layer:** Exposes admin/inspection endpoints and Actuator health/metrics without blocking the TCP data plane.
- **Out of Scope Here:**
  - Binary TCP wire frame layouts and request/response byte schemas (`01-protocol-and-wire-format.md`)
  - Segment `.log`/`.index` byte formats, replication/ISR/HW mechanics, and epoch truncation (`02-storage-and-replication-engine.md`)
  - Full multi-broker integration/chaos suites and cluster-wide observability validation (`04-integration-and-observability.md`)

---

## 2. Layouts, States & Transitions

### 2.1 Consumer Group State Machine

Each active `group.id` moves through explicit states tracked by its coordinator:

```mermaid
stateDiagram-v2
    [*] --> Empty
    Empty --> PreparingRebalance: First JoinGroup
    PreparingRebalance --> CompletingRebalance: Quorum / Join Window Complete
    CompletingRebalance --> Stable: Assignments Distributed & Generation Active
    Stable --> PreparingRebalance: Member Join / Leave / Session Timeout
    Stable --> Empty: Last Member Leaves or Times Out
    PreparingRebalance --> Dead: Group Expired / Coordinator Step-Down
    CompletingRebalance --> Dead: Group Expired / Coordinator Step-Down
    Stable --> Dead: Group Expired / Coordinator Step-Down
    Empty --> Dead: Group Expired / Coordinator Step-Down
```

- **`Empty`:** Group exists with no active members; may retain committed offsets until retention/expiration.
- **`PreparingRebalance`:** Rebalance triggered by a new member joining, a member leaving, or a missed heartbeat (`sessionTimeoutMs` exceeded). Existing members are notified via `REBALANCE_IN_PROGRESS` on subsequent heartbeats/commits.
- **`CompletingRebalance`:** Coordinator computes or finalizes partition assignments across active members and increments `generationId` (`generationId + 1`).
- **`Stable`:** Active members hold valid `memberId` + `generationId` and maintain membership via periodic `HEARTBEAT` requests while fetching records and committing offsets.
- **`Dead`:** Group is retired or coordinator stepped down; requests hitting a non-coordinator return `NOT_COORDINATOR`.

### 2.2 Membership, Generation & Offset Commit Rules

- **Member Identity & Generation:**
  - First `JOIN_GROUP` with an empty `memberId` assigns a unique member ID and places/keeps the group in rebalance.
  - Every successful rebalance increments `generationId` monotonically (`1, 2, 3, ...`).
  - `HEARTBEAT` and `COMMIT_OFFSET` check that `memberId` is known and `generationId` matches the active generation; mismatches return `UNKNOWN_MEMBER_ID` or `ILLEGAL_GENERATION`.
- **Partition Assignment Rule (v1):** Assign partitions deterministically (e.g., range or round-robin across sorted active members per subscribed topic) so every consumer in the same generation sees a non-overlapping partition set.
- **Internal Offsets Storage:**
  - Persist committed offsets keyed by `(groupId, topic, partitionId)` -> `{ committedOffset, generationId, timestampMs }` in a dedicated internal offsets log/topic (such as `__consumer_offsets`) backed by the broker's storage/replication engine.
  - Keep an in-memory cache of latest committed offsets on the coordinator for fast `FETCH_OFFSET` reads, hydrated from the internal offsets log on startup or coordinator takeover.
  - `FETCH_OFFSET` returns `-1` when no offset has been committed for that `(groupId, topic, partitionId)`.

### 2.3 Coordinator Routing & Spring Boot Control Plane

- **Coordinator Resolution:** Deterministically map `groupId` to a coordinator broker ID (for example, hash `groupId` modulo internal offsets partition count, then look up that partition's current leader in cluster metadata). If a broker receives a group/offset request for a `groupId` it does not coordinate, reply with `NOT_COORDINATOR`.
- **Spring Boot HTTP Control & Observability Boundaries:**
  - **Topic & Cluster Admin Endpoints:** Create topics (with partition count and replication factor), inspect topics/partitions/leaders/ISR/epochs, and inspect consumer groups/committed offsets.
  - **Actuator & Metrics:** Expose `/actuator/health` and `/actuator/metrics` (plus Prometheus format if enabled) on the HTTP port, decoupled from TCP socket threads.

---

## 3. Responsibilities & Code-Level Design Decisions

- **Single-Writer / Guarded Group State:** Guard each group's membership map, `generationId`, and rebalance state with a per-group lock or single-threaded coordinator task per group so concurrent heartbeats, joins, and timeouts never race on generation bumps.
- **Heartbeat Timeout Sweeper:** Run a lightweight periodic sweeper (or virtual-thread timer per group) that checks `now - lastHeartbeatMs > sessionTimeoutMs` and triggers `PreparingRebalance` cleanly.
- **Offset Commit Durability:** Write offset commit records to the internal offsets store before returning `COMMIT_OFFSET` success (using leader append or replicated write depending on durability setting) so consumer restarts resume without losing committed progress.
- **HTTP Thin Layer Over Core Services:** Keep Spring MVC/Web controllers thin—delegating topic creation, metadata inspection, and group/offset queries directly to broker domain services rather than mixing HTTP logic into the TCP protocol layer.
- **Key Configuration Properties:** Group broker settings cleanly under config properties (`broker.id`, `broker.tcp.port`, `server.port`, `storage.data-dir`, `group.heartbeat.sweep-ms`, `group.default-session-timeout-ms`, `offsets.topic.partitions`).

---

## 4. Component Verification (`03` Coordination & Services)

- **Group Lifecycle & Rebalance:** Verify initial join assigns `memberId` and `generationId = 1`, adding a second consumer bumps `generationId` and splits partitions cleanly, and expiring a member's heartbeat reassigns its partitions to remaining members.
- **Stale Generation & Wrong Coordinator Guards:** Verify `HEARTBEAT` or `COMMIT_OFFSET` with an old `generationId` or unknown `memberId` returns `ILLEGAL_GENERATION` or `UNKNOWN_MEMBER_ID`, and requests sent to a non-coordinator broker return `NOT_COORDINATOR`.
- **Offset Commit & Recovery:** Verify `FETCH_OFFSET` returns `-1` before any commit, returns the latest `nextOffset` after `COMMIT_OFFSET`, and survives coordinator/broker restart when read from the internal offsets log.
- **Spring Boot Admin & Health:** Verify topic creation, cluster/group inspection endpoints, and `/actuator/health` + `/actuator/metrics` respond properly while TCP traffic is active.