# 02 — Protocol & Data Flow (`distributed-commit-log` v1)

## 1. Purpose & Boundary with LLD

This document defines the **communication contracts, message flows, and control/observability boundaries** for `distributed-commit-log` v1 across producers, consumers, brokers, and operators.

- **Covered Here:** TCP transport framing, high-level request/response operations, producer `acks` and batching flow, consumer pull and group coordination flow, and Spring Boot control/metrics boundaries.
- **Deferred to LLD:** Exact byte-level header/payload field offsets, error code enums, full consumer group state machine transitions, concurrency/locking mechanics, and Java/Spring class structures.

---

## 2. Transport & Protocol Boundaries

```mermaid
flowchart LR
    P["Producer Client"] -->|TCP Binary Frames| B["Broker TCP Listener"]
    C["Consumer Client"] -->|TCP Binary Frames| B
    FB["Follower Broker"] -->|TCP ReplicaFetch| LB["Leader Broker"]
    OP["Operator / Test Harness"] -->|HTTP / Actuator| SB["Spring Boot Control Plane"]
```

### Binary TCP Data Plane
- **Framing:** Producers, consumers, and peer brokers communicate over persistent TCP connections using **length-prefixed binary frames** so multiple requests and responses can be parsed deterministically over a byte stream.
- **Decode failures:** A malformed frame, unknown `apiKey`, or unsupported `apiVersion` is
  connection-fatal in v1; the broker closes the socket rather than emitting a generic error
  envelope. Structurally valid requests with invalid fields (for example `acks` outside
  `0/1/-1`) receive a normal typed error response.
- **Core Request Categories:**
  - **Cluster & Routing:** `Metadata` (discover brokers, topics, partitions, leaders, and replicas).
  - **Write & Replication:** `Produce` (client batch writes with `acks`) and `ReplicaFetch` (follower log pulls from a partition leader).
  - **Consumer Read & Group State:** `Fetch` (offset-based record reads), `JoinGroup` / `Heartbeat` (group membership and partition assignment), and `CommitOffset` / `FetchOffset` (consumer progress persistence).

### Spring Boot Control & Observability Plane
- Exposes HTTP endpoints for topic creation, cluster/partition inspection, consumer lag visibility, Actuator health checks, and metrics export.
- Does not carry high-volume record batch traffic so administrative calls and metrics scrapes stay isolated from the TCP log path.

---

## 3. Core Data Flows

### A. Metadata Discovery & Routing
1. A producer or consumer connects to a bootstrap broker and requests `Metadata` for one or more topics.
2. The broker responds with current partition counts, leader broker IDs, replica sets, and broker connection addresses.
3. The client routes `Produce` and `Fetch` calls directly to the target partition's current leader, refreshing `Metadata` when a broker reports that it is not the leader or when a connection drops.

### B. Producer Batching & `acks` Write Flow

```mermaid
sequenceDiagram
    participant P as Producer
    participant L as Partition Leader
    participant F as ISR Followers

    P->>L: Produce(topic, partition, batch, acks)
    L->>L: Validate leader & deduplicate batch, append to .log
    alt acks == 0
        Note over P,L: No broker ack required
    else acks == 1
        L-->>P: Ack after local append
        L->>F: Replicate via ReplicaFetch & advance HW
    else acks == all
        L->>F: Replicate via ReplicaFetch & advance HW
        F-->>L: Replicated up to batch offset
        L-->>P: Ack after ISR replication / HW advance
    end
```

1. **Client Batching & Partitioning:** The producer groups records per topic-partition (routing by key hash when a key is present or round-robin otherwise) and attaches batch/sequence identifiers so retries after network timeouts can be deduplicated.
2. **Leader Append:** The partition leader verifies ownership, deduplicates retried batches within the active window, assigns sequential partition offsets, and appends the batch to the active log segment.
3. **Acknowledgment Semantics:**
   - **`acks=0`:** Fire-and-forget; the broker still appends the batch but sends **no response frame**, so the producer does not wait for a broker response.
   - **`acks=1`:** The leader acknowledges after appending locally (subject to local flush policy), without waiting for followers.
   - **`acks=all`:** The leader acknowledges only after replicas in the current In-Sync Replica (ISR) set have replicated the batch and the High Watermark advances (or returns a replication/timeout error if durability cannot be met).

### C. Consumer Pull, Group Membership & Offset Commits

```mermaid
sequenceDiagram
    participant C as Consumer
    participant GC as Group Coordinator
    participant L as Partition Leader

    C->>GC: JoinGroup / Heartbeat
    GC-->>C: Assigned Partitions & Generation
    loop Pull & Commit Loop
        C->>L: Fetch(topic, partition, offset, maxBytes)
        L-->>C: Committed Records (offset < HW)
        C->>C: Process records
        C->>GC: CommitOffset(group, partition, nextOffset)
        GC-->>C: Commit Ack
    end
```

1. **Group Membership & Rebalance:** Consumers sharing a `group.id` register and send periodic heartbeats to a group coordinator, which assigns partitions across active members and triggers reassignment when members join, leave, or time out.
2. **Offset-Driven Pull:** Each consumer pulls batches from its assigned partition leaders starting at its target offset, bounded by `maxBytes` and consumer read visibility rules.
3. **Offset Commits:** After processing records, the consumer commits its next offset through the coordinator (persisted to an internal offsets log) so restarts or rebalances resume cleanly with at-least-once semantics.

---

## 4. Protocol & Flow Verification Boundaries

A v1 implementation satisfies this specification when:
- Length-prefixed TCP frames round-trip cleanly across `Metadata`, `Produce`, `Fetch`, `ReplicaFetch`, and consumer group/offset operations.
- Producers route by key/round-robin, deduplicate retried batches, and honor `acks=0`, `acks=1`, and `acks=all` behavior.
- Consumers pull by offset, rebalance partitions when a group member drops, and resume from committed offsets.
- Spring Boot health, metrics, and admin endpoints respond cleanly without interfering with TCP throughput.