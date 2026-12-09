# 04 — Integration & Observability (`distributed-commit-log` v1 LLD)

## 1. Scope & Test Topology

This document defines the **multi-broker integration harness, observability/telemetry contracts, end-to-end functional scenarios, and fault-injection/chaos verification** for `distributed-commit-log` v1.

- **Scope Covered:**
  - The 3-broker in-process test topology (`RF=3` default test setup), plus the single-broker Spring
    Boot process used for HTTP/Actuator verification.
  - Spring Boot Actuator health checks, Micrometer metrics, and structured diagnostic logs.
  - End-to-end multi-broker happy-path integration tests across producers, followers, and consumer groups.
  - Multi-broker failure, partition, and crash-recovery chaos tests.
- **Out of Scope Here:**
  - Single-component wire codec, disk segment, or coordinator unit tests (covered in `01`, `02`, and `03`).
  - Docker Compose or multi-JVM orchestration and an inter-broker control/metadata wire protocol.
    The locked v1 specs define neither; see §1.1.

### 3-Broker Test Topology

```mermaid
flowchart LR
    subgraph Cluster["InProcessCluster (one JVM, RF=3)"]
        B1["BrokerNode 0<br/>own storage + TCP :ephemeral"]
        B2["BrokerNode 1<br/>own storage + TCP :ephemeral"]
        B3["BrokerNode 2<br/>own storage + TCP :ephemeral"]
        CTRL["Harness controller role<br/>assignments, elections, metadata sync"]
    end

    HARNESS["JUnit E2E / Chaos Harness"] -->|Binary TCP| B1
    HARNESS -->|Binary TCP| B2
    HARNESS -->|Binary TCP| B3
    CTRL -.-> B1
    CTRL -.-> B2
    CTRL -.-> B3
```

- A standalone broker runs as one Spring Boot process with its own `commitlog.replication.replica-id`,
  `commitlog.broker.tcp-port`, `server.port`, and `commitlog.storage.data-dir`. Defaults are TCP
  `9090` and HTTP `8080`.
- The automated multi-broker topology is `com.commitlog.cluster.InProcessCluster`: three
  `BrokerNode`s in one JVM, each with its own broker id, storage directory, TCP listener,
  replication state, coordination state, and meter registry.
- The harness plays the controller role: it broadcasts topic assignments, elects leaders from the
  ISR on failure, synchronizes metadata/ISR snapshots, and supports deterministic
  stop/pause/restart. This is the v1 interpretation of the controller boundary because no
  controller-to-broker wire protocol is specified.
- Integration harnesses start, pause, stop, or restart individual broker nodes deterministically
  without external cloud dependencies. Test data lives under JUnit `@TempDir`.

### 1.1 Implementation Boundary

Clients and replicas always exercise the real binary TCP codec and listener. The difference from a
multi-JVM deployment is orchestration, not protocol behavior: the harness owns the controller role
in memory instead of sending metadata over a control wire. v1 deliberately does not invent that wire
protocol, a Docker Compose file, or cross-process broker discovery. A standalone Spring process
serves one broker and advertises only its own endpoint.

---

## 2. Observability & Telemetry Contracts

### 2.1 Health Checks (`/actuator/health`)

- **`brokerStorage` indicator:** Reports `UP` when `commitlog.storage.data-dir` is a readable and
  writable directory and no local replica is `OFFLINE`; `DOWN` if the directory is unusable or a
  replica is offline. Startup recovery runs before the TCP listener binds, so a serving broker has
  already completed disk recovery.
- **`clusterMetadata` indicator:** Reports `UP` when the broker holds a valid metadata snapshot
  (`controllerId >= 0`) and its own broker id is present in the known broker set; `DOWN` otherwise.

### 2.2 Core Metrics (`/actuator/metrics` & Prometheus)

Every broker exports key operational gauges and counters tagged with `brokerId`, `topic`, `partition`, or `groupId` where applicable:

| Metric Name | Type | Tags | What It Tracks |
| :--- | :--- | :--- | :--- |
| `commitlog.produce.requests` | Counter | `topic`, `partition`, `acks`, `status` | Total produce batches handled (`success` vs. error code) |
| `commitlog.produce.latency` | Timer | `topic`, `partition`, `acks` | End-to-end produce latency (including ISR wait for `acks=-1`) |
| `commitlog.fetch.bytes` | Counter | `topic`, `partition`, `type` (`consumer`/`replica`) | Total record bytes served to consumers and followers |
| `commitlog.partition.leo` | Gauge | `topic`, `partition` | Current local Log End Offset |
| `commitlog.partition.hw` | Gauge | `topic`, `partition` | Current High Watermark offset |
| `commitlog.partition.isr.size` | Gauge | `topic`, `partition` | Active In-Sync Replica count (`< RF` signals degraded replication) |
| `commitlog.partition.leader.epoch` | Gauge | `topic`, `partition` | Current `leaderEpoch` (increments confirm failover elections) |
| `commitlog.consumer.lag` | Gauge | `groupId`, `topic`, `partition` | `HW - committedOffset` per active consumer group partition |
| `commitlog.group.rebalances` | Counter | `groupId` | Total rebalance transitions triggered |

### 2.3 Structured Diagnostic Logging

Log state-changing control events at `INFO`/`WARN` with `brokerId`, `topic`, `partition`, `leaderEpoch`, or `groupId` fields so chaos test failures can be traced immediately:
- Leader election & `leaderEpoch` increments
- ISR shrink and ISR expand events (including lagging `replicaId`)
- Log truncation events on failover or crash recovery (old `LEO` -> truncated `LEO`)
- Consumer group rebalance start/complete (`generationId` transitions)

---

## 3. End-to-End Integration Scenarios

| Test ID | Scenario | Flow & Assertions |
| :--- | :--- | :--- |
| `E2E-01` | **Multi-Broker Produce & Consume (`acks=1` and `acks=-1`)** | Create a 3-partition, `RF=3` topic through the shared `TopicProvisioner`; produce keyed and unkeyed batches across partitions; verify consumer reads every record in per-partition order (`offset < HW`) and `LEO == HW` once followers catch up. |
| `E2E-02` | **`acks=0` Fire-and-Forget Throughput Burst** | Stream a high-volume burst with `acks=0`; verify no response frames are sent, connections stay healthy, and surviving records remain gap-free on the leader. |
| `E2E-03` | **Producer Retry Deduplication** | Simulate a dropped `ProduceResponse` on the wire so the producer retries the exact same `(producerId, baseSequence)` batch; verify the broker returns idempotent success without writing duplicate offsets. |
| `E2E-04` | **Consumer Group Scaling & Offset Resume** | Start 1 consumer in `group-a` reading a 3-partition topic, commit offsets mid-stream, add a 2nd consumer (`generationId` increments, partitions split across both), stop both, and start a fresh consumer verifying resumption from committed offsets. |
| `E2E-05` | **Multi-Segment Roll & Retention Under Load** | Configure small `commitlog.storage.segment-max-bytes` and `commitlog.storage.retention-bytes`; produce continuous batches across multiple segment rolls and verify older closed segments delete cleanly while active tail reads succeed. |

**Automated mapping and simulation boundaries:**

- `EndToEndClusterTest` implements `E2E-01` … `E2E-05` against the in-process cluster. Topic
  creation uses the same `TopicProvisioner` as `POST /admin/topics`; a separate Spring test
  (`CommitLogApplicationTests#adminCreatedTopicIsUsableOverTcpDataPlane`) proves the actual HTTP
  admin path followed by TCP produce/fetch.
- `ChaosClusterTest` implements `CHAOS-01` … `CHAOS-05` with deterministic stop/pause/restart
  operations. "Crash" means stopping a node and, for `CHAOS-04`, appending torn bytes and deleting
  the index before restart. "Consumer crash" in `CHAOS-05` is simulated by letting the coordinator
  expire a member's session; there is no separate consumer runtime in v1.

---

## 4. Fault-Injection & Chaos Verification

| Chaos ID | Injected Fault | Expected Cluster Behavior & Invariants |
| :--- | :--- | :--- |
| `CHAOS-01` | **Partition Leader Crash (`acks=-1`)** | Stop the leader broker of partition `0` mid-stream. Controller promotes an `ISR` follower, bumps `leaderEpoch`, clients refresh metadata on `NOT_LEADER_FOR_PARTITION`, and zero `acks=-1` acknowledged records are lost. |
| `CHAOS-02` | **Stale Leader Fencing** | Isolate or pause an old leader (`epoch = 1`) while `epoch = 2` is elected; unpause the old leader and send a `Produce` / `ReplicaFetch` with `epoch = 1`; verify strict `FENCED_LEADER_EPOCH` rejection and divergent tail truncation upon rejoin. |
| `CHAOS-03` | **Slow / Lagging Follower ISR Shrink & Rejoin** | Pause or throttle one follower beyond `commitlog.replication.replica-lag-time-max-ms`; verify `commitlog.partition.isr.size` drops from `3` to `2` while `acks=-1` writes continue unblocked; unpause follower and verify catch-up and ISR rejoin (`isr.size == 3`). |
| `CHAOS-04` | **Unclean Broker Restart & Disk Recovery** | Stop a broker abruptly, corrupt or truncate trailing bytes of its active `.log` file (and delete the matching `.index`), and restart it; verify startup CRC32 recovery truncates the incomplete tail, reconciles `.index`, and catches up from the leader. |
| `CHAOS-05` | **Consumer Crash Mid-Batch** | Kill one consumer in a 2-consumer group before it commits the latest batch; verify coordinator expires its session, triggers rebalance (`generationId + 1`), assigns its partitions to the surviving consumer, and replays uncommitted records (at-least-once). |