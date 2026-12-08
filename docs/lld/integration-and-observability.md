# 04 — Integration & Observability (`distributed-commit-log` v1 LLD)

## 1. Scope & Test Topology

This document defines the **multi-broker integration harness, observability/telemetry contracts, end-to-end functional scenarios, and fault-injection/chaos verification** for `distributed-commit-log` v1.

- **Scope Covered:**
  - Local and Docker Compose 3-broker test cluster topology (`RF=3` default test setup).
  - Spring Boot Actuator health checks, Micrometer metrics, and structured diagnostic logs.
  - End-to-end multi-broker happy-path integration tests across producers, followers, and consumer groups.
  - Multi-broker failure, partition, and crash-recovery chaos tests.
- **Out of Scope Here:**
  - Single-component wire codec, disk segment, or coordinator unit tests (covered in `01`, `02`, and `03`).

### 3-Broker Local / Docker Compose Topology

```mermaid
flowchart LR
    subgraph Cluster["Test Cluster (RF=3)"]
        B1["broker-1<br/>TCP :9091 | HTTP :8081"]
        B2["broker-2<br/>TCP :9092 | HTTP :8082"]
        B3["broker-3<br/>TCP :9093 | HTTP :8083"]
    end

    HARNESS["Integration & Chaos Test Runner"] -->|Binary TCP| B1
    HARNESS -->|Binary TCP| B2
    HARNESS -->|Binary TCP| B3
    HARNESS -->|HTTP Admin & Actuator| B1
```

- Each broker runs as an isolated JVM process or container with its own `broker.id`, `broker.tcp.port`, `server.port`, and `storage.data-dir`.
- Integration harnesses can start, pause, stop, or restart individual broker nodes deterministically without external cloud dependencies.

---

## 2. Observability & Telemetry Contracts

### 2.1 Health Checks (`/actuator/health`)

- **`brokerStorage` indicator:** Reports `UP` when `storage.data-dir` is readable/writable and startup recovery has finished; `DOWN` if disk I/O fails or partitions remain offline.
- **`clusterMetadata` indicator:** Reports `UP` once the broker has joined the cluster and holds a valid metadata snapshot (`controllerId >= 0`).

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
| `E2E-01` | **Multi-Broker Produce & Consume (`acks=1` and `acks=-1`)** | Create a 3-partition, `RF=3` topic via HTTP admin API; produce keyed and unkeyed batches across partitions; verify consumer reads every record in per-partition order (`offset < HW`) and `LEO == HW` once followers catch up. |
| `E2E-02` | **`acks=0` Fire-and-Forget Throughput Burst** | Stream a high-volume burst with `acks=0`; verify no response frames are sent, connections stay healthy, and surviving records remain gap-free on the leader. |
| `E2E-03` | **Producer Retry Deduplication** | Simulate a dropped `ProduceResponse` on the wire so the producer retries the exact same `(producerId, baseSequence)` batch; verify the broker returns idempotent success without writing duplicate offsets. |
| `E2E-04` | **Consumer Group Scaling & Offset Resume** | Start 1 consumer in `group-a` reading a 3-partition topic, commit offsets mid-stream, add a 2nd consumer (`generationId` increments, partitions split across both), stop both, and start a fresh consumer verifying resumption from committed offsets. |
| `E2E-05` | **Multi-Segment Roll & Retention Under Load** | Configure small `segment.max.bytes` and `retention.bytes`; produce continuous batches across multiple segment rolls and verify older closed segments delete cleanly while active tail reads succeed. |

---

## 4. Fault-Injection & Chaos Verification

| Chaos ID | Injected Fault | Expected Cluster Behavior & Invariants |
| :--- | :--- | :--- |
| `CHAOS-01` | **Partition Leader Crash (`acks=-1`)** | Stop the leader broker of partition `0` mid-stream. Controller promotes an `ISR` follower, bumps `leaderEpoch`, clients refresh metadata on `NOT_LEADER_FOR_PARTITION`, and zero `acks=-1` acknowledged records are lost. |
| `CHAOS-02` | **Stale Leader Fencing** | Isolate or pause an old leader (`epoch = 1`) while `epoch = 2` is elected; unpause the old leader and send a `Produce` / `ReplicaFetch` with `epoch = 1`; verify strict `FENCED_LEADER_EPOCH` rejection and divergent tail truncation upon rejoin. |
| `CHAOS-03` | **Slow / Lagging Follower ISR Shrink & Rejoin** | Pause or throttle one follower beyond `replica.lag.time.max.ms`; verify `commitlog.partition.isr.size` drops from `3` to `2` while `acks=-1` writes continue unblocked; unpause follower and verify catch-up and ISR rejoin (`isr.size == 3`). |
| `CHAOS-04` | **Unclean Broker Restart & Disk Recovery** | Kill a broker (`SIGKILL` / abrupt container stop), corrupt or truncate trailing bytes of its active `.log` file, and restart it; verify startup CRC32 recovery truncates the incomplete tail, reconciles `.index`, and catches up from the leader. |
| `CHAOS-05` | **Consumer Crash Mid-Batch** | Kill one consumer in a 2-consumer group before it commits the latest batch; verify coordinator expires its session, triggers rebalance (`generationId + 1`), assigns its partitions to the surviving consumer, and replays uncommitted records (at-least-once). |