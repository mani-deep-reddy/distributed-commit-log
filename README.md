# distributed-commit-log

`distributed-commit-log` is a multi-broker, append-only distributed log and stream broker for
**Java 21** and **Spring Boot 3.5**. Producers, consumers, and peer replicas use a custom
length-prefixed **binary TCP data plane**; topic administration, health, and metrics use a Spring
Boot **HTTP control/observability plane**. The record hot path never goes through HTTP or JSON.

The repository contains the completed v1 implementation: wire codec, segmented storage and
replication engine, consumer-group coordination and durable offsets, a 3-broker test harness, and
end-to-end/chaos/observability verification.

- **Status:** v1 complete (Slices 1–4)
- **Verification:** `./mvnw verify` / `.\mvnw.cmd verify` — 115 tests, 0 failures
- **Specs:** [`docs/requirements.md`](docs/requirements.md),
  [`docs/hld/`](docs/hld), [`docs/lld/`](docs/lld)
- **Build rules:** `AGENTS.md` (local-only; ignored by Git and not shipped in the repository)

---

## 1. Architecture at a Glance

```mermaid
flowchart LR
    subgraph Clients
        P["Producer"]
        C["Consumer / Group Member"]
    end

    subgraph Broker["Broker process (Java 21 + Spring Boot)"]
        TCP["TCP listener + frame codec<br/>(virtual threads)"]
        ROUTER["Request router<br/>Metadata / Produce / Fetch /<br/>ReplicaFetch / Group"]
        STORE["Partition log engine<br/>.log + .index + CRC32"]
        REPL["Replication state<br/>LEO / HW / ISR / leaderEpoch"]
        COORD["Group coordinator +<br/>__consumer_offsets"]
        HTTP["Admin MVC + Actuator<br/>(separate HTTP port)"]
    end

    F["Follower broker"] -->|ReplicaFetch| TCP
    P -->|Binary TCP| TCP
    C -->|Binary TCP| TCP
    TCP --> ROUTER
    ROUTER --> REPL
    ROUTER --> COORD
    REPL --> STORE
    COORD --> STORE
    HTTP --> STORE
    HTTP --> REPL
    HTTP --> COORD
```

### Planes

| Plane | Transport | Responsibility |
| :--- | :--- | :--- |
| **Data plane** | Length-prefixed binary TCP | Metadata discovery, produce/fetch, replica fetch, group membership, offset commits |
| **Control/observability plane** | Spring Boot HTTP | Topic creation and inspection, group/offset inspection, `/actuator/health`, `/actuator/metrics`, `/actuator/prometheus` |
| **Storage engine** | Local files | Append-only `.log` segments, sparse `.index` files, CRC32 recovery, retention |

### Package layout (`com.commitlog`)

| Package | Contents / responsibility |
| :--- | :--- |
| `com.commitlog` | Spring Boot entry point, `BrokerConfiguration` wiring, `BrokerProperties` |
| `com.commitlog.wire` | Frame codec, big-endian primitives, request/response schemas, `ApiKey`, `ErrorCode` |
| `com.commitlog.wire.message` | `Metadata`, `Produce`, `Fetch`, `Group` request/response records |
| `com.commitlog.storage` | `LogManager`, `TopicPartition`, `StorageProperties`, records/results/exceptions |
| `com.commitlog.storage.log` | `PartitionLog`, `LogSegment`, `LogBatchFormat` (on-disk batch layout and recovery) |
| `com.commitlog.replication` | `ReplicationManager`, `ReplicationProperties`, LEO/HW/ISR snapshots, retention sweep |
| `com.commitlog.replication.replica` | `PartitionReplica` state machine, producer sequence deduplication |
| `com.commitlog.coordination` | Cluster metadata, coordinator routing, `ConsumerGroup`, `GroupCoordinator`, `OffsetManager` |
| `com.commitlog.server` | TCP listener, connection handler, request router, per-API handlers, `BrokerRuntime` |
| `com.commitlog.admin` | Thin `AdminController`, admin views/errors, Micrometer metrics, health indicators |
| `com.commitlog.client` | `BrokerClient` shared by tests/harness; uses the same codec as the broker |
| `com.commitlog.cluster` | `InProcessCluster`, `BrokerNode`, follower replication loop, topic provisioning, endpoint registry |

### Key design invariants

#### Binary TCP framing

- Every frame is `frameLength (4B) | apiKey (2B) | apiVersion (2B) | correlationId (4B) | payload`.
- `frameLength` counts the 8-byte header after itself plus the payload:
  `8 <= frameLength <= 16 MiB` by default.
- All multi-byte values are **big-endian**. Strings are `INT16` length + UTF-8; bytes are `INT32`
  length + raw bytes; arrays are `INT32` count + elements.
- A malformed, oversized, unknown-`apiKey`, or unsupported-`apiVersion` frame is
  **connection-fatal**. v1 has no generic error envelope for those cases; the socket closes.
- `Produce` with `acks = 0` is still dispatched (the broker appends it) but **no response frame** is
  written.
- Invalid `acks` returns `INVALID_REQUEST` with `baseOffset = -1`, `recordCount = 0`, and the
  request's `leaderEpoch` echoed.

#### Segmented storage

- Each partition lives under `<data-dir>/<topic>-<partitionId>/`.
- Segment pairs use a 20-digit zero-padded base offset: `<baseOffset>.log` and
  `<baseOffset>.index`.
- A `.log` batch header is:
  `baseOffset (8B) | batchLength (4B) | leaderEpoch (4B) | crc32 (4B) | attributes (1B) |
  recordCount (4B)` followed by records.
- Each record stores `offsetDelta (4B)`, an **absolute** `timestampMs (8B)`, and nullable key/value
  bytes. The absolute timestamp is stored in the LLD's timestamp slot so `PRODUCE` → `FETCH`
  round-trips exactly.
- CRC32 covers the fields after `crc32` (attributes, record count, and record bytes).
- A `.index` entry is exactly **12 bytes**: `relativeOffset (4B) | positionBytes (8B)`. Entries are
  written sparsely once `index-interval-bytes` have accumulated.
- Startup recovery validates CRCs, truncates an incomplete/corrupt trailing batch, reconciles the
  index, and restores LEO from the last valid batch.
- Appends, rolls, truncation, and retention are serialized with a per-partition read/write lock.
  Different partitions never contend on the hot path.

#### Replication and visibility

- Every replica tracks its own **LEO** (next offset to write).
- The leader tracks follower LEOs and last-caught-up times. A lagging follower is removed from the
  **ISR**; a caught-up follower rejoins.
- **HW** is the minimum LEO across the current ISR, capped at the leader's LEO.
- Consumers read strictly below HW; followers may replicate up to `leaderLEO`.
- `acks=1` completes after the local leader append. `acks=-1` completes only after the batch is
  replicated across the active ISR and HW advances, or returns `NOT_ENOUGH_REPLICAS` /
  `REQUEST_TIMED_OUT`.
- `leaderEpoch` is monotonic per partition. Stale produce/replica-fetch requests are rejected with
  `FENCED_LEADER_EPOCH`.
- Failover promotes an ISR replica only. A divergent uncommitted tail is truncated before the old
  leader rejoins as a follower.

#### Coordination and offsets

- `GroupCoordinator` owns the four group APIs (`JOIN_GROUP`, `HEARTBEAT`, `COMMIT_OFFSET`,
  `FETCH_OFFSET`) and rejects non-owners with `NOT_COORDINATOR`.
- A rebalance completes synchronously inside `JOIN_GROUP`: the coordinator increments
  `generationId`, computes deterministic range assignments, and marks existing members as pending
  rejoin. Pending members receive `REBALANCE_IN_PROGRESS` until they rejoin; then stale
  generations get `ILLEGAL_GENERATION` and unknown members get `UNKNOWN_MEMBER_ID`.
- Committed offsets are appended to the internal `__consumer_offsets` topic as
  `(groupId, topic, partitionId) -> (nextOffset, generationId, timestampMs)` records and cached in
  memory. `FETCH_OFFSET` returns `-1` when no commit exists.
- Offset commits use the local leader append path; followers replicate `__consumer_offsets` through
  normal `ReplicaFetch`.

---

## 2. Tech Stack

| Area | Choice |
| :--- | :--- |
| Language | Java 21 (`release=21`) |
| Framework | Spring Boot 3.5.16 (Web MVC, Actuator) |
| Build | Maven Wrapper (`mvnw`, `mvnw.cmd`) |
| TCP concurrency | One virtual thread per connection; per-connection ordered request loop |
| Metrics | Micrometer + Prometheus registry |
| Tests | JUnit 5, AssertJ, Spring Boot Test |
| Storage | Local filesystem; no external database or broker |

Dependencies are managed by the Spring Boot BOM. The only explicit runtime additions are
`spring-boot-starter-web`, `spring-boot-starter-actuator`, `micrometer-core`,
`micrometer-registry-prometheus`, and the test starter.

---

## 3. Build, Run, and Verify

### Build and test

```bash
# POSIX
./mvnw verify

# Windows PowerShell
.\mvnw.cmd verify
```

`verify` compiles, runs the full unit/integration/chaos suite, packages the Spring Boot jar, and
fails on any test failure. Useful narrower commands:

```bash
./mvnw test
./mvnw test -Dtest=EndToEndClusterTest
./mvnw test -Dtest=ChaosClusterTest
./mvnw test -Dtest=ObservabilityTest
```

All test artifacts are written under JUnit `@TempDir` or `target/`. Broker data directories are
ignored by Git.

### Run a single broker

```bash
java -jar target/distributed-commit-log-0.1.0-SNAPSHOT.jar \
  --commitlog.replication.replica-id=0 \
  --commitlog.broker.host=localhost \
  --commitlog.broker.tcp-port=9090 \
  --server.port=8080 \
  --commitlog.storage.data-dir=data/broker-0
```

Or via Maven:

```bash
./mvnw spring-boot:run
```

One broker runs per Spring process. The TCP data plane and the HTTP/Actuator plane are always on
separate ports. Port `0` requests an ephemeral TCP port; the bound port is advertised in metadata
after startup.

The automated multi-broker topology is the in-process 3-broker harness
(`com.commitlog.cluster.InProcessCluster`), which starts three `BrokerNode`s in one JVM — each with
its own broker id, storage directory, TCP listener, replication state, coordination state, and
meter registry — and plays the controller role for topic assignment, failover, and metadata sync.
See [§8](#8-v1-design-decisions--scope-boundaries).

---

## 4. Configuration Reference

Configuration uses one `commitlog` prefix with kebab-case keys. Spring Boot relaxed binding maps
these to `BrokerProperties`, `StorageProperties`, `ReplicationProperties`, and
`CoordinationProperties`.

### Broker and HTTP

| Property | Default | Meaning |
| :--- | :--- | :--- |
| `server.port` | `8080` | Spring HTTP/Actuator port (control plane) |
| `commitlog.broker.host` | `localhost` | Advertised host in metadata and peer endpoints |
| `commitlog.broker.tcp-port` | `9090` | Binary TCP data-plane port; `0` = ephemeral |
| `commitlog.broker.fetch-max-bytes` | `1048576` | Upper bound applied to consumer and replica fetch responses |

### Storage

| Property | Default | Meaning |
| :--- | :--- | :--- |
| `commitlog.storage.data-dir` | `data` | Root directory for per-partition log directories |
| `commitlog.storage.segment-max-bytes` | `67108864` | Roll threshold for the active `.log` segment |
| `commitlog.storage.index-interval-bytes` | `4096` | Sparse `.index` stride |
| `commitlog.storage.retention-ms` | `604800000` | Age threshold for deleting closed segments; `0` disables |
| `commitlog.storage.retention-bytes` | `1073741824` | Total-size threshold for deleting closed segments; `0` disables |

### Replication and producer deduplication

| Property | Default | Meaning |
| :--- | :--- | :--- |
| `commitlog.replication.replica-id` | `0` | This broker's id (also the metrics `brokerId` tag) |
| `commitlog.replication.replica-lag-time-max-ms` | `10000` | Follower lag bound before ISR removal |
| `commitlog.replication.min-insync-replicas` | `1` | Minimum ISR size required before an `acks=-1` produce may complete |
| `commitlog.replication.producer-dedup-window-batches` | `100` | Recent batches retained per producer for retry deduplication |
| `commitlog.replication.producer-dedup-max-producers` | `1000` | Producer ids retained per partition |

### Coordination

| Property | Default | Meaning |
| :--- | :--- | :--- |
| `commitlog.coordination.offsets-topic-partitions` | `50` | Partition count of `__consumer_offsets` |
| `commitlog.coordination.offsets-topic-replication-factor` | `3` | Requested RF for `__consumer_offsets`; clamped to known brokers |
| `commitlog.coordination.group-default-session-timeout-ms` | `10000` | Session timeout used when a join omits one |
| `commitlog.coordination.group-heartbeat-sweep-ms` | `1000` | Heartbeat-timeout sweep cadence |

All property classes validate their values at startup and fail fast on nonsensical limits.

---

## 5. HTTP Admin and Observability Endpoints

### Admin API (`/admin`)

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/admin/cluster` | Local broker id, controller id, known broker ids |
| `POST` | `/admin/topics` | Create a topic (`name`, `partitionCount`, `replicationFactor`) |
| `GET` | `/admin/topics` | List topics with partition assignments and ISR |
| `GET` | `/admin/topics/{topic}` | Inspect one topic |
| `GET` | `/admin/groups` | List consumer-group snapshots |
| `GET` | `/admin/groups/{groupId}` | Inspect one group (state, generation, members, assignments) |
| `GET` | `/admin/groups/{groupId}/offsets` | Committed offsets for a group |

Example:

```bash
curl -X POST http://localhost:8080/admin/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"orders","partitionCount":3,"replicationFactor":3}'
```

Admin handlers are thin adapters over `ClusterMetadata`, `TopicProvisioner`, `GroupCoordinator`, and
`OffsetManager`. They read immutable snapshots and never execute protocol/storage logic on the HTTP
thread.

### Actuator

| Path | Purpose |
| :--- | :--- |
| `/actuator/health` | Aggregate health |
| `/actuator/health/brokerStorage` | Data directory usable and no local replica `OFFLINE` |
| `/actuator/health/clusterMetadata` | Non-negative controller id and local broker known to the cluster |
| `/actuator/metrics` | Micrometer meter inspection |
| `/actuator/prometheus` | Prometheus scrape format |

Exposed endpoints are configured in `application.yml` as
`health,info,metrics,prometheus`; Prometheus export is explicitly enabled.

### Metrics

Every meter carries a `brokerId` tag; partition/group meters add the relevant topic/partition/group
tags.

| Meter | Type | Additional tags |
| :--- | :--- | :--- |
| `commitlog.produce.requests` | Counter | `topic`, `partition`, `acks`, `status` |
| `commitlog.produce.latency` | Timer | `topic`, `partition`, `acks` |
| `commitlog.fetch.bytes` | Counter | `topic`, `partition`, `type` (`consumer`/`replica`) |
| `commitlog.partition.leo` | Gauge | `topic`, `partition` |
| `commitlog.partition.hw` | Gauge | `topic`, `partition` |
| `commitlog.partition.isr.size` | Gauge | `topic`, `partition` |
| `commitlog.partition.leader.epoch` | Gauge | `topic`, `partition` |
| `commitlog.consumer.lag` | Gauge | `groupId`, `topic`, `partition` |
| `commitlog.group.rebalances` | Counter | `groupId` |

### Diagnostic logs

State-changing control events are logged at `INFO`/`WARN` with broker/topic/partition/epoch or
group fields: leader elections, ISR shrink/expand, tail truncation, and completed group rebalances.

---

## 6. Protocol Operations

| ID | API | Direction | Purpose |
| :--- | :--- | :--- | :--- |
| `1` | `METADATA` | Client → Broker | Brokers, topics, partitions, leaders, epochs, replicas, ISR |
| `2` | `PRODUCE` | Producer → Leader | Append a record batch with `acks` `0`, `1`, or `-1` |
| `3` | `FETCH` | Consumer → Leader | Read committed records below HW |
| `4` | `REPLICA_FETCH` | Follower → Leader | Pull records up to leader LEO; report follower offset |
| `5` | `JOIN_GROUP` | Consumer → Coordinator | Join/rejoin and receive assignments |
| `6` | `HEARTBEAT` | Consumer → Coordinator | Maintain membership and detect rebalance |
| `7` | `COMMIT_OFFSET` | Consumer → Coordinator | Persist next offset |
| `8` | `FETCH_OFFSET` | Consumer → Coordinator | Read last committed offset (`-1` if none) |

Error codes are defined in `com.commitlog.wire.ErrorCode` and documented in
[`docs/lld/protocol-and-wire-format.md`](docs/lld/protocol-and-wire-format.md).

---

## 7. Testing

The suite is organized by slice:

| Area | Tests |
| :--- | :--- |
| Wire/framing | `FrameCodecTest`, `ProtocolCodecTest`, `WirePrimitivesTest`, `ConnectionHandlerTest` |
| Storage/replication | `PartitionLogTest`, `LogBatchFormatTest`, `PartitionReplicaTest`, `TopicPartitionTest` |
| Coordination | `GroupCoordinatorTest`, `OffsetManagerTest`, `ClusterMetadataTest`, `CoordinatorRouterTest` |
| Admin/observability | `AdminControllerTest`, `ObservabilityTest`, `CommitLogApplicationTests` |
| Multi-broker E2E | `EndToEndClusterTest` — `E2E-01` … `E2E-05` |
| Multi-broker chaos | `ChaosClusterTest` — `CHAOS-01` … `CHAOS-05` |

The integration suites run real binary TCP traffic through three in-process broker nodes and assert
externally observable invariants: committed-record survival across leader loss, stale-epoch
fencing, divergent-tail truncation, ISR shrink/rejoin, torn-tail recovery, segment rolling and
retention, producer retry deduplication, consumer-group scaling, and uncommitted-record replay.

`CommitLogApplicationTests` additionally proves the HTTP admin path and the TCP data plane share
the same provisioning logic, and that `/actuator/prometheus` exposes broker/partition meters.

---

## 8. v1 Design Decisions & Scope Boundaries

The following choices were made during Slices 1–4 and are reflected in the code and the locked
specs. They are intentional v1 boundaries, not missing hooks for future features.

### 8.1 Connection-fatal protocol errors

An unknown `apiKey` or an unsupported `apiVersion` closes the TCP connection cleanly. v1 defines no
generic error envelope for a frame that cannot be decoded, so no `UNSUPPORTED_VERSION` response is
sent in that case. Invalid `acks` is different: the frame is decodable, so the broker returns
`INVALID_REQUEST` with `baseOffset = -1`, `recordCount = 0`, and the request's `leaderEpoch` echoed.
Valid `acks = 0` requests are dispatched to the handler while suppressing the response frame.

### 8.2 Absolute on-disk timestamps

The LLD names the per-record timestamp field `timestampDeltaMs`, but the batch header has no base
timestamp. v1 therefore stores the **absolute** `timestampMs` in that 8-byte slot. `PRODUCE` →
`FETCH` round-trips the producer timestamp exactly; recovery and indexing do not depend on a base
timestamp.

### 8.3 High Watermark is in-memory; retention clamps to HW

HW is not persisted to a checkpoint file. A restarted leader starts at `HW = 0` and advances again
as ISR replicas report their LEOs. Retention is a separate scheduled delete-only sweep that:

- considers only closed segments,
- deletes only segments whose `nextOffset <= min(minRetainedOffset, HW)`,
- never deletes the active segment.

The active tail therefore stays readable even when `retention-bytes` is smaller than one segment.

### 8.4 Synchronous rebalance and uncommitted-offset sentinel

A group rebalance completes synchronously inside `JOIN_GROUP`: the new generation, assignment, and
pending-rejoin fencing are applied before the join response is built. Existing members receive
`REBALANCE_IN_PROGRESS` until they rejoin the new generation. `FETCH_OFFSET` returns `-1` with
`ErrorCode.NONE` when no offset has been committed; this is deliberately distinct from
`OFFSET_OUT_OF_RANGE`, which describes a fetch/commit target outside the log.

### 8.5 Offset commits use the local leader log plus ReplicaFetch

`COMMIT_OFFSET` appends a record to the local leader's `__consumer_offsets` partition before
returning success, then updates the in-memory cache. Followers replicate those records through the
same `ReplicaFetch` path as user topics. This keeps v1's durability model simple and avoids a
second replication protocol; it is not a distributed transaction or EOS implementation.

### 8.6 In-process 3-broker harness instead of a controller wire protocol

The locked v1 specs do not define an inter-broker control/metadata wire protocol or a Docker
Compose topology. Automatic multi-broker verification therefore uses `InProcessCluster`:

- three `BrokerNode` instances in one JVM,
- each with its own storage directory, TCP listener, replication state, coordination state, and
  meter registry,
- a harness-owned controller role for topic assignment broadcast, leader election, ISR metadata
  sync, and deterministic stop/pause/restart.

Clients still speak the real binary TCP protocol. The standalone Spring Boot process serves one
broker and advertises only its own endpoint. A multi-JVM deployment with a shared controller and a
controller-to-broker wire protocol is outside v1 scope.

### 8.7 Explicitly out of scope for v1

- Exactly-once semantics (EOS) and distributed transactions
- Compression codecs
- Schema registry
- Tiered/object storage
- Cross-region replication
- TLS and ACL hardening
- Docker Compose or multi-JVM orchestration
- A controller/metadata wire protocol between brokers

---

## 9. Repository Layout

```text
.
├── pom.xml
├── mvnw / mvnw.cmd
├── README.md
├── docs/
│   ├── requirements.md
│   ├── hld/
│   │   ├── system-architecture.md
│   │   ├── protocol-and-data-flow.md
│   │   └── storage-and-replication.md
│   └── lld/
│       ├── protocol-and-wire-format.md
│       ├── storage-and-replication-engine.md
│       ├── coordination-and-service-interfaces.md
│       └── integration-and-observability.md
└── src/
    ├── main/java/com/commitlog/
    │   ├── admin/ client/ cluster/ coordination/
    │   ├── replication/ server/ storage/ wire/
    │   ├── BrokerConfiguration.java
    │   ├── BrokerProperties.java
    │   └── CommitLogApplication.java
    ├── main/resources/application.yml
    └── test/java/com/commitlog/
        ├── admin/ coordination/ integration/
        ├── replication/ server/ storage/ wire/
        └── CommitLogApplicationTests.java
```

---

## 10. Specifications

The locked specs are the source of truth for behavior and wire/disk layouts:

- [`docs/requirements.md`](docs/requirements.md) — functional/non-functional requirements and v1
  decisions.
- [`docs/hld/system-architecture.md`](docs/hld/system-architecture.md) — topology, planes,
  metadata/epoch fencing, failure domains.
- [`docs/hld/protocol-and-data-flow.md`](docs/hld/protocol-and-data-flow.md) — transport and
  producer/consumer flows.
- [`docs/hld/storage-and-replication.md`](docs/hld/storage-and-replication.md) — segments, LEO/HW/ISR,
  failover/truncation.
- [`docs/lld/protocol-and-wire-format.md`](docs/lld/protocol-and-wire-format.md) — framing, schemas,
  error codes, connection behavior.
- [`docs/lld/storage-and-replication-engine.md`](docs/lld/storage-and-replication-engine.md) — disk
  layouts, recovery, retention, replication state.
- [`docs/lld/coordination-and-service-interfaces.md`](docs/lld/coordination-and-service-interfaces.md)
  — group state machine, offsets, admin/health boundaries.
- [`docs/lld/integration-and-observability.md`](docs/lld/integration-and-observability.md) — test
  topology, metrics/health/log contracts, E2E and chaos scenarios.

Where this README and a locked spec appear to differ, the spec governs; the implementation decisions
in [§8](#8-v1-design-decisions--scope-boundaries) document the reconciled behavior.
