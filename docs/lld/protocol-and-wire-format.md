# 01 — Protocol & Wire Format (`distributed-commit-log` v1 LLD)

## 1. Scope & Components Covered

This document defines the **binary TCP framing, wire types, request/response contracts, error codes, and connection behavior** for `distributed-commit-log` v1.

- **Components Covered:**
  - **Frame Codec:** Reads and writes length-prefixed binary frames over TCP and enforces size bounds.
  - **Protocol Codec:** Serializes and deserializes requests and responses by `ApiKey` and version.
  - **Message Schemas & Error Codes:** Defines the v1 operations (`Metadata`, `Produce`, `Fetch`, `ReplicaFetch`, `JoinGroup`, `Heartbeat`, `CommitOffset`, `FetchOffset`) and standard wire error codes.
  - **Connection Handler:** Manages per-connection frame parsing, correlation IDs, `acks=0` suppression, and response ordering.
- **Out of Scope Here:**
  - On-disk `.log` and `.index` formats and replication state rules (`storage-and-replication-engine.md`)
  - Consumer group state transitions, internal offset storage, and Spring Boot endpoints (`coordination-and-service-interfaces.md`)

---

## 2. Wire Framing, Encodings & Schemas

### 2.1 Primitive Encodings (Big-Endian)

Multi-byte numbers use **big-endian** byte order.

| Type | Wire Representation |
| :--- | :--- |
| `INT8` / `INT16` / `INT32` / `INT64` | Signed 1-, 2-, 4-, or 8-byte big-endian integer |
| `BOOLEAN` | 1 byte: `0x00` = false, `0x01` = true (any other value is invalid) |
| `STRING` | `INT16` UTF-8 byte length (`>= 0`) followed by UTF-8 bytes |
| `BYTES` | `INT32` byte length (`>= 0`) followed by raw bytes |
| `NULLABLE_BYTES` | `INT32` byte length (`-1` = null, `0` = empty, `> 0` = raw bytes) |
| `ARRAY<T>` | `INT32` item count (`>= 0`) followed by `T` elements |

### 2.2 Frame Header & Rules

```text
+--------------------+--------------------+--------------------+--------------------+--------------------+
| frameLength (4B)   | apiKey (2B)        | apiVersion (2B)    | correlationId (4B) | payload (variable) |
+--------------------+--------------------+--------------------+--------------------+--------------------+
```

- **`frameLength` (`INT32`):** Byte count of everything after `frameLength` (`8 + payload.length`). Must satisfy `8 <= frameLength <= maxFrameBytes` (default `16 MiB`). Validate before allocating a buffer; close the connection on invalid or oversized frames.
- **`apiVersion` (`INT16`):** Fixed to `1` in v1. An unsupported version is **connection-fatal**:
  the broker closes the socket without a response frame. v1 defines no generic error envelope for a
  frame it cannot decode, so `UNSUPPORTED_VERSION` is reserved but not emitted on this path.
- **`apiKey`:** Must be one of the v1 keys in §2.3. An unknown key is likewise connection-fatal.
- **`correlationId` (`INT32`):** Echoed unchanged in the response frame.
- **`acks=0` Behavior:** For `Produce` with `acks = 0`, dispatch the request to the handler (the
  batch must still be appended) but do not send a response frame over the wire.

### 2.3 Operations (`ApiKey`)

| ID | Operation | Role Flow | Core Purpose |
| :--- | :--- | :--- | :--- |
| `1` | `METADATA` | Client -> Broker | Discover brokers, partition leaders, `leaderEpoch`, and ISR |
| `2` | `PRODUCE` | Producer -> Leader | Append a batch of records with `acks` (`0`, `1`, `-1`) |
| `3` | `FETCH` | Consumer -> Leader | Pull committed records (`offset < HW`) from `fetchOffset` |
| `4` | `REPLICA_FETCH` | Follower -> Leader | Pull records up to `leaderLEO` and share follower offset |
| `5` | `JOIN_GROUP` | Consumer -> Coordinator | Join/rejoin group and receive partition assignments |
| `6` | `HEARTBEAT` | Consumer -> Coordinator | Maintain group membership and detect rebalances |
| `7` | `COMMIT_OFFSET` | Consumer -> Coordinator | Persist next offset for `(groupId, topic, partition)` |
| `8` | `FETCH_OFFSET` | Consumer -> Coordinator | Read last committed offset for `(groupId, topic, partition)` |

### 2.4 Wire Error Codes (`INT16`)

| Code | Name | Retryable | Recovery Action |
| :--- | :--- | :--- | :--- |
| `0` | `NONE` | No | Operation succeeded |
| `1` | `UNKNOWN_SERVER_ERROR` | Yes | Backoff and retry; fail after retry limit/timeout |
| `2` | `CORRUPT_MESSAGE` | No | Do not retry batch as-is; fail/quarantine |
| `3` | `UNKNOWN_TOPIC_OR_PARTITION` | Yes | Refresh metadata; retry with backoff up to limit/timeout, then fail if still missing |
| `4` | `NOT_LEADER_FOR_PARTITION` | Yes | Refresh metadata, update leader target, and retry |
| `5` | `FENCED_LEADER_EPOCH` | Yes | Refresh metadata/epoch, back off briefly, and retry |
| `6` | `OFFSET_OUT_OF_RANGE` | No | Do not retry same offset; reset/handle offset error |
| `7` | `REQUEST_TIMED_OUT` | Yes | Back off and retry within operation timeout |
| `8` | `NOT_ENOUGH_REPLICAS` | Yes | Back off and retry until ISR recovers or timeout expires |
| `9` | `DUPLICATE_SEQUENCE` | No | Already committed; treat as idempotent success |
| `10` | `OUT_OF_ORDER_SEQUENCE` | No | Do not blindly retry; reset producer sequence/fail |
| `11` | `NOT_COORDINATOR` | Yes | Refresh coordinator/metadata and retry on target broker |
| `12` | `REBALANCE_IN_PROGRESS` | Yes | Re-enter `JOIN_GROUP` rather than replaying stale request |
| `13` | `UNKNOWN_MEMBER_ID` | Yes | Re-enter `JOIN_GROUP` to obtain a valid member ID |
| `14` | `ILLEGAL_GENERATION` | Yes | Re-enter `JOIN_GROUP` to sync to current generation |
| `15` | `INVALID_REQUEST` | No | Do not retry unchanged request; fix caller input |
| `16` | `UNSUPPORTED_VERSION` | No | Do not retry with same protocol version |

> **v1 framing note:** A frame whose `apiKey` or `apiVersion` cannot be decoded never reaches a
> typed error handler. The connection is closed instead (see §2.2). `UNSUPPORTED_VERSION` remains
> part of the error-code namespace for future request-level negotiation but is not sent by the v1
> connection handler.

### 2.5 Retryable Error Strategy

`Retryable` means the failure *may* clear on its own or after a state refresh—not that every retryable error should loop forever with the same request:

- **Bounded Budget Always:** Every retry path must enforce a retry cap, backoff, and overall timeout so a non-existent topic or dead broker fails cleanly instead of spinning indefinitely.
- **Metadata & Routing Refresh (`UNKNOWN_TOPIC_OR_PARTITION`, `NOT_LEADER_FOR_PARTITION`, `NOT_COORDINATOR`):** Refresh cluster/coordinator metadata before retrying. For `UNKNOWN_TOPIC_OR_PARTITION`, if the topic/partition still does not exist after bounded retries/timeout, surface the error rather than retrying forever.
- **Epoch & Transient Replication/Server Backoff (`FENCED_LEADER_EPOCH`, `REQUEST_TIMED_OUT`, `NOT_ENOUGH_REPLICAS`, `UNKNOWN_SERVER_ERROR`):** Back off briefly (refreshing metadata for `FENCED_LEADER_EPOCH`) and retry within the timeout window.
- **Group Rejoin (`REBALANCE_IN_PROGRESS`, `UNKNOWN_MEMBER_ID`, `ILLEGAL_GENERATION`):** Stop using the current generation/assignment and rejoin via `JOIN_GROUP` before continuing heartbeats or offset commits.

### 2.6 Request & Response Fields

- **`METADATA` (`1`):**
  - *Request:* `topics: ARRAY<STRING>` (empty = all topics).
  - *Response:* `controllerId: INT32`, `brokers: ARRAY<{nodeId, host, port}>`, `topics: ARRAY<{errorCode, topic, partitions: ARRAY<{errorCode, partitionId, leaderId, leaderEpoch, replicaIds, isrIds}>}>`.
- **`PRODUCE` (`2`):**
  - *Request:* `acks: INT16` (`0`, `1`, or `-1`), `timeoutMs: INT32`, `topic: STRING`, `partitionId: INT32`, `leaderEpoch: INT32`, `producerId: INT64`, `baseSequence: INT32`, `records: ARRAY<{key: NULLABLE_BYTES, value: NULLABLE_BYTES, timestampMs: INT64}>`.
  - *Response (omitted when `acks == 0`):* `errorCode: INT16`, `topic: STRING`, `partitionId: INT32`, `baseOffset: INT64`, `recordCount: INT32`, `leaderEpoch: INT32`.
  - *Invalid `acks` (`INVALID_REQUEST`):* no append occurs, so `baseOffset = -1` and
    `recordCount = 0`; the request's `leaderEpoch` is echoed because the spec defines no error
    sentinel for that field.
- **`FETCH` (`3`):**
  - *Request:* `topic: STRING`, `partitionId: INT32`, `fetchOffset: INT64`, `maxBytes: INT32`.
  - *Response:* `errorCode: INT16`, `topic: STRING`, `partitionId: INT32`, `highWatermark: INT64`, `records: ARRAY<{offset, timestampMs, key, value}>` (strictly `offset < highWatermark`).
  - *Bound:* the broker caps the effective response size at `commitlog.broker.fetch-max-bytes` even
    when the client requests more.
- **`REPLICA_FETCH` (`4`):**
  - *Request:* `replicaId: INT32`, `topic: STRING`, `partitionId: INT32`, `leaderEpoch: INT32`, `fetchOffset: INT64`, `maxBytes: INT32`.
  - *Response:* `errorCode: INT16`, `leaderEpoch: INT32`, `highWatermark: INT64`, `leaderLeo: INT64`, `records: ARRAY<{offset, timestampMs, key, value}>`.
  - *Bound:* also capped at `commitlog.broker.fetch-max-bytes`. A request carrying a stale
    `leaderEpoch` returns `FENCED_LEADER_EPOCH`; a broker that is not the current partition leader
    returns `NOT_LEADER_FOR_PARTITION`.
- **`JOIN_GROUP` (`5`):**
  - *Request:* `groupId: STRING`, `memberId: STRING`, `sessionTimeoutMs: INT32`, `topics: ARRAY<STRING>`.
  - *Response:* `errorCode: INT16`, `generationId: INT32`, `memberId: STRING`, `assignments: ARRAY<{topic, partitionIds: ARRAY<INT32>}>`.
- **`HEARTBEAT` (`6`):**
  - *Request:* `groupId: STRING`, `generationId: INT32`, `memberId: STRING`.
  - *Response:* `errorCode: INT16`.
- **`COMMIT_OFFSET` (`7`):**
  - *Request:* `groupId: STRING`, `generationId: INT32`, `memberId: STRING`, `topic: STRING`, `partitionId: INT32`, `nextOffset: INT64`.
  - *Response:* `errorCode: INT16`.
- **`FETCH_OFFSET` (`8`):**
  - *Request:* `groupId: STRING`, `topic: STRING`, `partitionId: INT32`.
  - *Response:* `errorCode: INT16`, `committedOffset: INT64` (`-1` if uncommitted).

### 2.7 Connection Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Open: TCP Accept
    Open --> ReadingFrame: Read header & payload
    ReadingFrame --> Handling: Valid frame (8 <= len <= maxFrameBytes, known key/version)
    ReadingFrame --> Closed: EOF / Invalid length / OOM guard / unknown apiKey / unsupported apiVersion
    Handling --> WritingFrame: Response required (acks != 0)
    Handling --> ReadingFrame: acks == 0
    WritingFrame --> ReadingFrame: Write complete
    WritingFrame --> Closed: Socket write error
```

---

## 3. Responsibilities & Implementation Guardrails

- **One Partition Per `PRODUCE` / `FETCH` / `REPLICA_FETCH` Frame:** Keep wire payloads flat per `(topic, partitionId)` so encoding/decoding stays simple and error reporting per partition is unambiguous.
- **Shared Codec Across Broker & Client:** Use the same request/response serialization logic in both broker handlers and client/test code so wire formats cannot drift.
- **Bounds Check Before Allocation:** Check `frameLength` and array counts against remaining bytes before allocating arrays/buffers so malformed or oversized traffic cannot crash a broker with OOM.
- **Serialize Socket Writes:** Use Java 21 virtual threads for connection handling, and synchronize writes per connection so concurrent or delayed responses never interleave bytes on a TCP stream.

---

## 4. Component Verification (`01` Wire & Framing)

- Round-trip encode and decode every request and response type, including empty arrays, null keys/values, and `-1` sentinels.
- Test fragmented TCP reads (byte-by-byte / partial chunks) and coalesced frames (multiple frames in one write) with `correlationId` matching.
- Reject `frameLength < 8` or `frameLength > maxFrameBytes` before buffer allocation and close the socket cleanly.
- Verify an unknown `apiKey` or unsupported `apiVersion` closes the connection without a response frame.
- Verify `acks = 0` still dispatches the append but sends no response frame, `acks = 1` returns a `ProduceResponse`, and invalid `acks` returns `INVALID_REQUEST` with `baseOffset = -1`, `recordCount = 0`, and the request epoch echoed.
- Verify concurrent writes on the same connection produce intact, non-interleaved frames.