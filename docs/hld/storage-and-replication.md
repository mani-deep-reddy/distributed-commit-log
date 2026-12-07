# 03 — Storage & Replication (`distributed-commit-log` v1)

## 1. Purpose & Boundary with LLD

This document defines the **data storage model, offset/watermark rules, and leader-follower replication mechanics** for `distributed-commit-log` v1 across brokers.

- **Covered Here:** Partition directory/segment layout, offset progression, Log End Offset (LEO), High Watermark (HW), In-Sync Replica (ISR) membership, pull-based replication, retention, and leader failover/truncation behavior.
- **Deferred to LLD:** Exact on-disk binary record/index byte layouts, index entry size/interval tuning, lock acquisition order, ISR/HW state transition tables, and Java/Spring class structures.

---

## 2. Partition Storage & Segment Layout

Each topic-partition is stored on a broker's local disk under a partition directory (for example, `<data-dir>/<topic>-<partitionId>/`) containing an ordered series of log segments.

```mermaid
flowchart LR
    subgraph PartDir["Partition Directory (e.g., orders-0/)"]
        S0L["00000000000000000000.log<br/>(Closed Segment)"]
        S0I["00000000000000000000.index"]
        S1L["00000000000000001024.log<br/>(Active Segment)"]
        S1I["00000000000000001024.index"]
    end

    REQ["Fetch / ReplicaFetch by Offset"] --> LOC["Locate Segment via Base Offset"]
    LOC --> IDX["Sparse .index Lookup"]
    IDX --> SCAN["Sequential Scan & CRC32 Check"]
```

### Segments & Sparse Indexing
- **`.log` Files:** Append-only files storing sequential batches/records with monotonic 64-bit offsets and per-record CRC32 checksums. Each segment file is named by its starting (`baseOffset`) in zero-padded form.
- **`.index` Files:** Sparse index files mapping offsets to physical byte positions inside the matching `.log` segment so reads at an arbitrary offset jump close to the target record and scan forward sequentially.
- **Segment Rolling:** When the active `.log` segment reaches a configured byte threshold (or age threshold), it closes and a new segment pair (`<nextOffset>.log` / `<nextOffset>.index`) opens for subsequent appends.

### Retention & Crash Recovery
- **Retention:** Background cleanup deletes eligible closed segments when age exceeds `retention.ms` or total partition log size exceeds `retention.bytes`, while keeping the active segment intact and respecting committed/replication safety rules.
- **Startup Recovery:** When a broker starts up, it scans segment records, validates CRC32 checksums, truncates any incomplete or corrupt trailing bytes left by an ungraceful crash, and reconciles `.index` state against `.log` contents before serving traffic.

---

## 3. Offsets, LEO, HW & ISR Mechanics

Correctness across concurrent producers, followers, and consumers relies on three per-replica/per-partition concepts:

- **LEO (Log End Offset):** The offset of the **next** record to be written to a replica's local log. Each replica (leader and each follower) maintains its own local `LEO`.
- **ISR (In-Sync Replicas):** The set of replicas (including the leader) whose local log is caught up with the leader within a configured lag bound (`replica.lag.time.max.ms` / offset lag window).
- **HW (High Watermark):** The highest offset considered **committed and safe from truncation**, derived from the minimum `LEO` across replicas in the current `ISR` (capped at the leader's `LEO`).

```mermaid
stateDiagram-v2
    [*] --> InSync: Caught up with Leader
    InSync --> OutOfSync: Exceeds replica.lag.time.max.ms
    OutOfSync --> InSync: Catches up via ReplicaFetch
```

### Key Visibility & Durability Rules
- **Consumer Read Ceiling:** Standard consumer `Fetch` requests only return records with `offset < HW`. Unreplicated records between `HW` and `leaderLEO` stay hidden from consumers so a leader crash cannot expose data that might be truncated.
- **Follower Replication Ceiling:** Followers can replicate up to `leaderLEO` via `ReplicaFetch`, allowing new replicas to catch up even before `HW` advances past those entries.
- **`acks=all` Rule:** A leader acknowledges an `acks=all` produce batch only after the batch is appended locally and replicated across the active `ISR` so `HW` advances past the batch's end offset (unless ISR shrinks below durability requirements or the request times out).

---

## 4. Leader-Follower Replication & Failover

```mermaid
sequenceDiagram
    participant F as Follower
    participant L as Leader
    participant C as Controller

    loop Pull Loop
        F->>L: ReplicaFetch(topic, partition, followerLEO, leaderEpoch)
        L-->>F: Batches + leaderHW + leaderEpoch
        F->>F: Append batches, update followerLEO & local HW
    end

    Note over L,C: Leader crashes (Epoch 1)
    C->>F: Promote ISR follower, bump leaderEpoch=2
    F->>F: Truncate uncommitted tail > committed HW if needed
    F->>F: Become new Leader (Epoch 2)
```

### Pull-Based Follower Fetch Loop
1. Each follower runs a background loop pulling batches from the partition leader starting at its current `followerLEO`.
2. The leader returns available batches along with current `leaderEpoch` and `HW`.
3. The follower appends batches sequentially to its local `.log`/`.index`, advances `followerLEO`, updates its view of `HW`, and issues the next fetch.

### ISR Shrink, Expand & Leader Failover
- **ISR Shrink:** If a follower stalls or falls behind, the leader removes it from `ISR` so slow/dead followers do not block `acks=all` indefinitely.
- **ISR Expand:** Once a lagging follower catches up to the leader's replication frontier, it is eligible to rejoin `ISR`.
- **Failover & Truncation:** If the leader fails, the controller promotes a replica from `ISR` and increments `leaderEpoch`. Any replica whose local log has uncommitted entries (`offset >= HW`) that diverge from the new leader's log truncates back to the common/committed point before continuing.

---

## 5. Storage & Replication Verification Boundaries

A v1 implementation satisfies this specification when:
- Sequential appends assign gap-free offsets, pass CRC32 validation, roll segments at size limits, and honor `retention.ms` / `retention.bytes` on closed segments.
- Offset lookups via `.index` + sequential scan locate records accurately across rolled segments and recover cleanly after a broker restart.
- Followers replicate via `ReplicaFetch`, `ISR` shrinks on lag/crash and expands on catch-up, and `HW` prevents consumers from reading `offset >= HW`.
- Leader failover promotes an `ISR` member with a higher `leaderEpoch`, fences stale leaders, and preserves `acks=all` writes.