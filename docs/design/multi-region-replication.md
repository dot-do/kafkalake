# Multi-Region Replication Strategy for KafkaLake

**Issue:** kafkalake-05j
**Status:** Design Document (no code changes)
**Date:** 2026-02-01

## Problem Statement

KafkaLake's cloud mode relies on Cloudflare Durable Objects (DOs) for partition coordination and message buffering. Each Durable Object instance runs in a single Cloudflare colo (data center), selected based on the first request that creates it. This creates a fundamental problem for globally distributed consumers:

1. **Single-region writes**: A `PartitionDO` lives in one colo. Producers near that colo get low latency; producers far away pay cross-region RTT on every `produce()` call.
2. **Single-region reads**: Consumers in other regions must route to the DO's home colo for every `read()`, `/stream`, or `/ws` request. For real-time SSE/WebSocket consumers, this means persistent cross-region connections.
3. **Consumer group coordination**: The `ConsumerGroupDO` also lives in a single colo, adding latency to `join`, `heartbeat`, `commit`, and `acquire` operations for remote members.
4. **No fault isolation**: If the DO's home colo experiences degradation, all producers and consumers are affected regardless of their own proximity to healthy infrastructure.

### Requirements

- Consumers in any Cloudflare region should be able to read messages with low latency
- Producers should be able to write without mandatory cross-region hops for every message
- The solution must preserve KafkaLake's ordering guarantees within a partition
- The migration path from single-region must be non-breaking for existing clients
- The solution should leverage existing Cloudflare primitives (R2, DOs, Workers, Queues) rather than requiring external infrastructure

## Current Architecture Summary

Before evaluating options, here is how the current system works:

```
Producer --> Worker (any colo) --> PartitionDO (single colo)
                                      |
                                      |--> SQLite WAL (immediate durability)
                                      |--> In-memory buffer (fast reads)
                                      |--> Alarm: flush to R2 (Delta Lake Parquet)
                                      |
Consumer <-- Worker (any colo) <-- PartitionDO (single colo)
                                      |
ConsumerGroupDO (single colo) <--- offset tracking, rebalance, share groups
```

Key observations from the codebase:

- `PartitionDO` stores messages in SQLite and periodically flushes to R2 as Parquet files with Delta Lake transaction log entries
- After flush, messages are deleted from SQLite and watermarks are advanced
- Consumers can read from the DO's SQLite buffer (hot data) or from R2 (cold data, not yet implemented in read path)
- `ConsumerGroupDO` tracks offsets in DO storage (`state.storage.put`) and coordinates partition assignment
- R2 is already globally replicated by Cloudflare, so flushed Parquet files are accessible from any region

## Options Analysis

### Option A: R2 as Shared Storage (Read-from-R2)

**Concept**: Consumers in remote regions read directly from R2 Parquet files instead of routing to the PartitionDO. The DO remains the single writer, but reads are decoupled.

**How it works**:

1. PartitionDO writes to R2 as it does today (Parquet + Delta Lake log)
2. A new `ReaderWorker` or client-side logic reads the Delta Lake transaction log from R2 to discover available Parquet files
3. For "hot" data (not yet flushed), consumers either:
   a. Accept slightly stale reads (up to `FLUSH_INTERVAL_MS` = 1 second), or
   b. Optionally call the PartitionDO for the tail of unflushed messages
4. Consumer offset tracking is done via a regional `ConsumerGroupDO` or via R2 metadata

**Architecture**:

```
Producer --> PartitionDO (colo A)
                |
                |--> SQLite (hot)
                |--> R2 flush (cold, globally replicated)
                |
Consumer (colo A) --> PartitionDO (hot + cold via DO)
Consumer (colo B) --> R2 directly (cold) + optional DO call (hot tail)
Consumer (colo C) --> R2 directly (cold) + optional DO call (hot tail)
```

**Consistency guarantees**:
- **Strong for flushed data**: R2 provides strong read-after-write consistency within a region and eventual consistency globally. Flushed Parquet files are immutable, so once the Delta Lake log references them, they are safe to read.
- **Eventual for hot data**: Unflushed messages (up to 1s window) are only available from the PartitionDO. Remote consumers choosing to skip the DO call will have a visibility lag equal to the flush interval.
- **Offset ordering preserved**: Parquet files encode offset ranges in filenames and metadata. Consumers reconstruct total order by reading files sequentially.

**Tradeoffs**:

| Advantage | Disadvantage |
|-----------|-------------|
| Minimal changes to write path | Hot data still requires DO access for real-time consumers |
| Leverages existing R2 global replication | R2 list/get operations add latency vs. in-memory buffer |
| No new DO classes needed | Delta Lake log reading adds client complexity |
| Immutable files = simple consistency model | Flush interval creates visibility lag for remote consumers |
| Works with existing Delta Lake tooling | Small messages are inefficient as individual Parquet reads |

### Option B: DO-to-DO Replication via Alarm-Based Polling

**Concept**: Create regional replica DOs that periodically pull messages from the primary PartitionDO. Consumers route to their nearest replica.

**How it works**:

1. For each partition, create `ReplicaPartitionDO` instances pinned to target regions using DO location hints
2. Each replica uses DO alarms to periodically poll the primary PartitionDO for new messages since its last known offset
3. Replicas store messages in their own SQLite buffer, supporting the same read/stream/ws API
4. Consumers are routed to the nearest replica based on the Worker's colo

**Architecture**:

```
Producer --> PartitionDO (primary, colo A)
                |
                |--> SQLite WAL + R2 flush
                |
ReplicaPartitionDO (colo B) --poll--> PartitionDO (colo A)
   |                                       |
   |--> SQLite buffer                      |
   |--> SSE/WS for local consumers         |
                                           |
ReplicaPartitionDO (colo C) --poll--> PartitionDO (colo A)
   |
   |--> SQLite buffer
   |--> SSE/WS for local consumers
```

**Consistency guarantees**:
- **Eventual consistency**: Replicas lag behind the primary by the polling interval (configurable, minimum ~100ms due to alarm granularity)
- **Offset ordering preserved**: Replicas fetch in offset order from the primary, maintaining sequential consistency
- **No split-brain**: Single primary writer guarantees no conflicting writes. Replicas are read-only.
- **Consumer offsets**: Must be tracked per-replica or centrally. If tracked per-replica, a consumer switching regions may re-read or skip messages.

**Tradeoffs**:

| Advantage | Disadvantage |
|-----------|-------------|
| Low-latency reads from local replica | Replication lag (100ms minimum per alarm interval) |
| Full API compatibility (same PartitionDO interface) | More DOs = more cost (each replica has its own storage) |
| Real-time SSE/WS works locally | Replica management complexity (creation, teardown, monitoring) |
| Works for both hot and cold data | Cross-region fetch on every poll adds to primary DO load |
| Simple consumer routing (nearest replica) | Consumer offset portability across replicas is complex |

### Option C: Cloudflare Smart Placement for DO Location

**Concept**: Use Cloudflare's Smart Placement feature to automatically locate DOs near the majority of their callers, rather than manually managing replication.

**How it works**:

1. Enable Smart Placement in `wrangler.toml` for the PartitionDO class
2. Cloudflare automatically monitors request origins and may relocate the DO to a colo that minimizes aggregate latency
3. No application-level changes needed

**Architecture**:

```
Producer (colo A) --> PartitionDO (auto-placed, currently colo B)
Producer (colo C) --> PartitionDO (auto-placed, currently colo B)
Consumer (colo A) --> PartitionDO (auto-placed, currently colo B)
Consumer (colo C) --> PartitionDO (auto-placed, currently colo B)

[If traffic shifts to mostly colo A callers, CF may relocate DO to colo A]
```

**Consistency guarantees**:
- **Strong consistency**: Single DO instance, all reads and writes go through it. No replication lag.
- **Ordering guaranteed**: Same single-writer model as today.
- **No data loss during relocation**: Cloudflare handles DO migration transparently.

**Tradeoffs**:

| Advantage | Disadvantage |
|-----------|-------------|
| Zero application code changes | Only optimizes for one region (the "center of gravity") |
| Strong consistency preserved | Remote consumers still pay cross-region RTT |
| No additional DOs or complexity | No control over placement decisions |
| Free (no additional cost) | Does not help when producers and consumers are in different regions |
| Works today with a config change | Not a replication strategy; just placement optimization |

## Recommended Approach: Hybrid (A + C)

The recommended strategy combines **Option A (R2 as Shared Storage)** with **Option C (Smart Placement)**, phased over two milestones:

### Phase 1: Smart Placement + R2 Cold Read Path (Low effort, immediate benefit)

Enable Smart Placement to optimize DO location for the common case, and build out the R2 read path so consumers can read flushed (cold) data from any region without hitting the DO.

**Changes required**:

1. **wrangler.toml**: Add `placement = { mode = "smart" }` to PartitionDO and ConsumerGroupDO classes
2. **New: `R2Reader` module** (`src/reader/r2-reader.ts`):
   - Reads Delta Lake transaction log from R2
   - Lists and reads Parquet files for a topic/partition
   - Returns messages in offset order
   - Caches transaction log entries for efficiency
3. **Updated: Consumer read path**:
   - For offsets below the PartitionDO's low watermark, read from R2 via `R2Reader`
   - For offsets at or above the low watermark, read from the PartitionDO (hot path)
   - The client determines the boundary by calling `/metadata` on the PartitionDO

**Consistency**: Strong for all reads. Cold data comes from immutable R2 files. Hot data comes from the authoritative PartitionDO. The low watermark provides a clear boundary.

### Phase 2: Regional Read Replicas via R2 + Notification (Higher effort, full multi-region)

For workloads that require low-latency access to hot (unflushed) data from multiple regions, introduce lightweight regional read caches.

**Changes required**:

1. **New: `RegionalCacheDO`** (`src/region/cache-do.ts`):
   - A lightweight DO that caches the hot tail of a partition
   - Receives push notifications from the primary PartitionDO after each produce (via `waitUntil` or Cloudflare Queue)
   - Maintains a small SQLite buffer of recent messages (last N seconds or M messages)
   - Supports the same `/read`, `/stream`, `/ws` API as PartitionDO
   - Read-only: does not accept produce requests

2. **New: `RegionalRouter` Worker** (`src/region/router.ts`):
   - Routes consumer requests to the nearest `RegionalCacheDO`
   - Falls back to the primary PartitionDO if the regional cache is unavailable or behind
   - Uses `request.cf.colo` to determine the consumer's region

3. **Updated: PartitionDO notification**:
   - After each successful `produce()`, push new messages to registered regional caches
   - Use Cloudflare Queues (if available) or direct DO-to-DO fetch for push delivery
   - Regional caches register themselves with the primary during initialization

4. **Configuration**:
   ```typescript
   interface MultiRegionConfig {
     /** Enable multi-region replication */
     enabled: boolean
     /** Target regions for read replicas */
     regions?: string[]
     /** Maximum replication lag before falling back to primary (ms) */
     maxLagMs?: number
     /** Push mechanism: 'direct' | 'queue' */
     pushMechanism?: 'direct' | 'queue'
   }
   ```

5. **Updated: Consumer offset tracking**:
   - Consumer offsets continue to be tracked in the `ConsumerGroupDO`
   - Regional caches do not track offsets; they only serve data
   - Offset commits still go to the central `ConsumerGroupDO` (via Smart Placement)

**Consistency**: Eventual for hot data in regional caches (lag depends on push latency, typically <50ms within Cloudflare's network). Strong for cold data via R2. Consumers can opt into strong consistency by routing directly to the primary.

## API Changes

### New Configuration

```typescript
interface KafkaLakeOptions {
  // ... existing fields ...

  /** Multi-region replication configuration */
  multiRegion?: {
    /** Enable regional read replicas (default: false) */
    enabled: boolean
    /** Preferred regions for read replicas */
    regions?: string[]
    /** Maximum acceptable replication lag in ms (default: 1000) */
    maxLagMs?: number
    /** Consistency mode for reads: 'strong' | 'eventual' (default: 'eventual') */
    readConsistency?: 'strong' | 'eventual'
  }
}
```

### New Endpoints on PartitionDO

```
GET  /metadata          (existing - add replication status)
POST /register-replica  (Phase 2 - regional cache registration)
GET  /watermarks        (new - returns {hwm, lwm, flushLag} for routing decisions)
```

### New Endpoints on RegionalCacheDO (Phase 2)

```
POST /push         Receive messages from primary
GET  /read         Same interface as PartitionDO /read
GET  /stream       Same interface as PartitionDO /stream
GET  /ws           Same interface as PartitionDO /ws
GET  /status       Returns {lag, lastReceivedOffset, primaryColo}
```

### New wrangler.toml Bindings (Phase 2)

```toml
[[durable_objects.bindings]]
name = "PARTITION"
class_name = "PartitionDO"

[durable_objects.bindings.placement]
mode = "smart"

[[durable_objects.bindings]]
name = "REGIONAL_CACHE"
class_name = "RegionalCacheDO"

# No smart placement - we want these in specific regions
```

## Consistency Guarantees Summary

| Scenario | Phase 1 | Phase 2 |
|----------|---------|---------|
| **Write ordering** | Strong (single PartitionDO) | Strong (single PartitionDO) |
| **Read from same region as DO** | Strong (direct DO access) | Strong (direct DO access) |
| **Read cold data from remote region** | Strong (immutable R2 files) | Strong (immutable R2 files) |
| **Read hot data from remote region** | Strong (routes to primary DO) | Eventual (regional cache, configurable lag) |
| **Consumer offset commits** | Strong (single ConsumerGroupDO) | Strong (single ConsumerGroupDO) |
| **Consumer group rebalance** | Strong (single ConsumerGroupDO) | Strong (single ConsumerGroupDO) |
| **Share group acquire/ack** | Strong (single ConsumerGroupDO) | Strong (single ConsumerGroupDO) |

## Implementation Outline

### Phase 1 Tasks

1. **Enable Smart Placement** (~1 hour)
   - Add placement config to `wrangler.toml` for PartitionDO and ConsumerGroupDO

2. **Build R2Reader** (~3 days)
   - `src/reader/r2-reader.ts`: Delta Lake log parser, Parquet file reader
   - Integrate with existing `hyparquet` dependency for Parquet reading
   - Add caching layer for transaction log entries
   - Unit tests for log parsing and message reconstruction

3. **Integrate R2Reader into Consumer Path** (~2 days)
   - Update `PartitionDO` `/read` to return R2 data for offsets below LWM
   - Alternatively, have the client SDK read from R2 directly when offset < LWM
   - Update `/metadata` to include R2 availability info

4. **Update Client SDK** (~1 day)
   - Add R2 read fallback logic in `consume-client.ts` and `query-client.ts`
   - Add `readConsistency` option to `KafkaLakeOptions`

### Phase 2 Tasks

5. **Build RegionalCacheDO** (~3 days)
   - New DO class with SQLite buffer for hot messages
   - Same read/stream/ws API as PartitionDO
   - Registration protocol with primary PartitionDO

6. **Build Push Notification** (~2 days)
   - Extend `PartitionDO.produce()` to push to registered caches
   - Implement via direct DO fetch or Cloudflare Queue
   - Handle backpressure and failure scenarios

7. **Build RegionalRouter** (~2 days)
   - Worker-level routing based on `request.cf.colo`
   - Fallback logic when regional cache is stale or unavailable
   - Lag monitoring and automatic failover to primary

8. **Configuration and Observability** (~1 day)
   - Add `multiRegion` config to `KafkaLakeOptions`
   - Metrics: replication lag, cache hit rate, fallback rate
   - Health endpoint for monitoring regional cache status

## Migration Path from Single-Region

### Step 1: Non-Breaking Smart Placement (Immediate)

- Add `placement = { mode = "smart" }` to `wrangler.toml`
- No client changes required
- Existing DOs will be considered for relocation on next significant traffic pattern change
- Zero risk: Smart Placement is an optimization hint, not a behavioral change

### Step 2: R2 Read Path (Backward Compatible)

- New `R2Reader` module is opt-in
- Existing consumers continue to work unchanged (all reads go through PartitionDO)
- New consumers can opt into R2 reads by setting `readConsistency: 'eventual'`
- The PartitionDO's `/metadata` endpoint gains a new optional field (`r2Available`) but existing clients ignore unknown fields

### Step 3: Regional Caches (Opt-In)

- Requires new `REGIONAL_CACHE` DO binding in `wrangler.toml`
- Existing deployments without the binding continue to work as before
- Regional routing is enabled per-topic via configuration
- Consumers without multi-region config route directly to the primary PartitionDO as today

### Rollback Plan

- **Smart Placement**: Remove from `wrangler.toml`; DOs stay where they are until natural relocation
- **R2 Read Path**: Set `readConsistency: 'strong'` to force all reads through PartitionDO
- **Regional Caches**: Remove `REGIONAL_CACHE` binding; router falls back to primary for all requests

## Open Questions

1. **R2 consistency model**: Cloudflare states R2 provides strong consistency for individual operations. Does listing objects in the Delta Lake `_delta_log/` directory guarantee that a newly written log file is visible? Need to verify with Cloudflare documentation or empirically test.

2. **Regional cache eviction**: How long should regional caches retain messages? Options include time-based (last N minutes), size-based (last M MB), or watermark-based (only data above the R2 low watermark).

3. **Consumer group coordination for multi-region**: Should we create regional `ConsumerGroupDO` replicas, or is Smart Placement sufficient for the coordinator? If consumer group members are spread across regions, the coordinator's placement becomes a bottleneck regardless.

4. **Cloudflare Queues availability**: Queues provide at-least-once delivery with ordering guarantees per queue. If available, they are preferable to direct DO-to-DO fetch for push notification (handles backpressure automatically). Need to confirm Queues can be used for intra-worker communication.

5. **Cost implications**: Each regional cache DO incurs storage costs for its SQLite buffer and per-request billing. For topics with many partitions and many target regions, the cost multiplier is `partitions x regions`. Need to evaluate whether the latency benefit justifies the cost for low-throughput topics.
