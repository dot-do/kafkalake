# KafkaLake Architecture Overview

Kafka reimagined for the lakehouse era. Zero-config local development,
production-ready on Cloudflare.

---

## Table of Contents

1. [System Overview](#system-overview)
2. [Deployment Modes](#deployment-modes)
3. [Local Mode](#local-mode)
4. [Cloud Mode](#cloud-mode)
5. [Three-Stage Durability Pipeline](#three-stage-durability-pipeline)
6. [Data Flow Diagrams](#data-flow-diagrams)
7. [Component Responsibilities](#component-responsibilities)
8. [Consistency Model and Guarantees](#consistency-model-and-guarantees)
9. [Consumer Groups and Share Groups](#consumer-groups-and-share-groups)
10. [Cloudflare Primitives Usage](#cloudflare-primitives-usage)
11. [Message Format](#message-format)
12. [Query System](#query-system)

---

## System Overview

KafkaLake is a distributed message streaming system that stores data in
Delta Lake format (Parquet files). It runs in two modes: a simple local mode
for development and a production cloud mode on Cloudflare's edge network.

```
+-----------------------------------------------------------------------+
|                         KafkaLake Client SDK                          |
|                                                                       |
|  produce()  consume()  find()  sql()  stream()  aggregate()           |
+-------+-------------------+-------------------+-----------------------+
        |                   |                   |
        v                   v                   v
+---------------+  +------------------+  +------------------+
|  Local Mode   |  |   Cloud Mode     |  |  Remote Mode     |
|               |  |  (DO Bindings)   |  |  (HTTP/SSE/WS)   |
| .kafkalake/   |  |                  |  |                  |
| {topic}.pqt   |  | PartitionDO      |  | REST API         |
| In-memory     |  | ConsumerGroupDO  |  | SSE Streaming    |
| DuckDB SQL    |  | WebhookDO        |  | WebSocket        |
+---------------+  +------------------+  +------------------+
```

The client SDK (`KafkaLakeClient`) provides a unified API that transparently
routes operations to the appropriate backend based on configuration:

- **No config** -- Local mode with Parquet files
- **`bindings`** -- Cloud mode with Cloudflare Durable Objects
- **`endpoint`** -- Remote mode via HTTP API

---

## Deployment Modes

### Mode Selection

```
KafkaLakeClient(options)
        |
        +-- options.bindings? -----> Cloud Mode (Durable Objects)
        |
        +-- options.endpoint? -----> Remote Mode (HTTP/SSE/WS)
        |
        +-- (neither) ------------> Local Mode (Parquet files)
```

### Local Mode

Zero-dependency, single-process operation. Ideal for development, testing,
and embedded analytics.

### Cloud Mode

Production deployment on Cloudflare Workers. Uses Durable Objects for
coordination and R2 for long-term storage.

### Remote Mode

Client connects to a deployed KafkaLake API over HTTP. Supports SSE
streaming and WebSocket for real-time consumption.

---

## Local Mode

Local mode stores all data as Parquet files on the local filesystem.
Each topic gets a single file in `.kafkalake/{topic}.parquet`.

### Storage Layout

```
.kafkalake/
  +-- events.parquet              # Topic: events
  +-- user-actions.parquet        # Topic: user-actions
  +-- logs.parquet                # Topic: logs
  +-- _metadata/
       +-- consumer-groups/
            +-- my-service.json   # Consumer group offset state
```

### Architecture

```
+------------------------------------------------------------------+
|                        LocalKafkaLake                             |
|                                                                   |
|  +--------------------+   +--------------------+                  |
|  | Offset Counters    |   | Produce Mutex      |                  |
|  | (per topic)        |   | (per topic lock)   |                  |
|  +--------------------+   +--------------------+                  |
|                                                                   |
|  +------------------------------------------------------------+  |
|  |                     LocalStorage                            |  |
|  |                                                             |  |
|  |  +------------------+  +------------------+                 |  |
|  |  | Message Cache    |  | Metadata Cache   |                 |  |
|  |  | Map<topic,       |  | Map<topic,       |                 |  |
|  |  |   messages[]>    |  |   {lwm, hwm}>    |                 |  |
|  |  +------------------+  +------------------+                 |  |
|  |                                                             |  |
|  |  +------------------+  +------------------+                 |  |
|  |  | Consumer Group   |  | Claimed Offsets  |                 |  |
|  |  | Cache            |  | (coordination)   |                 |  |
|  |  +------------------+  +------------------+                 |  |
|  |                                                             |  |
|  |  +--------------------------------------------------+      |  |
|  |  | ParquetTopicStorage (lazy, Node.js only)          |      |  |
|  |  | - append() / appendBatch()                        |      |  |
|  |  | - read() / findWithFilter()                       |      |  |
|  |  | - Predicate pushdown via hyparquet                |      |  |
|  |  +--------------------------------------------------+      |  |
|  +------------------------------------------------------------+  |
+------------------------------------------------------------------+
```

### Key Characteristics

- **Single partition per topic** (partition 0).
- **In-memory cache** for fast reads; persisted to Parquet on write.
- **Predicate pushdown**: when Parquet storage is available, filters on
  system fields (`_offset`, `_ts`) skip entire row groups using column
  statistics.
- **DuckDB SQL**: local SQL queries create temporary DuckDB databases,
  register topic Parquet files as views, and extract JSON value fields
  with proper type casting.
- **Auto-escalation**: files exceeding 100MB trigger partitioned mode
  (configurable via `DEFAULT_CONFIG.local.maxSimpleFileSizeBytes`).
- **Consumer group coordination**: uses mutex-based atomic fetch to
  prevent duplicate reads across concurrent consumers.
- **Singleton storage**: `LocalStorage.getInstance()` returns a shared
  instance per base path, ensuring consistency across client instances.

### Consumer Group State (Local)

Consumer offsets are stored as JSON files with BigInt serialization:

```json
{
  "groupId": "my-service",
  "offsets": {
    "events": { "0": "42" }
  },
  "updatedAt": 1704067200000
}
```

---

## Cloud Mode

Production architecture built on Cloudflare's global edge network.
Each component is a Durable Object (DO) with single-writer semantics.

### High-Level Architecture

```
                    Cloudflare Workers (Edge)
+---------------------------------------------------------------+
|                                                                 |
|  +-------------------+     +-------------------+                |
|  | Worker (Router)   |     | Worker (Router)   |                |
|  | - Auth/Routing    |     | - Auth/Routing    |                |
|  +--------+----------+     +--------+----------+                |
|           |                         |                           |
|           v                         v                           |
|  +---------------------------------------------+               |
|  |           PartitionDO Instances              |               |
|  |                                              |               |
|  |  +-------------+  +-------------+            |               |
|  |  | events-0    |  | events-1    |  ...       |               |
|  |  | (Partition 0)|  | (Partition 1)|           |               |
|  |  +------+------+  +------+------+            |               |
|  |         |                |                    |               |
|  +---------|----------------|--------------------+               |
|            |                |                                    |
|            v                v                                    |
|  +---------------------------------------------+               |
|  |                R2 Bucket                      |               |
|  |                                               |               |
|  |  events/                                      |               |
|  |    _delta_log/                                |               |
|  |      00000000000000000000.json                |               |
|  |      00000000000000000001.json                |               |
|  |    _data/                                     |               |
|  |      partition=0/                             |               |
|  |        0-999.parquet                          |               |
|  |        1000-1999.parquet                      |               |
|  |      partition=1/                             |               |
|  |        0-499.parquet                          |               |
|  +-----------------------------------------------+               |
|                                                                  |
|  +---------------------------------------------+                |
|  |       ConsumerGroupDO Instances              |                |
|  |                                              |                |
|  |  +------------------+  +------------------+  |                |
|  |  | my-service       |  | analytics-group  |  |                |
|  |  | (Consumer Group) |  | (Consumer Group) |  |                |
|  |  +------------------+  +------------------+  |                |
|  +----------------------------------------------+                |
|                                                                  |
|  +---------------------------------------------+                |
|  |           WebhookDO Instances                |                |
|  |                                              |                |
|  |  +------------------+                        |                |
|  |  | events           |                        |                |
|  |  | (per topic)      |                        |                |
|  |  +------------------+                        |                |
|  +----------------------------------------------+                |
+------------------------------------------------------------------+
```

### Durable Object Naming

Each DO instance is identified by a deterministic name:

| DO Type          | Name Pattern           | Cardinality          |
|------------------|------------------------|----------------------|
| PartitionDO      | `{topic}-{partition}`  | One per partition    |
| ConsumerGroupDO  | `{groupId}`            | One per group        |
| WebhookDO        | `{topic}`              | One per topic        |

### R2 Storage Layout (Delta Lake)

```
{topic}/
  _delta_log/
    00000000000000000000.json    # Transaction 0 (protocol + metaData + add)
    00000000000000000001.json    # Transaction 1 (add)
    ...
  _data/
    partition={n}/
      {startOffset}-{endOffset}.parquet
      ...
```

Each transaction log entry contains newline-delimited JSON actions:

- **protocol** (first transaction only): Reader/writer version requirements
- **metaData** (first transaction only): Schema definition and table config
- **add**: Records a new Parquet data file addition

---

## Three-Stage Durability Pipeline

The durability pipeline ensures data safety through three increasingly
durable stages. This design optimizes for both write latency and
crash recovery.

### Pipeline Overview

```
  Producer
     |
     v
+----------+    threshold    +-----------+    threshold    +-----------+
|  Stage 1 |  ------------->  |  Stage 2  |  ------------->  |  Stage 3  |
|  Buffer   |   count/size/   |   WAL     |   count/size/   |    R2     |
| (Memory)  |   time          | (SQLite/  |   time          | (Object   |
|           |                 |  DO KV)   |                 |  Storage) |
+-----------+                 +-----------+                 +-----------+
   ~0 ms                      ~1-5 ms                       ~50-200 ms
   latency                    latency                       latency

   Volatile                   Crash-safe                    Permanent
   (lost on crash)            (survives restart)            (Delta Lake)
```

### Stage 1: In-Memory Buffer

- Messages are appended to an in-memory array with auto-assigned offsets.
- Nanosecond-precision timestamps are assigned at produce time.
- Near-zero latency for the producer.
- Volatile -- data is lost if the process crashes before WAL write.

**Flush triggers** (buffer to WAL):
- Message count >= `bufferMaxMessages` (default: 1000)
- Buffer bytes >= `bufferMaxBytes` (default: 1MB)
- Time interval >= `bufferFlushIntervalMs` (default: 1000ms)

### Stage 2: WAL (Write-Ahead Log)

Two WAL implementations exist depending on the deployment target:

**PartitionDO (SQLite WAL)**:
- Messages are written to a SQLite `messages` table inside the DO.
- Cloudflare DOs use SQLite WAL mode by default for durability.
- Offsets and timestamps stored as TEXT to preserve BigInt precision.
- Atomic batch inserts via `transactionSync()`.
- Survives DO restarts -- data is not lost.

**BufferWALR2Pipeline (DO Storage KV)**:
- Messages are serialized to DO Storage key-value pairs as WAL segments.
- Each segment stores a batch of messages with offset range metadata.
- Segment metadata is tracked in a `wal:segments` key.
- Supports recovery of pending segments on restart.

**Flush triggers** (WAL to R2):
- Segment count >= `walMaxSegments` (default: 10)
- WAL bytes >= `walMaxBytes` (default: 10MB)
- Time interval >= `r2FlushIntervalMs` (default: 5000ms)
- Alarm-based scheduling (100ms after threshold detection)

### Stage 3: R2 (Object Storage)

- WAL contents are serialized to Parquet format using `hyparquet-writer`.
- Parquet files are uploaded to R2 with Delta Lake conventions.
- A Delta Lake transaction log entry is written for each flush.
- After successful R2 upload, WAL is truncated.
- Watermarks are updated atomically in a single SQLite transaction.

**Parquet file schema**:

| Column      | Type   | Description                  |
|-------------|--------|------------------------------|
| `_offset`   | INT64  | Message offset               |
| `_ts`       | INT64  | Nanosecond timestamp         |
| `_partition` | INT32 | Partition number             |
| `_key`      | STRING | Optional message key (JSON)  |
| `_value`    | STRING | Message value (JSON)         |

**Parquet metadata** (key-value):
- `kafkalake.format.version`: Format version (currently "1")
- `kafkalake.first_offset`: First offset in the file
- `kafkalake.last_offset`: Last offset in the file
- `kafkalake.message_count`: Number of messages

### Crash Recovery

```
DO Restart
    |
    v
+---------------------+
| Load partition_meta  |  <-- Restores topic, partition, watermarks,
| from SQLite          |      transaction version
+----------+----------+
           |
           v
+---------------------+
| Check messages table |  <-- Any messages here survived the crash
| for pending data     |      (SQLite WAL guarantees)
+----------+----------+
           |
           v
+---------------------+
| Resume from HWM     |  <-- Next offset = max(messages.offset) + 1
| or persisted HWM     |      or persisted highWatermark
+---------------------+
```

For the Buffer-WAL-R2 pipeline, recovery additionally:
1. Cleans up incomplete R2 uploads (`.pending` files)
2. Loads WAL segments from DO Storage
3. Validates segment integrity
4. Sets the buffer's next offset to `lastRecoveredOffset + 1`

### Backpressure

The pipeline implements backpressure when pending data (buffer + WAL)
exceeds `maxPendingBytes` (default: 100MB). Producers are paused via
promise-based blocking until an R2 flush completes and releases capacity.

A warning threshold at 80% of `maxPendingBytes` signals impending
backpressure through the `pendingFlush` metric.

---

## Data Flow Diagrams

### Produce Flow (Cloud Mode)

```
Client                  Worker              PartitionDO           R2
  |                       |                      |                 |
  |  POST /produce        |                      |                 |
  |  {topic, messages}    |                      |                 |
  |---------------------->|                      |                 |
  |                       |  idFromName(         |                 |
  |                       |    topic-partition)   |                 |
  |                       |--------------------->|                 |
  |                       |                      |                 |
  |                       |  POST /produce       |                 |
  |                       |  {topic, partition,   |                 |
  |                       |   messages}           |                 |
  |                       |--------------------->|                 |
  |                       |                      |                 |
  |                       |                      | 1. Validate      |
  |                       |                      | 2. Serialize     |
  |                       |                      | 3. transactionSync {
  |                       |                      |   getHighWatermark()
  |                       |                      |   INSERT INTO messages
  |                       |                      | }                |
  |                       |                      |                 |
  |                       |                      | 4. maybeScheduleFlush()
  |                       |                      |    -> setAlarm() |
  |                       |                      |                 |
  |                       |                      | 5. notifySubscribers()
  |                       |                      |    -> SSE push   |
  |                       |                      |    -> WS push    |
  |                       |                      |    -> WebhookDO  |
  |                       |                      |                 |
  |                       |  { offsets: [0n] }   |                 |
  |                       |<---------------------|                 |
  |  { offsets: [0n] }    |                      |                 |
  |<----------------------|                      |                 |
  |                       |                      |                 |
  |                       |   [alarm fires]      |                 |
  |                       |                      | flush():         |
  |                       |                      | 1. Read all msgs |
  |                       |                      | 2. To Parquet    |
  |                       |                      |---------------->|
  |                       |                      | 3. PUT parquet   |
  |                       |                      |                 |
  |                       |                      | 4. Write delta   |
  |                       |                      |    log entry     |
  |                       |                      |---------------->|
  |                       |                      |                 |
  |                       |                      | 5. transactionSync {
  |                       |                      |   Update HWM/LWM
  |                       |                      |   DELETE messages
  |                       |                      | }                |
```

### Consume Flow (Cloud Mode)

```
Client                  Worker              PartitionDO
  |                       |                      |
  |  GET /read            |                      |
  |  ?startOffset=0       |                      |
  |  &maxMessages=100     |                      |
  |---------------------->|                      |
  |                       |  idFromName(         |
  |                       |    topic-partition)   |
  |                       |--------------------->|
  |                       |                      |
  |                       |  GET /read?...       |
  |                       |--------------------->|
  |                       |                      |
  |                       |                      | SELECT ... FROM messages
  |                       |                      | WHERE offset >= ?
  |                       |                      | ORDER BY offset
  |                       |                      | LIMIT ?
  |                       |                      |
  |                       |  { messages: [...] } |
  |                       |<---------------------|
  |  { messages: [...] }  |                      |
  |<----------------------|                      |
```

### Real-Time Streaming (SSE)

```
Client                              PartitionDO
  |                                      |
  |  GET /stream?offset=0                |
  |------------------------------------->|
  |                                      |
  |  Content-Type: text/event-stream     |
  |<-------------------------------------|
  |                                      |
  |  event: connected                    |
  |  data: {subscriberId, offset}        |
  |<-------------------------------------|
  |                                      |
  |  [existing messages from offset]     |
  |  data: {_offset:0, _value: {...}}    |
  |  data: {_offset:1, _value: {...}}    |
  |<-------------------------------------|
  |                                      |
  |        ... (connection held open)    |
  |                                      |
  |  [new message produced]              |
  |  data: {_offset:2, _value: {...}}    |
  |<-------------------------------------|
  |                                      |
```

### Query Flow (find)

```
Client                  Worker              PartitionDO(s)
  |                       |                      |
  |  POST /find           |                      |
  |  {filter, options}    |                      |
  |---------------------->|                      |
  |                       |                      |
  |                       |  For each partition: |
  |                       |  POST /find          |
  |                       |  {filter, options}   |
  |                       |--------------------->|
  |                       |                      |
  |                       |                      | SELECT * FROM messages
  |                       |                      | [apply filter in-memory]
  |                       |                      |
  |                       |  { messages: [...] } |
  |                       |<---------------------|
  |                       |                      |
  |  yield* messages      |  (from all partitions)
  |<----------------------|                      |
```

---

## Component Responsibilities

### KafkaLakeClient (`src/client/index.ts`)

The unified SDK entry point. Handles:

- **Mode selection**: Routes to local, cloud, or remote backends
- **Topic management**: `createTopic()`, `getPartitionCount()`
- **Partitioning**: Key-based hashing and round-robin distribution
- **Produce**: Single and batch message production
- **Query**: `find()`, `findOne()`, `count()`, `sql()`, `aggregate()`
- **Consume**: Consumer groups, share groups, async iterators
- **Streaming**: SSE and polling-based `tail()` and `stream()`
- **Pattern matching**: `findByPattern()`, `subscribePattern()`

### PartitionDO (`src/partition/index.ts`)

The core message storage Durable Object. One instance per topic-partition.

- **Message storage**: SQLite-backed with WAL mode
- **Offset management**: Auto-incrementing high/low watermarks
- **Produce**: Atomic batch inserts via `transactionSync()`
- **Read**: Sequential message consumption by offset range
- **Find**: Filter-based message queries (in-memory filtering)
- **SQL**: Query rewriting from topic names to messages table
- **Flush**: Periodic archival to R2 as Parquet/Delta Lake
- **Real-time**: SSE streaming and WebSocket push
- **Webhooks**: Notification to WebhookDO on new messages
- **Metrics**: Instrumented produce, consume, and flush operations

### ConsumerGroupDO (`src/consumer/index.ts`)

Consumer group coordination Durable Object. One instance per group.

- **Membership**: Join/leave with generation tracking
- **Rebalancing**: Cooperative sticky partition assignment
- **Offset tracking**: Per topic-partition committed offsets
- **Heartbeat**: Member liveness detection with configurable timeout
- **Share groups**: KIP-932 style acquire/accept/release/reject
- **Timeout enforcement**: DO alarm-based acquisition timeout

### WebhookDO (`src/webhook/webhook-do.ts`)

Push-based message delivery. One instance per topic.

- **Subscription CRUD**: Register, unregister, list, pause, resume
- **Message filtering**: Per-subscription filter matching
- **Batching**: Configurable batch size and timeout
- **Delivery**: HTTP POST with retry and exponential backoff
- **Statistics**: Per-subscription delivery metrics

### LocalKafkaLake (`src/local/index.ts`)

Local development backend. No external dependencies required.

- **Parquet persistence**: Via ParquetTopicStorage (Node.js only)
- **In-memory fallback**: Works in non-Node environments
- **Consumer groups**: File-based offset persistence
- **SQL queries**: DuckDB integration with JSON value extraction
- **Aggregation**: MongoDB-style pipeline execution
- **Concurrent safety**: Mutex-based atomic group fetch

### Buffer-WAL-R2 Pipeline (`src/partition/buffer-wal-r2.ts`)

Three-stage durability pipeline (standalone implementation).

- **BufferManager**: In-memory message accumulation with size tracking
- **WALManager**: Segment creation, persistence, and cleanup
- **R2Flusher**: Atomic commit protocol with commit markers
- **TimerCoordinator**: Periodic buffer and R2 flush scheduling
- **Backpressure**: Promise-based producer blocking when capacity exceeded

### Share Group (`src/share/index.ts`)

Local share group implementation for development.

- **ShareGroupCoordinator**: Server-side message state management
- **ShareGroupClient**: Client-side acquire/accept/release/reject
- **State machine**: available -> acquired -> accepted/released/rejected
- **Timeout detection**: Automatic release of stale acquisitions
- **DLQ routing**: Auto-reject after max delivery attempts (5)

---

## Consistency Model and Guarantees

### Write Guarantees

| Property                | Guarantee                                        |
|-------------------------|--------------------------------------------------|
| **Offset ordering**     | Monotonically increasing within a partition       |
| **Atomic batch**        | All messages in a batch succeed or fail together  |
| **Durability (DO)**     | Immediate via SQLite WAL mode                     |
| **Durability (R2)**     | Eventual via periodic flush (1-5 seconds)         |
| **Single writer**       | DO serializes all requests (no concurrent access) |

### Read Guarantees

| Property                | Guarantee                                        |
|-------------------------|--------------------------------------------------|
| **Read-your-writes**    | Yes, within same partition DO                     |
| **Offset monotonicity** | Messages are always returned in offset order      |
| **At-least-once**       | Consumer groups track committed offsets            |
| **Exactly-once**        | Not guaranteed (idempotent consumers recommended) |

### Consumer Group Guarantees

| Property                | Guarantee                                        |
|-------------------------|--------------------------------------------------|
| **Exclusive partition** | Each partition assigned to exactly one member     |
| **Rebalance safety**    | Cooperative sticky minimizes partition movement   |
| **Offset persistence**  | Committed offsets survive group restarts           |
| **Session timeout**     | Stale members removed after heartbeat timeout     |

### Share Group Guarantees

| Property                | Guarantee                                        |
|-------------------------|--------------------------------------------------|
| **At-least-once**       | Released messages are redelivered                 |
| **Exclusive lock**      | Each acquired message locked to one consumer      |
| **Timeout safety**      | Stale acquisitions auto-released                  |
| **DLQ routing**         | Max 5 delivery attempts before rejection          |
| **Member validation**   | Only the acquiring member can ack/nack            |

### Flush Safety

The flush operation is designed to be crash-safe:

1. Messages remain in SQLite until R2 upload completes.
2. Watermarks are updated atomically before message deletion.
3. If flush fails, messages are still in SQLite for retry.
4. Delta Lake transaction log provides a consistent view of R2 data.

```
Safe flush sequence:

  [Messages in SQLite]
       |
       v
  [Write Parquet to R2]  <-- If crash here: messages still in SQLite
       |
       v
  [Write Delta Log]      <-- If crash here: orphaned parquet (harmless)
       |
       v
  [transactionSync:       <-- Atomic: all-or-nothing
    Update HWM + LWM
    DELETE messages]
       |
       v
  [Done]                  <-- Messages now in R2, removed from SQLite
```

---

## Consumer Groups and Share Groups

### Consumer Groups (Traditional)

Kafka-style consumer groups with exclusive partition assignment.

```
Consumer Group: "my-service" (generation 3)
+--------------------------------------------------+
|                                                    |
|  Member A          Member B          Member C      |
|  +------------+    +------------+    +----------+  |
|  | events-0   |    | events-1   |    | events-2 |  |
|  | events-3   |    | events-4   |    | events-5 |  |
|  +------------+    +------------+    +----------+  |
|                                                    |
|  Committed Offsets:                                |
|    events-0: 1042                                  |
|    events-1: 998                                   |
|    events-2: 1100                                  |
|    ...                                             |
+--------------------------------------------------+
```

**Rebalance algorithm**: Cooperative Sticky Assignor
- Minimizes partition movement during rebalancing
- Members keep their existing assignments when possible
- New partitions are distributed to least-loaded members

### Share Groups (KIP-932 Style)

Queue-like consumption with per-message acknowledgment.

```
Share Group: "worker-pool"
+-----------------------------------------------------+
|                                                       |
|  Worker A         Worker B         Worker C           |
|  acquire(5) -->   acquire(5) -->   acquire(5) -->     |
|                                                       |
|  Message State Machine:                               |
|                                                       |
|  available ---> acquired --+--> accepted (committed)  |
|      ^                     |                          |
|      |                     +--> released (retry)      |
|      +-------------------------/                      |
|                            |                          |
|                            +--> rejected (DLQ)        |
|                                                       |
|  In-Flight Tracking:                                  |
|    acq-A-msg-0: Worker A, acquired 2s ago             |
|    acq-A-msg-1: Worker A, acquired 2s ago             |
|    acq-B-msg-2: Worker B, acquired 1s ago             |
|    ...                                                |
|                                                       |
|  Timeout: 30s (auto-release to 'released')            |
|  Max attempts: 5 (auto-reject to DLQ)                 |
+-------------------------------------------------------+
```

---

## Cloudflare Primitives Usage

### Durable Objects (DOs)

| Primitive                     | Usage in KafkaLake                                |
|-------------------------------|---------------------------------------------------|
| **Single-writer semantics**   | Guarantees ordered message append within partition |
| **SQLite storage**            | Messages table with WAL mode for durability        |
| **`blockConcurrencyWhile`**   | Database initialization before first request       |
| **`transactionSync`**         | Atomic batch inserts and flush operations           |
| **`storage.setAlarm`**        | Scheduled flush to R2 and timeout enforcement       |
| **`acceptWebSocket`**         | WebSocket hibernation for long-lived connections   |
| **`storage.get/put/delete`**  | Consumer group state and WAL segment persistence   |

### R2 (Object Storage)

| Primitive         | Usage in KafkaLake                                     |
|-------------------|--------------------------------------------------------|
| **`put`**         | Upload Parquet data files and Delta Lake log entries    |
| **`get`**         | Read archived messages (future: query from R2)         |
| **`list`**        | Discover data files and clean up incomplete uploads     |
| **`delete`**      | Remove incomplete `.pending` uploads during recovery    |

### Workers (Edge Compute)

| Primitive           | Usage in KafkaLake                                    |
|---------------------|-------------------------------------------------------|
| **HTTP routing**    | Route API requests to appropriate DOs                  |
| **Auth middleware**  | API key validation via `Authorization` header         |
| **Service bindings** | Direct DO access without network hop                  |

### API Version Negotiation

All requests include `X-KafkaLake-Version` header for forward compatibility.
The server validates the version and returns it in responses. Missing
versions are treated as v1 for backward compatibility.

---

## Message Format

### KafkaLakeMessage

Every message in the system conforms to this shape:

```typescript
interface KafkaLakeMessage<T> {
  _offset: bigint       // Auto-incrementing within partition
  _ts: bigint           // Nanosecond Unix timestamp
  _partition: number    // Partition ID (0-indexed)
  _key?: Variant        // Optional routing/grouping key
  _value: T             // Message payload (Variant encoded)
  _headers?: Record<string, string>  // Optional metadata headers
}
```

### Offset Semantics

- **High Watermark (HWM)**: Next offset to be assigned (exclusive upper bound)
- **Low Watermark (LWM)**: Earliest offset still in buffer (advances after flush)
- Offsets are stored as TEXT in SQLite to preserve BigInt precision
- Offsets are stored as INT64 in Parquet files

### Timestamp Precision

Timestamps use nanosecond precision (`BigInt(Date.now()) * 1_000_000n`).
Within a batch, each message gets an incrementing timestamp to ensure
uniqueness: `baseTimestamp + BigInt(index)`.

---

## Query System

KafkaLake supports multiple query interfaces that share the same
predicate pushdown infrastructure.

### MongoDB-Style Queries

```typescript
// find() with filter
kafka.find('events', { action: 'click', count: { $gt: 5 } })

// Aggregation pipeline
kafka.aggregate('events', [
  { $match: { type: 'purchase' } },
  { $group: { _id: '$userId', total: { $sum: '$amount' } } },
  { $sort: { total: -1 } },
  { $limit: 10 }
])
```

### SQL Queries

**Local mode** (DuckDB):
```typescript
kafka.sql('SELECT action, COUNT(*) FROM events GROUP BY action')
```
Topics are registered as DuckDB views with JSON value extraction.

**Cloud mode** (SQLite):
```typescript
kafka.sql('SELECT action, count FROM events WHERE action = \'click\'')
```
Queries are rewritten: `FROM events` becomes `FROM messages` with
`json_extract(value, '$.field')` for value fields.

### MongoLake Pattern Alignment

KafkaLake and MongoLake share identical query syntax through
`@dotdo/deltalake`:

```typescript
// KafkaLake
kafka.find('events', { action: 'click' })

// MongoLake
db.collection('users').find({ active: true })
```

Both use the same predicate pushdown engine via `@dotdo/deltalake/query`.
