# KafkaLake Cloudflare Workers Deployment Guide

This guide covers deploying KafkaLake to Cloudflare Workers in production. KafkaLake uses three Durable Object classes (`PartitionDO`, `ConsumerGroupDO`, `WebhookDO`) and an R2 bucket for long-term Delta Lake storage.

## Prerequisites

- A Cloudflare account with Workers Paid plan (required for Durable Objects)
- Node.js 18+ and npm
- Wrangler CLI installed:

```bash
npm install -g wrangler
```

- Authenticate with Cloudflare:

```bash
wrangler login
```

## Project Setup

Install the package and its dependencies:

```bash
npm install @dotdo/kafkalake
```

KafkaLake depends on:

- `@dotdo/deltalake` -- Delta Lake format foundation (storage, Parquet, query, CDC)
- `hyparquet` / `hyparquet-writer` -- Pure JS Parquet read/write (via deltalake)

## wrangler.toml Configuration

Create a `wrangler.toml` at the root of your project. The following is a complete production configuration:

```toml
name = "kafkalake"
main = "src/index.ts"
compatibility_date = "2025-01-29"
compatibility_flags = ["nodejs_compat"]

# ─── R2 Bucket ────────────────────────────────────────────────────────────────
# Long-term storage for Delta Lake Parquet files.
# Messages are buffered in Durable Object SQLite, then flushed to R2.
[[r2_buckets]]
binding = "BUCKET"
bucket_name = "kafkalake-data"

# ─── Durable Object Bindings ──────────────────────────────────────────────────

# Partition DO: message buffering, WAL, offset management, flush to R2
[[durable_objects.bindings]]
name = "PARTITION"
class_name = "PartitionDO"

# Consumer Group DO: consumer coordination, offset tracking, share groups
[[durable_objects.bindings]]
name = "CONSUMER_GROUP"
class_name = "ConsumerGroupDO"

# Webhook DO: push-based message delivery to external endpoints
[[durable_objects.bindings]]
name = "WEBHOOK"
class_name = "WebhookDO"

# ─── Migrations ───────────────────────────────────────────────────────────────
# Durable Object migrations must be ordered and never removed.
# Each migration tag must be unique and monotonically increasing.

[[migrations]]
tag = "v1"
new_sqlite_classes = ["PartitionDO"]
new_classes = ["ConsumerGroupDO"]

[[migrations]]
tag = "v2"
new_classes = ["WebhookDO"]
```

### Migration Notes

- `PartitionDO` uses **SQLite-backed storage** (`new_sqlite_classes`) for its write-ahead log. This is critical -- it stores messages in SQLite tables with WAL mode for crash recovery before flushing to R2.
- `ConsumerGroupDO` and `WebhookDO` use the standard Durable Object key-value storage (`new_classes`).
- Migration tags (`v1`, `v2`) are permanent. Never remove or reorder existing migrations. Append new ones with incrementing tags.

## R2 Bucket Setup

Create the R2 bucket before deploying:

```bash
wrangler r2 bucket create kafkalake-data
```

To verify:

```bash
wrangler r2 bucket list
```

### R2 Storage Layout

KafkaLake stores data in Delta Lake format inside R2:

```
kafkalake-data/
  {topic}/
    _delta_log/
      00000000000000000000.json   # Transaction log (protocol + metaData + add actions)
      00000000000000000001.json
      ...
    _data/
      partition=0/
        0-999.parquet              # Messages offset 0-999
        1000-1999.parquet          # Messages offset 1000-1999
      partition=1/
        ...
```

Each Parquet file contains five columns:

| Column       | Type   | Description                  |
|------------- |--------|------------------------------|
| `_offset`    | INT64  | Auto-increment message offset|
| `_ts`        | INT64  | Nanosecond timestamp         |
| `_partition` | INT32  | Partition number             |
| `_key`       | STRING | Optional message key (JSON)  |
| `_value`     | STRING | Message payload (JSON)       |

## Environment Variables and Secrets

KafkaLake itself does not require secrets to function. However, if your Worker entry point implements authentication, you can store API keys as secrets:

```bash
# Set a secret for API key validation
wrangler secret put KAFKALAKE_API_KEY
```

For webhook HMAC signature verification, webhook secrets are stored per-subscription inside the WebhookDO's durable storage, not as environment variables.

### Optional Environment Variables

You can pass custom configuration through `vars` in wrangler.toml:

```toml
[vars]
LOG_LEVEL = "info"
MAX_PARTITIONS = "16"
```

## Durable Object Bindings Reference

### PARTITION (PartitionDO)

The core message storage primitive. One instance per topic-partition combination, keyed by `{topic}-{partition}`.

**Storage**: SQLite (WAL mode) for immediate durability, flushed to R2 as Parquet.

**Environment interface**:

```typescript
interface PartitionEnv {
  BUCKET?: R2Bucket           // R2 bucket for Parquet storage
  WEBHOOK?: DurableObjectNamespace  // Webhook DO for push delivery
  METRICS?: PartitionMetrics   // Optional metrics (passed programmatically)
  LOGGER?: Logger              // Optional structured logger
}
```

**HTTP endpoints**:

| Method | Path               | Description                    |
|--------|--------------------|--------------------------------|
| POST   | `/produce`         | Produce messages to partition  |
| GET    | `/read`            | Read messages by offset range  |
| GET    | `/metadata`        | Partition watermarks and stats |
| POST   | `/find`            | Query with MongoDB-style filter|
| POST   | `/flush`           | Force flush buffer to R2       |
| POST   | `/query`           | Execute SQL against messages   |
| GET    | `/stream`          | SSE real-time streaming        |
| GET    | `/ws`              | WebSocket upgrade              |
| POST   | `/webhooks/subscribe` | Register a webhook          |
| GET    | `/webhooks`        | List webhook subscriptions     |

### CONSUMER_GROUP (ConsumerGroupDO)

Consumer group coordination. One instance per group ID, keyed by `{groupId}`.

**Storage**: Durable Object key-value storage for offsets, membership, and share group state.

**Environment interface**:

```typescript
interface ConsumerGroupEnv {
  PARTITION: DurableObjectNamespace  // Required: partition DO namespace
}
```

**HTTP endpoints**:

| Method | Path                    | Description                        |
|--------|-------------------------|------------------------------------|
| POST   | `/join`                 | Join consumer group                |
| POST   | `/leave`                | Leave consumer group               |
| POST   | `/heartbeat`            | Member heartbeat                   |
| POST   | `/commit`               | Commit consumed offsets            |
| GET    | `/offsets`              | Fetch committed offsets            |
| POST   | `/set-partition-count`  | Set topic partition count          |
| GET    | `/assignments`          | Get partition assignments          |
| POST   | `/acquire`              | Acquire messages (share group)     |
| POST   | `/accept`               | Accept message (share group)       |
| POST   | `/release`              | Release message (share group)      |
| POST   | `/reject`               | Reject message to DLQ              |
| GET    | `/state`                | Debug: group state                 |

### WEBHOOK (WebhookDO)

Webhook subscription management. One instance per topic, keyed by `{topic}`.

**Storage**: Durable Object key-value storage for subscriptions and delivery state.

**Environment interface**:

```typescript
interface WebhookEnv {
  // No external bindings needed -- uses internal storage
}
```

**HTTP endpoints**:

| Method | Path                       | Description                  |
|--------|----------------------------|------------------------------|
| POST   | `/subscribe`               | Register webhook subscription|
| GET    | `/subscriptions`           | List all subscriptions       |
| GET    | `/subscriptions/:id`       | Get subscription details     |
| DELETE | `/subscriptions/:id`       | Remove subscription          |
| POST   | `/subscriptions/:id/pause` | Pause delivery               |
| POST   | `/subscriptions/:id/resume`| Resume delivery              |
| GET    | `/subscriptions/:id/stats` | Delivery statistics          |
| POST   | `/notify`                  | Receive new message events   |
| POST   | `/flush`                   | Flush pending batches        |

## Example Worker Entry Point

Create `src/index.ts` as your Worker entry point. This is the minimum viable deployment:

```typescript
import { PartitionDO, ConsumerGroupDO, WebhookDO } from '@dotdo/kafkalake'

// Re-export Durable Object classes so Cloudflare can instantiate them
export { PartitionDO, ConsumerGroupDO, WebhookDO }

// Define the environment bindings
interface Env {
  BUCKET: R2Bucket
  PARTITION: DurableObjectNamespace
  CONSUMER_GROUP: DurableObjectNamespace
  WEBHOOK: DurableObjectNamespace
  KAFKALAKE_API_KEY?: string
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url)

    // Optional: API key authentication
    if (env.KAFKALAKE_API_KEY) {
      const authHeader = request.headers.get('Authorization')
      if (authHeader !== `Bearer ${env.KAFKALAKE_API_KEY}`) {
        return new Response('Unauthorized', { status: 401 })
      }
    }

    // Route: POST /topics/{topic}/produce
    const produceMatch = url.pathname.match(/^\/topics\/([^/]+)\/produce$/)
    if (request.method === 'POST' && produceMatch) {
      const topic = decodeURIComponent(produceMatch[1]!)
      const body = await request.json() as {
        messages: Array<{ key?: string; value: unknown }>
        partition?: number
      }
      const partition = body.partition ?? 0
      const partitionKey = `${topic}-${partition}`
      const id = env.PARTITION.idFromName(partitionKey)
      const stub = env.PARTITION.get(id)

      return stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic,
            partition,
            messages: body.messages,
          }),
        })
      )
    }

    // Route: GET /topics/{topic}/read?startOffset=0&maxMessages=100
    const readMatch = url.pathname.match(/^\/topics\/([^/]+)\/read$/)
    if (request.method === 'GET' && readMatch) {
      const topic = decodeURIComponent(readMatch[1]!)
      const partition = parseInt(url.searchParams.get('partition') ?? '0', 10)
      const startOffset = url.searchParams.get('startOffset') ?? '0'
      const maxMessages = url.searchParams.get('maxMessages') ?? '100'
      const partitionKey = `${topic}-${partition}`
      const id = env.PARTITION.idFromName(partitionKey)
      const stub = env.PARTITION.get(id)

      return stub.fetch(
        new Request(
          `http://partition/read?startOffset=${startOffset}&maxMessages=${maxMessages}`
        )
      )
    }

    // Route: GET /topics/{topic}/metadata
    const metaMatch = url.pathname.match(/^\/topics\/([^/]+)\/metadata$/)
    if (request.method === 'GET' && metaMatch) {
      const topic = decodeURIComponent(metaMatch[1]!)
      const partition = parseInt(url.searchParams.get('partition') ?? '0', 10)
      const partitionKey = `${topic}-${partition}`
      const id = env.PARTITION.idFromName(partitionKey)
      const stub = env.PARTITION.get(id)

      return stub.fetch(new Request('http://partition/metadata'))
    }

    // Route: GET /topics/{topic}/stream?offset=0
    const streamMatch = url.pathname.match(/^\/topics\/([^/]+)\/stream$/)
    if (request.method === 'GET' && streamMatch) {
      const topic = decodeURIComponent(streamMatch[1]!)
      const partition = parseInt(url.searchParams.get('partition') ?? '0', 10)
      const offset = url.searchParams.get('offset') ?? '0'
      const partitionKey = `${topic}-${partition}`
      const id = env.PARTITION.idFromName(partitionKey)
      const stub = env.PARTITION.get(id)

      return stub.fetch(
        new Request(`http://partition/stream?offset=${offset}`)
      )
    }

    return new Response('Not Found', { status: 404 })
  },
}
```

### Using the KafkaLake Client SDK

If you prefer using the SDK from another Worker (or within the same Worker), you can initialize the client with Cloudflare bindings:

```typescript
import { createClient } from '@dotdo/kafkalake'

// Inside a Worker fetch handler:
const kafka = createClient({
  bindings: {
    BUCKET: env.BUCKET,
    PARTITION: env.PARTITION,
    CONSUMER_GROUP: env.CONSUMER_GROUP,
  },
})

// Produce
await kafka.produce('events', { action: 'click', userId: 'u123' })

// Find
for await (const msg of kafka.find('events', { action: 'click' })) {
  console.log(msg._value)
}

// Consumer group
const consumer = kafka.consumer({
  groupId: 'my-service',
  fromBeginning: true,
})
await consumer.subscribe({ topics: ['events'] })
await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    console.log(message._value)
  },
})
```

### Service Bindings (Worker-to-Worker)

For worker-to-worker communication without external HTTP, use Cloudflare Service Bindings:

```toml
# In the consuming worker's wrangler.toml
[[services]]
binding = "KAFKALAKE"
service = "kafkalake"
```

```typescript
import { createClient } from '@dotdo/kafkalake'

const kafka = createClient({
  endpoint: 'http://kafkalake',
  serviceFetcher: env.KAFKALAKE,
})
```

## Deploying

Deploy to Cloudflare:

```bash
wrangler deploy
```

On first deploy, Wrangler applies the Durable Object migrations automatically. Subsequent deploys with new migration tags will apply incrementally.

### Staging Environment

Use environments for staging:

```toml
[env.staging]
name = "kafkalake-staging"

[[env.staging.r2_buckets]]
binding = "BUCKET"
bucket_name = "kafkalake-data-staging"

[[env.staging.durable_objects.bindings]]
name = "PARTITION"
class_name = "PartitionDO"

[[env.staging.durable_objects.bindings]]
name = "CONSUMER_GROUP"
class_name = "ConsumerGroupDO"

[[env.staging.durable_objects.bindings]]
name = "WEBHOOK"
class_name = "WebhookDO"
```

Deploy to staging:

```bash
wrangler deploy --env staging
```

## Production Considerations

### Cloudflare Workers Limits

| Resource                        | Free Plan | Workers Paid   |
|---------------------------------|-----------|----------------|
| Requests per day                | 100,000   | Unlimited      |
| CPU time per request            | 10 ms     | 30 s           |
| Durable Object storage          | --        | 1 GB included  |
| Durable Object requests         | --        | 1M included    |
| R2 storage                      | 10 GB     | 10 GB included |
| R2 Class A operations (write)   | 1M/month  | 1M included    |
| R2 Class B operations (read)    | 10M/month | 10M included   |

Durable Objects require the **Workers Paid plan** ($5/month).

### Performance Characteristics

**PartitionDO** performance:

- Messages are immediately durable in SQLite WAL after `produce()` returns.
- Buffer flush to R2 occurs every 1,000 messages or every 1 second (configurable).
- Maximum buffer size is 1MB before forced flush.
- Each DO instance serializes all requests -- no concurrent access within a partition.
- SSE and WebSocket connections provide sub-second real-time delivery.

**ConsumerGroupDO** performance:

- Rebalancing uses cooperative sticky assignment to minimize partition movement.
- Heartbeat timeout defaults to 30 seconds (configurable).
- Share group acquisition timeout defaults to 30 seconds (configurable).

### Scaling

- **Horizontal scaling**: Each topic-partition gets its own Durable Object. Increase partition count for higher throughput:

```typescript
await kafka.createTopic('high-throughput-events', { partitions: 16 })
```

- **Partition naming**: Partition DOs are keyed as `{topic}-{partition}` (e.g., `events-0`, `events-1`). Cloudflare distributes DOs across its network automatically.
- **Consumer parallelism**: Each partition is consumed by at most one consumer in a group. Set partition count >= expected consumer count.

### Monitoring

KafkaLake emits structured metrics via the optional `METRICS` interface on PartitionDO:

| Metric Name                      | Type      | Description                     |
|----------------------------------|-----------|---------------------------------|
| `kafkalake.produce.count`        | counter   | Messages produced               |
| `kafkalake.produce.latency`      | timing    | Produce latency (ms)            |
| `kafkalake.produce.message_size` | histogram | Individual message size (bytes) |
| `kafkalake.produce.errors`       | counter   | Produce errors                  |
| `kafkalake.consume.count`        | counter   | Messages consumed               |
| `kafkalake.consume.latency`      | timing    | Consume latency (ms)            |
| `kafkalake.consume.errors`       | counter   | Consume errors                  |
| `kafkalake.flush.count`          | counter   | Flush operations                |
| `kafkalake.flush.latency`        | timing    | Flush latency (ms)              |
| `kafkalake.flush.bytes`          | histogram | Bytes written per flush         |
| `kafkalake.flush.errors`         | counter   | Flush errors                    |

To enable metrics, pass a `METRICS` implementation through the PartitionDO environment. All metrics include `topic` and `partition` tags.

For structured logging, configure a `Logger` implementation:

```typescript
import { consoleLogger } from '@dotdo/kafkalake'

const kafka = createClient({
  logger: consoleLogger,
  // ... other options
})
```

### Health Check Endpoint

Add a health check to your Worker:

```typescript
if (request.method === 'GET' && url.pathname === '/health') {
  return Response.json({ status: 'ok', version: '0.0.1' })
}
```

### Request Size Limits

KafkaLake enforces the following default limits (configurable via `DEFAULT_CONFIG`):

| Limit                  | Default  | Description                        |
|------------------------|----------|------------------------------------|
| Max message size       | 1 MB     | Single message payload             |
| Max batch size         | 10 MB    | Total batch payload                |
| Max request size       | 10 MB    | HTTP request body                  |
| Max batch count        | 10,000   | Messages per produce batch         |
| Buffer flush threshold | 1,000    | Messages before auto-flush to R2   |
| Buffer flush interval  | 1 second | Time before auto-flush to R2       |
| Max buffer bytes       | 1 MB     | Buffer size before forced flush    |

### Timeouts

Default per-operation timeouts (configurable via `KafkaLakeOptions.timeouts`):

| Operation | Default   |
|-----------|-----------|
| produce   | 10 seconds|
| consume   | 30 seconds|
| query     | 60 seconds|
| flush     | 120 seconds|
| connect   | 5 seconds |

### Cost Estimation

Rough cost estimates for Workers Paid plan:

- **Durable Objects**: $0.15 per million requests + $0.20/GB-month storage
- **R2**: $0.015/GB-month storage + $4.50 per million Class A (write) + $0.36 per million Class B (read)
- **Workers**: $0.30 per million requests (after first 10M/month included)

For a workload of 10M messages/day with 1KB average size:
- ~10M DO requests/day for produces
- ~10 flush operations/day per partition (R2 writes)
- ~300MB/day R2 storage growth (~9GB/month)

### Backups and Data Durability

- **SQLite WAL**: Messages are immediately durable in the Durable Object SQLite store. Cloudflare replicates DO storage across multiple data centers.
- **R2 Storage**: Flushed Parquet files are stored in R2 with 99.999999999% (11 nines) durability.
- **Delta Lake Transaction Log**: The `_delta_log/` directory contains the full history of data file additions. Standard Delta Lake tools can read the data directly from R2.

### Disaster Recovery

R2 data is stored in Delta Lake format and can be read by any Delta Lake-compatible tool (Apache Spark, DuckDB, polars, etc.):

```python
# Read KafkaLake data with DuckDB
import duckdb
duckdb.sql("SELECT * FROM delta_scan('r2://kafkalake-data/events/')")
```

## Complete wrangler.toml Reference

```toml
# ─── Worker Configuration ─────────────────────────────────────────────────────
name = "kafkalake"
main = "src/index.ts"
compatibility_date = "2025-01-29"
compatibility_flags = ["nodejs_compat"]

# ─── R2 Bucket ────────────────────────────────────────────────────────────────
[[r2_buckets]]
binding = "BUCKET"
bucket_name = "kafkalake-data"

# ─── Durable Objects ──────────────────────────────────────────────────────────
[[durable_objects.bindings]]
name = "PARTITION"
class_name = "PartitionDO"

[[durable_objects.bindings]]
name = "CONSUMER_GROUP"
class_name = "ConsumerGroupDO"

[[durable_objects.bindings]]
name = "WEBHOOK"
class_name = "WebhookDO"

# ─── Migrations ───────────────────────────────────────────────────────────────
[[migrations]]
tag = "v1"
new_sqlite_classes = ["PartitionDO"]
new_classes = ["ConsumerGroupDO"]

[[migrations]]
tag = "v2"
new_classes = ["WebhookDO"]

# ─── Optional: Custom Variables ───────────────────────────────────────────────
# [vars]
# LOG_LEVEL = "info"

# ─── Optional: Custom Domain ─────────────────────────────────────────────────
# [routes]
# pattern = "kafkalake.example.com/*"

# ─── Optional: Staging Environment ────────────────────────────────────────────
# [env.staging]
# name = "kafkalake-staging"
#
# [[env.staging.r2_buckets]]
# binding = "BUCKET"
# bucket_name = "kafkalake-data-staging"
#
# [[env.staging.durable_objects.bindings]]
# name = "PARTITION"
# class_name = "PartitionDO"
#
# [[env.staging.durable_objects.bindings]]
# name = "CONSUMER_GROUP"
# class_name = "ConsumerGroupDO"
#
# [[env.staging.durable_objects.bindings]]
# name = "WEBHOOK"
# class_name = "WebhookDO"
```

## Test Configuration

For local testing with `vitest-pool-workers`, use a separate `wrangler.test.toml`:

```toml
name = "kafkalake-test"
main = "src/index.ts"
compatibility_date = "2025-01-29"
compatibility_flags = ["nodejs_compat"]

[[r2_buckets]]
binding = "BUCKET"
bucket_name = "test-bucket"

[[durable_objects.bindings]]
name = "PARTITION"
class_name = "PartitionDO"

[[durable_objects.bindings]]
name = "CONSUMER_GROUP"
class_name = "ConsumerGroupDO"

[[durable_objects.bindings]]
name = "WEBHOOK"
class_name = "WebhookDO"

[[migrations]]
tag = "v1"
new_sqlite_classes = ["PartitionDO"]
new_classes = ["ConsumerGroupDO"]

[[migrations]]
tag = "v2"
new_classes = ["WebhookDO"]
```

Run tests:

```bash
npm test
```
