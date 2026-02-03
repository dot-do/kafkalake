# Migration Guide: KafkaJS to KafkaLake

This guide covers migrating from [KafkaJS](https://kafka.js.org/) to [@dotdo/kafkalake](https://github.com/dotdo/kafkalake). It includes API mappings, code examples, unsupported features, and a compatibility wrapper for gradual migration.

## Table of Contents

- [Quick Start](#quick-start)
- [Architecture Differences](#architecture-differences)
- [API Mapping Reference](#api-mapping-reference)
- [Migration Examples](#migration-examples)
  - [Producer](#producer)
  - [Consumer](#consumer)
  - [Querying Messages](#querying-messages)
  - [Admin Operations](#admin-operations)
- [Configuration Differences](#configuration-differences)
- [Using the KafkaJS Compatibility Wrapper](#using-the-kafkajs-compatibility-wrapper)
- [Unsupported Features](#unsupported-features)
- [Common Gotchas and Workarounds](#common-gotchas-and-workarounds)

---

## Quick Start

### Installation

```bash
# Remove KafkaJS
npm uninstall kafkajs

# Install KafkaLake
npm install @dotdo/kafkalake
```

### Minimal Migration (Drop-in Wrapper)

If you want to get running immediately with minimal changes, use the KafkaJS compatibility wrapper:

```typescript
// Before
import { Kafka } from 'kafkajs'

// After (one-line change)
import { Kafka } from '@dotdo/kafkalake/kafkajs'
```

Your existing KafkaJS code will work with minor caveats (see [Compatibility Wrapper](#using-the-kafkajs-compatibility-wrapper) section below).

### Full Migration (Recommended)

For new projects or full rewrites, use the native KafkaLake API:

```typescript
import { kafka } from '@dotdo/kafkalake'

// Produce
await kafka.produce('events', { action: 'click', userId: 'user-123' })

// Consume
for await (const msg of kafka.consume('events', { groupId: 'my-group' })) {
  console.log(msg._value)
}

// Query (not possible in KafkaJS!)
for await (const msg of kafka.find('events', { action: 'click' })) {
  console.log(msg._value)
}
```

---

## Architecture Differences

| Aspect | KafkaJS | KafkaLake |
|--------|---------|-----------|
| **Backend** | Connects to Apache Kafka brokers | Local parquet files or Cloudflare (R2 + Durable Objects) |
| **Storage Format** | Kafka log segments | Delta Lake (Parquet) |
| **Connection** | Requires broker addresses, explicit connect/disconnect | Zero-config local; API key for cloud |
| **Querying** | Consume-only (sequential reads) | `find()`, `findOne()`, `count()`, `sql()`, `aggregate()` |
| **Topics** | Must be pre-created or auto-created by broker | Auto-created on first produce |
| **Serialization** | You manage serializers/deserializers | Automatic via Parquet Variant encoding |
| **Compression** | Per-message (gzip, snappy, lz4, zstd) | Handled by Parquet storage layer |
| **Message Format** | `key: Buffer, value: Buffer, headers` | `_key: string, _value: T (typed), _headers` |

---

## API Mapping Reference

### Client Initialization

| KafkaJS | KafkaLake | Notes |
|---------|-----------|-------|
| `new Kafka({ brokers: [...] })` | `createClient()` or `import { kafka }` | No broker config needed locally |
| `new Kafka({ clientId, brokers, ssl, sasl })` | `createClient({ endpoint, apiKey })` | For cloud mode |
| `kafka.producer()` | Direct: `client.produce()` | No separate producer object |
| `kafka.consumer({ groupId })` | Direct: `client.consumeStream()` | Or `kafka.consume()` |
| `kafka.admin()` | `client.createTopic()` / `client.listTopics()` | Limited admin surface |

### Producer Methods

| KafkaJS | KafkaLake | Notes |
|---------|-----------|-------|
| `producer.connect()` | (not needed) | No connection lifecycle |
| `producer.disconnect()` | (not needed) | No connection lifecycle |
| `producer.send({ topic, messages })` | `client.produce(topic, value, key)` | Single message |
| `producer.send({ topic, messages: [...] })` | `client.produceMany(topic, messages)` | Batch produce |
| `producer.sendBatch({ topicMessages })` | Multiple `produceMany()` calls | No multi-topic batch |
| `producer.transaction()` | (not supported) | See [Unsupported Features](#unsupported-features) |

### Consumer Methods

| KafkaJS | KafkaLake | Notes |
|---------|-----------|-------|
| `consumer.connect()` | (not needed) | No connection lifecycle |
| `consumer.subscribe({ topic })` | Part of `consumeStream()` options | Inline with consumption |
| `consumer.run({ eachMessage })` | `for await (const msg of consumeStream())` | Async iterator pattern |
| `consumer.run({ eachBatch })` | Collect from async iterator | Manual batching |
| `consumer.disconnect()` | `break` from the for-await loop | Stop iteration |
| `consumer.seek({ topic, partition, offset })` | `stream({ offset })` | Via stream options |
| `consumer.pause(topicPartitions)` | (limited support) | See gotchas |
| `consumer.resume(topicPartitions)` | (limited support) | See gotchas |

### Message Format

| KafkaJS Field | KafkaLake Field | Type Change |
|---------------|-----------------|-------------|
| `message.key` | `msg._key` | `Buffer` -> `string \| number \| Uint8Array` |
| `message.value` | `msg._value` | `Buffer` -> `T` (typed, auto-deserialized) |
| `message.headers` | `msg._headers` | `Record<string, Buffer>` -> `Record<string, string>` |
| `message.offset` | `msg._offset` | `string` -> `bigint` |
| `message.timestamp` | `msg._ts` | `string` (ms) -> `bigint` (nanoseconds) |
| `message.partition` | `msg._partition` | `number` -> `number` (same) |

---

## Migration Examples

### Producer

**Before (KafkaJS):**

```typescript
import { Kafka } from 'kafkajs'

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['localhost:9092'],
})

const producer = kafka.producer()
await producer.connect()

// Single message
await producer.send({
  topic: 'events',
  messages: [
    {
      key: 'user-123',
      value: JSON.stringify({ action: 'click', elementId: 'btn-submit' }),
      headers: { 'correlation-id': Buffer.from('abc-123') },
    },
  ],
})

// Batch produce
await producer.send({
  topic: 'events',
  messages: [
    { key: 'user-1', value: JSON.stringify({ action: 'click' }) },
    { key: 'user-2', value: JSON.stringify({ action: 'view' }) },
    { key: 'user-3', value: JSON.stringify({ action: 'scroll' }) },
  ],
})

await producer.disconnect()
```

**After (KafkaLake):**

```typescript
import { createClient } from '@dotdo/kafkalake'

const client = createClient()

// Single message - no connect/disconnect, no JSON.stringify, typed values
await client.produce('events', { action: 'click', elementId: 'btn-submit' }, 'user-123')

// Batch produce
await client.produceMany('events', [
  { key: 'user-1', value: { action: 'click' }, headers: { 'correlation-id': 'abc-123' } },
  { key: 'user-2', value: { action: 'view' } },
  { key: 'user-3', value: { action: 'scroll' } },
])
```

**After (KafkaLake zero-config):**

```typescript
import { kafka } from '@dotdo/kafkalake'

// Even simpler with the default client
await kafka.produce('events', { action: 'click', elementId: 'btn-submit' }, 'user-123')
```

**After (KafkaLake fluent Topic API):**

```typescript
import { createClient } from '@dotdo/kafkalake'

interface ClickEvent {
  action: string
  elementId: string
}

const client = createClient()
const events = client.topic<ClickEvent>('events')

// Type-safe produce
await events.produce({ action: 'click', elementId: 'btn-submit' }, 'user-123')
```

### Consumer

**Before (KafkaJS):**

```typescript
import { Kafka } from 'kafkajs'

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['localhost:9092'],
})

const consumer = kafka.consumer({ groupId: 'my-group' })
await consumer.connect()
await consumer.subscribe({ topic: 'events', fromBeginning: true })

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    const value = JSON.parse(message.value.toString())
    const key = message.key?.toString()
    console.log(`[${topic}:${partition}] key=${key} value=`, value)
  },
})

// Later...
await consumer.disconnect()
```

**After (KafkaLake):**

```typescript
import { createClient } from '@dotdo/kafkalake'

interface Event {
  action: string
  elementId?: string
}

const client = createClient()

// Async iterator - no connect/disconnect, no JSON.parse, typed values
for await (const msg of client.consumeStream<Event>('events', {
  groupId: 'my-group',
  fromBeginning: true,
})) {
  console.log(`[events:${msg._partition}] key=${msg._key} value=`, msg._value)
  // msg._value is already typed as Event - no parsing needed
}
```

**After (KafkaLake fluent Topic API):**

```typescript
import { createClient } from '@dotdo/kafkalake'

const client = createClient()
const events = client.topic<Event>('events')

for await (const msg of events.consume({ groupId: 'my-group', fromBeginning: true })) {
  console.log(msg._value.action) // Type-safe access
}
```

### Batch Consumer

**Before (KafkaJS):**

```typescript
await consumer.run({
  eachBatch: async ({ batch, resolveOffset, heartbeat }) => {
    for (const message of batch.messages) {
      const value = JSON.parse(message.value.toString())
      await processMessage(value)
      resolveOffset(message.offset)
      await heartbeat()
    }
  },
})
```

**After (KafkaLake):**

```typescript
// Collect messages into batches manually from the stream
const batchSize = 100
let batch: KafkaLakeMessage<Event>[] = []

for await (const msg of client.consumeStream<Event>('events', {
  groupId: 'batch-processor',
  fromBeginning: true,
  maxBatchSize: batchSize,
})) {
  batch.push(msg)

  if (batch.length >= batchSize) {
    await processBatch(batch)
    batch = []
  }
}
```

### Querying Messages

KafkaLake adds query capabilities that have no equivalent in KafkaJS. This is one of the primary reasons to migrate.

**KafkaJS (workaround - consume everything and filter in memory):**

```typescript
// KafkaJS: Must consume ALL messages to find specific ones
const results: any[] = []
await consumer.run({
  eachMessage: async ({ message }) => {
    const value = JSON.parse(message.value.toString())
    if (value.action === 'click' && value.count >= 5) {
      results.push(value)
    }
  },
})
```

**KafkaLake (native querying with predicate pushdown):**

```typescript
// find() with MongoDB-style filters - pushes predicates to Parquet layer
for await (const msg of client.find<ClickEvent>('events', {
  action: 'click',
  count: { $gte: 5 },
})) {
  console.log(msg._value)
}

// findOne() for single result
const latest = await client.findOne<ClickEvent>('events', {
  userId: 'user-123',
})

// count() for aggregates
const clickCount = await client.count('events', { action: 'click' })

// SQL queries
const results = await client.sql<{ action: string; total: number }>(
  "SELECT action, COUNT(*) as total FROM events GROUP BY action"
)

// Aggregation pipelines (MongoDB-style)
const topUsers = await client.aggregate('events', [
  { $match: { action: 'purchase' } },
  { $group: { _id: '$userId', total: { $sum: '$amount' }, count: { $count: {} } } },
  { $sort: { total: -1 } },
  { $limit: 10 },
])
```

### Admin Operations

**Before (KafkaJS):**

```typescript
const admin = kafka.admin()
await admin.connect()

await admin.createTopics({
  topics: [
    { topic: 'events', numPartitions: 6, replicationFactor: 3 },
  ],
})

const topics = await admin.listTopics()
await admin.disconnect()
```

**After (KafkaLake):**

```typescript
const client = createClient()

// Topics are auto-created on first produce, but you can pre-create:
await client.createTopic('events', { partitions: 6 })

const topics = await client.listTopics()

// Pattern-based topic listing
const eventTopics = await client.listTopicsByPattern('events.*')
```

---

## Configuration Differences

### KafkaJS Configuration

```typescript
const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['broker1:9092', 'broker2:9092'],
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: 'user',
    password: 'pass',
  },
  connectionTimeout: 3000,
  requestTimeout: 25000,
  retry: {
    maxRetryTime: 30000,
    initialRetryTime: 300,
    retries: 5,
  },
})
```

### KafkaLake Configuration

```typescript
import { createClient, consoleLogger } from '@dotdo/kafkalake'

// Local mode (zero-config)
const localClient = createClient()

// Local mode with custom path
const customClient = createClient({
  localPath: '/data/.kafkalake',
})

// Cloud mode (Cloudflare Workers)
const cloudClient = createClient({
  bindings: {
    BUCKET: env.R2_BUCKET,
    PARTITION: env.PARTITION_DO,
    CONSUMER_GROUP: env.CONSUMER_GROUP_DO,
  },
})

// Remote mode (HTTP API)
const remoteClient = createClient({
  endpoint: 'https://kafkalake.example.com',
  apiKey: 'your-api-key',
})

// Full configuration with all options
const fullClient = createClient({
  endpoint: 'https://kafkalake.example.com',
  apiKey: 'your-api-key',
  logger: consoleLogger,
  timeouts: {
    produce: 15000,    // 15s for produce (default: 10s)
    consume: 60000,    // 60s for consume (default: 30s)
    query: 120000,     // 2min for queries (default: 60s)
    flush: 180000,     // 3min for R2 flush (default: 120s)
    connect: 10000,    // 10s for connection (default: 5s)
  },
  observability: {
    metrics: myPrometheusMetrics,
    tracer: openTelemetryTracer,
  },
})
```

### Configuration Mapping

| KafkaJS Option | KafkaLake Equivalent | Notes |
|----------------|---------------------|-------|
| `brokers` | `endpoint` | Single endpoint, not broker list |
| `ssl` | (built-in with HTTPS) | Use HTTPS endpoint |
| `sasl` | `apiKey` | Bearer token auth |
| `clientId` | (not needed) | Identified by API key |
| `connectionTimeout` | `timeouts.connect` | Per-operation timeouts |
| `requestTimeout` | `timeouts.produce` / `timeouts.query` | Separated by operation type |
| `retry` | Built-in with circuit breaker | Automatic retry with backoff |
| `logLevel` / `logCreator` | `logger` | Structured Logger interface |

---

## Using the KafkaJS Compatibility Wrapper

For gradual migration, KafkaLake provides a drop-in KafkaJS-compatible wrapper. This lets you migrate incrementally: start with the wrapper, then adopt the native API topic by topic.

### Setup

```typescript
// Change only the import path
import { Kafka } from '@dotdo/kafkalake/kafkajs'

// Or use the named export from the main package
import { KafkaJS as Kafka } from '@dotdo/kafkalake'
```

### Usage

The wrapper supports the standard KafkaJS producer/consumer lifecycle:

```typescript
import { Kafka } from '@dotdo/kafkalake/kafkajs'

// Configuration accepts KafkaJS-style options
// KafkaLake-specific options (endpoint, apiKey, localPath) are also accepted
const kafka = new Kafka({
  clientId: 'my-app',
  // KafkaJS options below are accepted but ignored with a warning:
  // brokers, ssl, sasl, connectionTimeout, requestTimeout, retry, logLevel

  // KafkaLake-specific options:
  endpoint: 'https://kafkalake.example.com',  // optional: for remote mode
  apiKey: 'your-api-key',                     // optional: for auth
  localPath: '.kafkalake',                    // optional: for local storage path
})

// Producer works the same way
const producer = kafka.producer()
await producer.connect()     // no-op, but API-compatible

await producer.send({
  topic: 'events',
  messages: [
    { key: 'user-1', value: JSON.stringify({ action: 'click' }) },
  ],
})

await producer.disconnect()  // no-op, but API-compatible

// Consumer works the same way
const consumer = kafka.consumer({ groupId: 'my-group' })
await consumer.connect()
await consumer.subscribe({ topic: 'events', fromBeginning: true })

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    // message.key and message.value are Buffers, just like KafkaJS
    const value = JSON.parse(message.value.toString())
    console.log(value)
  },
})
```

### Wrapper Behavior Details

- **`connect()` / `disconnect()`**: No-ops. KafkaLake manages connections internally. Provided for API compatibility.
- **`send()`**: Converts KafkaJS `Buffer` messages to KafkaLake format. JSON values in string/Buffer messages are auto-parsed.
- **`sendBatch()`**: Iterates over `topicMessages` and calls `send()` for each topic.
- **`run({ eachMessage })`**: Uses `consumeStream()` internally. Messages are converted back to KafkaJS Buffer format.
- **`run({ eachBatch })`**: Collects messages from the stream into batches before invoking the handler.
- **`heartbeat()`**: No-op. KafkaLake handles heartbeats internally.
- **`pause()` / `resume()`**: Pause all consumption (per-partition pause is not supported).
- **`admin()`**: Returns a limited admin object. `createTopics` is a no-op (topics auto-create). `listTopics` has limited support.

### Incremental Migration Strategy

1. **Phase 1**: Replace the import. Switch from `kafkajs` to `@dotdo/kafkalake/kafkajs`. Run your existing tests.

2. **Phase 2**: Adopt native produce. Replace `producer.send()` calls with `client.produce()`:

   ```typescript
   // Before (wrapper)
   await producer.send({
     topic: 'events',
     messages: [{ key: 'k', value: JSON.stringify({ action: 'click' }) }],
   })

   // After (native)
   await client.produce('events', { action: 'click' }, 'k')
   ```

3. **Phase 3**: Adopt native consume. Replace `consumer.run()` with async iterators:

   ```typescript
   // Before (wrapper)
   await consumer.run({
     eachMessage: async ({ message }) => {
       const value = JSON.parse(message.value.toString())
       await handle(value)
     },
   })

   // After (native)
   for await (const msg of client.consumeStream('events', { groupId: 'my-group' })) {
     await handle(msg._value) // Already parsed and typed
   }
   ```

4. **Phase 4**: Add queries. Use `find()`, `sql()`, and `aggregate()` -- capabilities that did not exist in KafkaJS.

5. **Phase 5**: Remove the wrapper import. Once all code uses native APIs, remove the `@dotdo/kafkalake/kafkajs` import entirely.

---

## Unsupported Features

The following KafkaJS features are **not supported** by KafkaLake. The compatibility wrapper will log warnings when these features are used.

| Feature | KafkaJS | KafkaLake | Workaround |
|---------|---------|-----------|------------|
| **Transactions** | `producer.transaction()` | Not supported | Design for idempotent operations, or use CDC events with `_seq` ordering |
| **Exactly-once semantics** | `idempotent: true` + transactions | Not yet implemented | At-least-once delivery; design consumers to be idempotent |
| **Compression** | `CompressionTypes.GZIP` etc. | Handled by Parquet | Parquet applies columnar compression automatically -- often more efficient |
| **Custom partitioners** | `createPartitioner` | Key-hash or round-robin | KafkaLake uses consistent hashing for keyed messages |
| **Custom serializers** | User-managed encode/decode | Automatic via Variant encoding | Values are stored natively; no serialization needed |
| **SASL/SSL auth** | `sasl: { mechanism, username, password }` | API key auth | Use `apiKey` option for remote/cloud mode |
| **Consumer seek** | `consumer.seek({ topic, partition, offset })` | Limited | Use `stream({ offset })` or `find({ _offset: { $gte: n } })` |
| **Per-partition pause** | `consumer.pause([{ topic, partitions }])` | Global pause only | Pause/resume affects all partitions |
| **Consumer events** | `consumer.on('group_join', ...)` | Not implemented | Use logging or observability hooks |
| **Producer events** | `producer.on('producer.disconnect', ...)` | Not implemented | Use logging |
| **Regex topic patterns** | `subscribe({ topic: /events-.*/ })` | `subscribePattern('events.*')` | Uses glob patterns instead of regex |
| **Broker management** | Multiple brokers, rack awareness | Cloudflare-managed | Infrastructure handled by Cloudflare |
| **Admin client** | Full admin API | Limited (`createTopic`, `listTopics`) | Topics auto-create; most admin ops are unnecessary |

---

## Common Gotchas and Workarounds

### 1. Message values are not Buffers

KafkaJS messages use `Buffer` for keys and values. KafkaLake uses native types.

```typescript
// KafkaJS - must serialize/deserialize manually
const value = JSON.parse(message.value.toString())
const key = message.key?.toString()

// KafkaLake - values are already typed
const value = msg._value  // Already the correct type
const key = msg._key       // Already a string
```

**Gotcha**: If your code calls `.toString()` on `msg._value`, it will work but return `[object Object]` for objects. Remove the `.toString()` call.

### 2. Offsets are bigint, not string

KafkaJS represents offsets as strings. KafkaLake uses `bigint`.

```typescript
// KafkaJS
const offset: string = message.offset
const nextOffset = (parseInt(offset, 10) + 1).toString()

// KafkaLake
const offset: bigint = msg._offset
const nextOffset = offset + 1n
```

**Gotcha**: You cannot mix `bigint` and `number` in arithmetic. Use `1n` (not `1`) when adding to offsets.

### 3. Timestamps are nanoseconds, not milliseconds

KafkaJS timestamps are millisecond strings. KafkaLake uses nanosecond `bigint` values.

```typescript
// KafkaJS
const date = new Date(parseInt(message.timestamp, 10))

// KafkaLake
import { timestampNsToDate } from '@dotdo/kafkalake'
const date = timestampNsToDate(msg._ts)

// Or manually
const ms = Number(msg._ts / 1_000_000n)
const date = new Date(ms)
```

### 4. No explicit connect/disconnect lifecycle

KafkaJS requires explicit `connect()` and `disconnect()` calls. KafkaLake manages connections internally.

```typescript
// KafkaJS
const producer = kafka.producer()
await producer.connect()
try {
  await producer.send({ ... })
} finally {
  await producer.disconnect()
}

// KafkaLake - just produce
await client.produce('events', { action: 'click' })
```

**Gotcha**: If you have error handling around `connect()`, it can be removed. If you use `disconnect()` for cleanup in `process.on('SIGTERM')`, you can remove that too.

### 5. Headers are strings, not Buffers

KafkaJS headers are `Record<string, Buffer>`. KafkaLake headers are `Record<string, string>`.

```typescript
// KafkaJS
const headers = {
  'correlation-id': Buffer.from('abc-123'),
  'content-type': Buffer.from('application/json'),
}

// KafkaLake
const headers = {
  'correlation-id': 'abc-123',
  'content-type': 'application/json',
}
```

**Gotcha**: If you encode binary data in headers, you will need to Base64-encode it to a string first.

### 6. Consumer uses async iterators, not callbacks

KafkaJS uses a callback-based `run()` method. KafkaLake uses `for await...of`.

```typescript
// KafkaJS - callback stays running until disconnect
await consumer.run({
  eachMessage: async ({ message }) => {
    await process(message)
  },
})

// KafkaLake - break to stop consuming
for await (const msg of client.consumeStream('events', { groupId: 'my-group' })) {
  await process(msg._value)
  if (shouldStop) break  // Clean exit
}
```

**Gotcha**: The `for await` loop blocks the current execution context. If you need to consume from multiple topics concurrently, use `Promise.all()`:

```typescript
await Promise.all([
  consumeTopic(client, 'events'),
  consumeTopic(client, 'orders'),
])

async function consumeTopic(client, topic) {
  for await (const msg of client.consumeStream(topic, { groupId: 'my-group' })) {
    await handle(msg)
  }
}
```

### 7. Topics auto-create on first produce

In KafkaJS, you typically create topics via the admin client or broker config. In KafkaLake, topics are created automatically when you first produce to them.

```typescript
// KafkaJS - must create first
const admin = kafka.admin()
await admin.connect()
await admin.createTopics({ topics: [{ topic: 'events' }] })
await admin.disconnect()

// KafkaLake - just produce (topic is created automatically)
await client.produce('events', { action: 'click' })
```

If you need to pre-configure partitions, use `createTopic()`:

```typescript
await client.createTopic('high-throughput-events', { partitions: 12 })
```

### 8. No consumer group rebalance callbacks

KafkaJS provides events like `GROUP_JOIN`, `REBALANCING`, and `CRASH`. KafkaLake handles rebalancing internally without user-facing callbacks.

If you relied on rebalance callbacks for cleanup logic, move that logic to a try/finally around your consume loop:

```typescript
try {
  for await (const msg of client.consumeStream('events', { groupId: 'my-group' })) {
    await process(msg._value)
  }
} finally {
  await cleanup()
}
```

### 9. The `_value` field is on the message, not nested

KafkaJS messages have a flat structure where `message.value` contains the raw Buffer. In KafkaLake, the typed value is at `msg._value`, and all system fields are prefixed with `_`.

```typescript
// KafkaJS
const { topic, partition, message } = payload
const value = message.value
const offset = message.offset

// KafkaLake
const msg = ...  // from consume or find
const value = msg._value
const offset = msg._offset
const partition = msg._partition
const timestamp = msg._ts
```

### 10. Pattern subscriptions use glob, not regex

KafkaJS supports regex patterns for topic subscription. KafkaLake uses glob patterns.

```typescript
// KafkaJS
await consumer.subscribe({ topic: /^events-.*/ })

// KafkaLake
const subscription = await client.subscribePattern('events-*')
for await (const msg of subscription.consume()) {
  console.log(`${msg._topic}: ${msg._value}`)
}
```

Glob pattern reference:
- `*` matches a single level (e.g., `events.*` matches `events.click` but not `events.user.click`)
- `**` matches multiple levels (e.g., `events.**` matches `events.click` and `events.user.click`)
