# @dotdo/kafkalake API Reference

Kafka reimagined for the lakehouse era. Zero-config local, production-ready on Cloudflare.

## Table of Contents

- [Quick Start](#quick-start)
- [KafkaLakeClient](#kafkalakeclient)
- [Topic Handle](#topic-handle)
- [Consumer](#consumer)
- [Share Groups](#share-groups)
- [Dead Letter Queue (DLQ)](#dead-letter-queue-dlq)
- [Aggregation Pipeline](#aggregation-pipeline)
- [Pattern Subscriptions](#pattern-subscriptions)
- [Webhooks](#webhooks)
- [Types](#types)
- [Configuration](#configuration)
- [Errors](#errors)
- [Utilities](#utilities)

---

## Quick Start

### Zero-Config Usage

```typescript
import kafka from '@dotdo/kafkalake'

// Produce
await kafka.produce('events', { action: 'click', userId: 'user-1' })

// Consume
for await (const msg of kafka.find('events', { action: 'click' })) {
  console.log(msg._value)
}
```

### Explicit Client

```typescript
import { createClient } from '@dotdo/kafkalake'

const client = createClient({
  endpoint: 'https://kafkalake.example.com',
  apiKey: 'my-api-key',
})

await client.produce('events', { action: 'click' })
```

---

## KafkaLakeClient

The main client class providing a unified API for local and cloud modes.

### Constructor

```typescript
new KafkaLakeClient(options?: KafkaLakeClientOptions)
```

If no `bindings` or `endpoint` are provided, the client automatically initializes in local mode, writing to `.kafkalake/` parquet files.

### `createClient(options?)`

Factory function that creates a new `KafkaLakeClient`.

```typescript
import { createClient } from '@dotdo/kafkalake'

const client = createClient({
  endpoint: 'https://kafkalake.example.com',
  apiKey: 'sk-...',
  timeouts: { produce: 15000 },
  logger: consoleLogger,
})
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `options` | `KafkaLakeOptions` | Optional client configuration |

**Returns:** `KafkaLakeClient`

---

### `client.topic<T>(name)`

Get a typed topic handle for the fluent API.

```typescript
interface OrderEvent {
  orderId: string
  amount: number
  status: 'pending' | 'completed'
}

const orders = client.topic<OrderEvent>('orders')
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `name` | `string` | Topic name |

**Returns:** `Topic<T>`

---

### `client.produce<T>(topic, value, key?)`

Produce a single message to a topic.

```typescript
const { offset, partition } = await client.produce('events', { action: 'click' })

// With key for consistent partition routing
await client.produce('user-events', { action: 'login' }, 'user-123')
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `string` | Target topic name |
| `value` | `T` | Message payload |
| `key` | `string` | Optional key for partition routing |

**Returns:** `Promise<{ offset: bigint; partition: number }>`

**Throws:** `ValidationError`, `ProducerError`

---

### `client.produceMany<T>(topic, messages)`

Produce multiple messages in a single batch.

```typescript
const results = await client.produceMany('analytics', [
  { value: { event: 'click' } },
  { value: { event: 'view' }, key: 'user-1' },
  { value: { event: 'scroll' }, key: 'user-2', headers: { 'x-trace': 'abc' } },
])
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `string` | Target topic name |
| `messages` | `ProduceMessage<T>[]` | Array of messages to produce |

**Returns:** `Promise<{ offsets: bigint[]; partition: number }[]>`

**Throws:** `ValidationError` (if headers contain non-string values), `ProducerError`

---

### `client.find<T>(topic, filter?, options?)`

Find messages matching a MongoDB-style query filter.

```typescript
// Simple equality
for await (const msg of client.find('events', { action: 'click' })) {
  console.log(msg._value)
}

// Comparison operators
for await (const msg of client.find('orders', {
  amount: { $gte: 100 },
  status: { $in: ['pending', 'processing'] },
  _ts: { $gte: 1704067200000000000n },
})) {
  console.log(msg._value.orderId)
}

// With options
for await (const msg of client.find('events', { action: 'click' }, {
  sort: { _offset: -1 },
  limit: 10,
  skip: 0,
})) {
  console.log(msg._value)
}
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `string` | Topic to query |
| `filter` | `QueryFilter<T>` | Optional MongoDB-style filter |
| `options` | `FindOptions` | Optional pagination/sort/projection |

**Returns:** `AsyncIterable<KafkaLakeMessage<T>>`

---

### `client.findOne<T>(topic, filter?)`

Find a single message matching a filter.

```typescript
const order = await client.findOne('orders', { orderId: 'ord-123' })

if (order) {
  console.log(order._value)
}
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `string` | Topic to query |
| `filter` | `QueryFilter` | Optional MongoDB-style filter |

**Returns:** `Promise<KafkaLakeMessage<T> | null>`

---

### `client.count(topic, filter?)`

Count messages matching a filter.

```typescript
const pending = await client.count('orders', { status: 'pending' })
console.log(`${pending} orders pending`)
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `string` | Topic to query |
| `filter` | `QueryFilter` | Optional MongoDB-style filter |

**Returns:** `Promise<number>`

---

### `client.sql<T>(query)`

Execute a SQL query against topics.

```typescript
const results = await client.sql<{ userId: string; count: number }>(
  "SELECT userId, COUNT(*) as count FROM events GROUP BY userId"
)
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `query` | `string` | SQL query string |

**Returns:** `Promise<T[]>`

---

### `client.aggregate<T>(topic, pipeline)`

Execute a MongoDB-style aggregation pipeline. See [Aggregation Pipeline](#aggregation-pipeline) for full details.

```typescript
const results = await client.aggregate('events', [
  { $match: { type: 'purchase' } },
  { $group: { _id: '$userId', total: { $sum: '$amount' }, count: { $count: {} } } },
  { $sort: { total: -1 } },
  { $limit: 10 },
])
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `string` | Topic to aggregate |
| `pipeline` | `AggregatePipelineStage[]` | Array of pipeline stages |

**Returns:** `Promise<T[]>`

---

### `client.consumer(config)`

Create a consumer for group-based consumption.

```typescript
const consumer = client.consumer({
  groupId: 'my-service',
  topics: ['events'],
  fromBeginning: true,
})
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `config` | `ConsumerConfig` | Consumer group configuration |

**Returns:** `Consumer`

---

### `client.shareGroup<T>(config)`

Create a share group consumer for per-message acknowledgment. See [Share Groups](#share-groups).

```typescript
const group = client.shareGroup<TaskEvent>({
  groupId: 'worker-pool',
  topics: ['tasks'],
  maxInflight: 10,
})
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `config` | `ShareGroupConfig` | Share group configuration |

**Returns:** `ShareGroup<T>`

---

### `client.stream<T>(topic, options?)`

Stream messages in real-time via Server-Sent Events (SSE).

```typescript
// Follow mode: continuously receive new messages
for await (const msg of client.stream('events', { follow: true })) {
  console.log('New event:', msg._value)
}

// With filter
for await (const msg of client.stream('events', {
  filter: { severity: { $gte: 3 } },
  follow: true,
})) {
  await alertOnError(msg)
}

// Resume from offset
for await (const msg of client.stream('events', {
  offset: lastOffset + 1n,
  follow: true,
})) {
  await process(msg)
}
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `topic` | `string` | Topic to stream |
| `options` | `StreamOptions` | Optional streaming configuration |

**Returns:** `AsyncIterable<KafkaLakeMessage<T>>`

---

### `client.createTopic(name, config)`

Create a topic with the specified partition configuration.

```typescript
await client.createTopic('orders', { partitions: 6 })
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `name` | `string` | Topic name |
| `config` | `PartitionConfig` | Partition configuration |

**Returns:** `Promise<void>`

---

### `client.listTopics()`

List all available topics.

```typescript
const topics = await client.listTopics()
// ['events', 'orders', 'users']
```

**Returns:** `Promise<string[]>`

---

### `client.listTopicsByPattern(pattern)`

List topics matching a glob-style pattern.

```typescript
const topics = await client.listTopicsByPattern('events.*')
// ['events.click', 'events.purchase', 'events.view']
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `pattern` | `string` | Topic pattern (e.g., `events.*`, `logs.**`) |

**Returns:** `Promise<string[]>`

---

### `client.findByPattern<T>(pattern, filter?, options?)`

Find messages across multiple topics matching a pattern.

```typescript
for await (const msg of client.findByPattern<EventType>('events.*')) {
  console.log(`${msg._topic}: ${JSON.stringify(msg._value)}`)
}
```

**Returns:** `AsyncIterable<PatternMessage<T>>`

---

### `client.subscribePattern<T>(pattern)`

Subscribe to topics matching a pattern. Returns a handle for consuming and querying.

```typescript
const sub = await client.subscribePattern('workflow.*')

console.log(sub.pattern)  // 'workflow.*'
console.log(sub.topics)   // ['workflow.started', 'workflow.completed', ...]

for await (const msg of sub.consume()) {
  console.log(`${msg._topic}: ${msg._value}`)
}

// Refresh matched topics when new topics are created
await sub.refresh()
```

**Returns:** `Promise<PatternSubscription<T>>`

---

## Topic Handle

The `Topic<T>` interface provides a fluent, type-safe API for operating on a single topic.

```typescript
const orders = kafka.topic<OrderEvent>('orders')
```

### `topic.name`

The topic name as a readonly string.

### `topic.produce(value, key?)`

Produce a single message to the topic.

```typescript
const { offset, partition } = await orders.produce({
  orderId: 'ord-123',
  amount: 99.99,
  status: 'pending',
}, 'cust-456')
```

**Returns:** `Promise<{ offset: bigint; partition: number }>`

### `topic.produceMany(messages)`

Produce multiple messages to the topic.

```typescript
const results = await orders.produceMany([
  { value: { orderId: 'ord-124', amount: 50 }, key: 'cust-1' },
  { value: { orderId: 'ord-125', amount: 75 }, key: 'cust-2' },
])
```

**Returns:** `Promise<{ offsets: bigint[]; partition: number }[]>`

### `topic.find(filter?, options?)`

Find messages matching a filter.

```typescript
for await (const msg of orders.find({ status: 'pending' })) {
  console.log(msg._value.orderId)
}
```

**Returns:** `AsyncIterable<KafkaLakeMessage<T>>`

### `topic.findOne(filter?)`

Find a single message.

```typescript
const order = await orders.findOne({ orderId: 'ord-123' })
```

**Returns:** `Promise<KafkaLakeMessage<T> | null>`

### `topic.count(filter?)`

Count messages matching a filter.

```typescript
const pendingCount = await orders.count({ status: 'pending' })
```

**Returns:** `Promise<number>`

### `topic.consume(config?)`

Consume messages as an async stream with consumer group support.

```typescript
for await (const msg of orders.consume({
  groupId: 'order-processor',
  fromBeginning: true,
})) {
  await processOrder(msg._value)
}
```

**Returns:** `AsyncIterable<KafkaLakeMessage<T>>`

### `topic.stream(options?)`

Stream messages in real-time via SSE.

```typescript
for await (const msg of orders.stream({ follow: true })) {
  console.log('New order:', msg._value.orderId)
}
```

**Returns:** `AsyncIterable<KafkaLakeMessage<T>>`

### `topic.tail(options?)`

Tail the topic like `tail -f`. Yields existing messages then follows.

```typescript
for await (const msg of orders.tail({ follow: true })) {
  console.log(msg._value)
}
```

**Returns:** `AsyncIterable<KafkaLakeMessage<T>>`

---

## Consumer

The `Consumer` class provides group-based message consumption with automatic partition assignment, offset tracking, and heartbeat management.

### Creating a Consumer

```typescript
const consumer = client.consumer({
  groupId: 'my-service',
  topics: ['events', 'orders'],
  fromBeginning: true,
  maxBatchSize: 100,
  autoCommitInterval: 5000,
})
```

### `consumer.subscribe(options)`

Subscribe to topics. Supports explicit topic lists and pattern-based subscription.

```typescript
// Explicit topics
await consumer.subscribe({ topics: ['events', 'orders'] })

// Pattern-based
await consumer.subscribe({ topicPattern: 'events.*' })
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `options` | `PatternSubscribeOptions` | Topics or pattern to subscribe to |

### `consumer.run(handlers)`

Start the consumer loop. Continuously fetches messages and invokes handlers.

```typescript
// Per-message processing
await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    console.log(`[${topic}:${partition}] ${message._value}`)
  },
})

// Batch processing
await consumer.run({
  eachBatch: async ({ topic, partition, messages }) => {
    console.log(`Batch of ${messages.length} from ${topic}:${partition}`)
    for (const msg of messages) {
      await process(msg._value)
    }
  },
})
```

### `consumer.stop()`

Stop the consumer loop gracefully.

```typescript
await consumer.stop()
```

### `consumer.disconnect()`

Disconnect from the consumer group, stopping heartbeats and leaving the group.

```typescript
await consumer.disconnect()
```

### `consumer.commit()`

Manually commit offsets.

```typescript
await consumer.commit()
```

### `consumer.isRunning()`

Check if the consumer is currently running.

**Returns:** `boolean`

### `consumer.getAssignments()`

Get current partition assignments.

**Returns:** `PartitionAssignment[]`

---

## Share Groups

Share groups provide KIP-932 style queue-like consumption with per-message acknowledgment. Unlike consumer groups, share groups do not assign partitions exclusively -- multiple workers can process messages from the same partition.

### Creating a Share Group

```typescript
import { createShareGroup } from '@dotdo/kafkalake'

const group = createShareGroup<TaskEvent>({
  groupId: 'task-workers',
  topics: ['tasks'],
  acquisitionTimeout: 30000, // 30 seconds to process
  maxInflight: 100,
})
```

Or via the client:

```typescript
const group = client.shareGroup<TaskEvent>({
  groupId: 'task-workers',
  topics: ['tasks'],
})
```

### `group.acquire(options?)`

Acquire messages for processing. Messages are exclusively locked to this client until acknowledged.

```typescript
const messages = await group.acquire({ maxMessages: 10 })

for (const msg of messages) {
  console.log(msg._acquisitionId) // Unique ID for ACK/NACK
  console.log(msg._acquiredAt)    // Acquisition timestamp
  console.log(msg._value)         // Message payload
}
```

**Parameters:**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `options.maxMessages` | `number` | `10` | Max messages to acquire |
| `options.topic` | `string` | - | Optional topic filter |

**Returns:** `Promise<AcquiredMessage<T>[]>`

### `group.accept(acquisitionIdOrOffset)`

Acknowledge successful processing. The message will not be redelivered.

```typescript
await group.accept(message._acquisitionId)

// Or by offset
await group.accept(message._offset)
```

### `group.release(acquisitionIdOrOffset)`

Release a message for redelivery. Use when processing fails but the message should be retried.

```typescript
try {
  await processMessage(msg)
  await group.accept(msg._acquisitionId)
} catch (error) {
  await group.release(msg._acquisitionId)
}
```

### `group.reject(acquisitionIdOrOffset, error?)`

Reject a message, sending it to the dead letter queue. Use for permanent failures.

```typescript
try {
  await processMessage(msg)
  await group.accept(msg._acquisitionId)
} catch (error) {
  if (isRetryable(error)) {
    await group.release(msg._acquisitionId)
  } else {
    await group.reject(msg._acquisitionId, error.message)
  }
}
```

### `group.disconnect()`

Disconnect and release all acquired messages.

```typescript
process.on('SIGTERM', async () => {
  await group.disconnect()
  process.exit(0)
})
```

### `group.getAcquired()`

Get all currently acquired messages.

**Returns:** `AcquiredMessage<T>[]`

### `group.getInflightCount()`

Get the number of in-flight messages.

**Returns:** `number`

### `group.getMemberId()`

Get the unique member ID for this client instance.

**Returns:** `string`

### `group.checkTimeouts()`

Check for and release timed-out acquisitions.

**Returns:** `Promise<number>` (count of released messages)

---

## Dead Letter Queue (DLQ)

The DLQ system automatically routes failed messages to a dead letter topic after exhausting retries.

### DLQRouter

```typescript
import { DLQRouter } from '@dotdo/kafkalake'

const router = new DLQRouter(
  {
    topic: 'orders.dlq',
    maxRetries: 3,
    includeError: true,
  },
  async (topic, value, key) => client.produce(topic, value, key)
)
```

#### `router.handleFailure(message, sourceTopic, error)`

Record a processing failure. Returns `true` if the message should be retried, `false` if it was routed to the DLQ.

```typescript
try {
  await processMessage(msg)
} catch (err) {
  const shouldRetry = await router.handleFailure(msg, 'orders', err as Error)
  if (!shouldRetry) {
    console.log('Message sent to DLQ')
  }
}
```

**Returns:** `Promise<boolean>`

#### `router.routeToDLQ(message, sourceTopic, error, retryCount)`

Manually route a message to the DLQ.

**Returns:** `Promise<{ offset: bigint; partition: number }>`

#### `router.getRetryCount(topic, partition, offset)`

Get the current retry count for a message.

**Returns:** `number`

#### `router.clearRetryCount(topic, partition, offset)`

Clear retry tracking for a specific message after successful processing.

#### `router.clearAll()`

Clear all retry tracking state.

#### `router.trackedMessageCount`

Number of messages currently being tracked for retries.

**Returns:** `number`

### `consumeWithDLQ<T>(messages, sourceTopic, handler, dlqRouter, options?)`

Process messages with automatic DLQ routing on failure.

```typescript
import { consumeWithDLQ, DLQRouter } from '@dotdo/kafkalake'

const router = new DLQRouter(
  { topic: 'orders.dlq', maxRetries: 3, includeError: true },
  (topic, value, key) => client.produce(topic, value, key)
)

await consumeWithDLQ(
  client.consumeStream('orders'),
  'orders',
  async (msg) => {
    await processOrder(msg._value)
  },
  router,
  {
    onDLQ: (msg, err) => console.error(`DLQ: ${err.message}`),
    onRetry: (msg, err, count, max) => console.warn(`Retry ${count}/${max}`),
  }
)
```

---

## Aggregation Pipeline

MongoDB-style aggregation pipelines for analytics over message streams.

### Pipeline Stages

#### `$match` -- Filter documents

```typescript
{ $match: { status: 'active', amount: { $gte: 100 } } }
```

#### `$group` -- Group by field(s) with accumulators

```typescript
{
  $group: {
    _id: '$category',         // Group key
    total: { $sum: '$amount' },
    avg: { $avg: '$amount' },
    count: { $count: {} },
    min: { $min: '$price' },
    max: { $max: '$price' },
    first: { $first: '$name' },
    last: { $last: '$name' },
    items: { $push: '$id' },
    unique: { $addToSet: '$id' },
  }
}

// Group all (no grouping key)
{ $group: { _id: null, total: { $sum: '$amount' } } }

// Compound key
{ $group: { _id: { year: '$year', month: '$month' }, total: { $sum: 1 } } }
```

#### `$sort` -- Sort results

```typescript
{ $sort: { total: -1, name: 1 } }  // -1 descending, 1 ascending
```

#### `$limit` -- Limit results

```typescript
{ $limit: 10 }
```

#### `$skip` -- Skip results

```typescript
{ $skip: 100 }
```

#### `$project` -- Reshape documents

```typescript
{ $project: { name: 1, email: 1, _id: 0 } }

// Rename fields
{ $project: { userName: '$name' } }
```

#### `$unwind` -- Deconstruct array fields

```typescript
{ $unwind: '$tags' }

// Preserve null and empty arrays
{ $unwind: { path: '$items', preserveNullAndEmptyArrays: true } }
```

#### `$count` -- Count documents

```typescript
{ $count: 'totalDocuments' }
// Output: { totalDocuments: 42 }
```

### Full Pipeline Example

```typescript
const topCustomers = await client.aggregate('orders', [
  { $match: { status: 'completed' } },
  {
    $group: {
      _id: '$customerId',
      totalSpent: { $sum: '$amount' },
      orderCount: { $count: {} },
    },
  },
  { $sort: { totalSpent: -1 } },
  { $limit: 10 },
  {
    $project: {
      customerId: '$_id',
      totalSpent: 1,
      orderCount: 1,
      _id: 0,
    },
  },
])
```

---

## Pattern Subscriptions

Subscribe to multiple topics using glob-style patterns.

### PatternSubscription

```typescript
const sub = await client.subscribePattern<EventType>('events.*')

// Properties
sub.pattern  // 'events.*'
sub.topics   // ['events.click', 'events.purchase', ...]

// Consume from all matched topics
for await (const msg of sub.consume()) {
  console.log(`Topic: ${msg._topic}, Value: ${msg._value}`)
}

// Find across all matched topics
for await (const msg of sub.find({ action: 'click' })) {
  console.log(msg)
}

// Refresh topic list when new topics are created
const updatedTopics = await sub.refresh()
```

### PatternMessage

Messages from pattern subscriptions include a `_topic` field:

```typescript
interface PatternMessage<T> extends KafkaLakeMessage<T> {
  _topic: string  // Source topic name
}
```

---

## Webhooks

Push-based message delivery to HTTP endpoints.

### WebhookManager

Manages webhook subscriptions, delivery, and retry logic.

### WebhookConfig

```typescript
const config: WebhookConfig = {
  id: 'my-webhook',
  webhookUrl: 'https://example.com/webhook',
  filter: { type: 'order.created' },
  batchSize: 100,
  batchTimeoutMs: 5000,
  retryPolicy: {
    maxRetries: 3,
    backoff: 'exponential',
    initialDelayMs: 1000,
    maxDelayMs: 60000,
  },
  secret: 'whsec_...',
  headers: { 'X-Custom': 'value' },
  active: true,
}
```

### Webhook Utilities

```typescript
import {
  generateSignature,
  verifySignature,
  deliverWebhook,
  calculateDelay,
  filterMessages,
} from '@dotdo/kafkalake'

// Generate HMAC signature
const signature = await generateSignature(payload, secret)

// Verify signature
const isValid = await verifySignature(payload, signature, secret)
```

### WebhookPayload

The payload delivered to webhook endpoints:

```typescript
interface WebhookPayload<T> {
  messages: KafkaLakeMessage<T>[]
  metadata: {
    topic: string
    partition: number
    firstOffset: bigint
    lastOffset: bigint
    messageCount: number
    attempt: number
    subscriptionId: string
    timestamp: string
  }
}
```

---

## Types

### KafkaLakeMessage\<T\>

Every message in KafkaLake has this shape.

```typescript
interface KafkaLakeMessage<T = unknown> {
  _offset: bigint                        // Auto-increment within partition
  _ts: bigint                            // Nanosecond timestamp
  _partition: number                     // Partition ID
  _key?: string | number | Uint8Array    // Optional message key
  _headers?: Record<string, string>      // Optional headers
  _value: T                              // Message payload
}
```

### ProduceMessage\<T\>

Raw message shape before offset/timestamp assignment.

```typescript
interface ProduceMessage<T = unknown> {
  key?: string | number | Uint8Array
  value: T
  headers?: Record<string, string>
}
```

### QueryFilter\<T\>

MongoDB-style query filter combining field filters, system fields, and logical operators.

```typescript
type QueryFilter<T = Record<string, unknown>> =
  SystemFields & LogicalOps<T> & {
    [K in keyof T]?: T[K] | ComparisonOps<T[K]>
  }
```

**System fields** available on all filters:

| Field | Type | Description |
|-------|------|-------------|
| `_offset` | `bigint \| ComparisonOps<bigint>` | Message offset |
| `_ts` | `bigint \| ComparisonOps<bigint>` | Nanosecond timestamp |
| `_partition` | `number \| ComparisonOps<number>` | Partition ID |
| `_key` | `string \| number \| ComparisonOps<...>` | Message key |

**Logical operators:**

| Operator | Description |
|----------|-------------|
| `$and` | Match all conditions |
| `$or` | Match any condition |
| `$not` | Negate a condition |

```typescript
// Combined example
const filter: QueryFilter<OrderEvent> = {
  status: 'shipped',
  total: { $gte: 100 },
  _partition: 0,
  $or: [
    { priority: 'high' },
    { total: { $gte: 1000 } },
  ],
}
```

### ComparisonOps\<T\>

Type-safe comparison operators. Available operators depend on the field type.

| Operator | Valid For | Description |
|----------|-----------|-------------|
| `$eq` | All types | Equality |
| `$ne` | All types | Not equal |
| `$gt` | `number`, `bigint`, `Date` | Greater than |
| `$gte` | `number`, `bigint`, `Date` | Greater than or equal |
| `$lt` | `number`, `bigint`, `Date` | Less than |
| `$lte` | `number`, `bigint`, `Date` | Less than or equal |
| `$in` | All types | Value in array |
| `$nin` | All types | Value not in array |
| `$exists` | All types | Field exists |
| `$regex` | `string` | Regular expression match |

```typescript
// Numeric
{ price: { $gte: 10, $lt: 100 } }

// String regex
{ email: { $regex: /@company\.com$/ } }

// Membership
{ status: { $in: ['active', 'pending'] } }

// Existence
{ metadata: { $exists: true } }
```

### FindOptions

Options for `find()` operations.

```typescript
interface FindOptions {
  limit?: number                   // Max messages to return
  skip?: number                    // Messages to skip
  sort?: Record<string, 1 | -1>   // Sort order
  projection?: Record<string, 0 | 1>  // Field inclusion/exclusion
}
```

### ConsumerConfig

Configuration for consumer groups.

```typescript
interface ConsumerConfig {
  groupId: string              // Consumer group ID
  topics?: string[]            // Topics to subscribe to
  autoCommitInterval?: number  // Auto-commit interval in ms (default: 5000)
  fromBeginning?: boolean      // Start from beginning (default: false)
  maxBatchSize?: number        // Max messages per batch
}
```

### ShareGroupConfig

Configuration for share groups (KIP-932 style).

```typescript
interface ShareGroupConfig {
  groupId: string               // Share group ID
  topics?: string[]             // Topics to subscribe to
  acquisitionTimeout?: number   // Timeout in ms (default: 30000)
  maxInflight?: number          // Max in-flight messages (default: 100)
}
```

### AcquiredMessage\<T\>

Message acquired from a share group, extending `KafkaLakeMessage<T>`.

```typescript
interface AcquiredMessage<T = unknown> extends KafkaLakeMessage<T> {
  _acquisitionId: string   // Unique ID for ACK/NACK
  _acquiredAt: number      // Acquisition timestamp (ms)
}
```

### ShareMessageState

Valid states for share group messages.

```typescript
type ShareMessageState = 'available' | 'acquired' | 'accepted' | 'rejected' | 'released'
```

### StreamOptions

Configuration for real-time SSE streaming.

```typescript
interface StreamOptions {
  offset?: bigint              // Starting offset
  filter?: QueryFilter         // Message filter
  follow?: boolean             // Wait for new messages (default: false)
  onSSEError?: (error: Error, rawData: string) => void  // Error callback
  maxParseErrors?: number      // Max parse errors before throwing (default: 10)
  resetErrorCountAfter?: number  // Consecutive successes to reset error count
  errorResetIntervalMs?: number  // Time-based error count reset (ms)
}
```

### TopicConfig

Topic creation configuration.

```typescript
interface TopicConfig {
  name: string                          // Topic name
  partitions?: number                   // Partition count (default: 1)
  replicationFactor?: number            // Replication (cloud only)
  retentionMs?: number                  // Retention period in ms
  cleanupPolicy?: 'delete' | 'compact'  // Cleanup policy
}
```

### CDCEvent\<T\>

CDC (Change Data Capture) event fields for Delta Lake compatibility.

```typescript
interface CDCEvent<T = unknown> {
  _op?: 'insert' | 'update' | 'delete'  // Operation type
  _seq?: number | bigint | string        // Sequence number
}
```

```typescript
// Usage
await kafka.produce('users-cdc', {
  userId: 'user-123',
  name: 'John Doe',
  _op: 'insert',
  _seq: 0,
})

// Query by operation type
const deletes = kafka.find('users-cdc', { _op: 'delete' })
```

### DLQConfig

Dead Letter Queue configuration.

```typescript
interface DLQConfig {
  topic: string           // DLQ topic name
  maxRetries?: number     // Max retries before DLQ (default: 3)
  includeError?: boolean  // Include error details (default: false)
}
```

### DLQMessage\<T\>

Message routed to a Dead Letter Queue.

```typescript
interface DLQMessage<T = unknown> {
  _value: T                                     // Original payload
  _originalTopic: string                        // Source topic
  _originalPartition: number                    // Source partition
  _originalOffset: bigint                       // Source offset
  _dlqReason: string                            // Failure reason
  _retryCount: number                           // Processing attempts
  _failedAt: string                             // ISO 8601 timestamp
  _originalKey?: string | number | Uint8Array   // Original key
  _originalHeaders?: Record<string, string>     // Original headers
  _error?: string                               // Error message (if includeError)
  _errorStack?: string                          // Stack trace (if includeError)
}
```

### WebhookConfig

Webhook subscription configuration.

```typescript
interface WebhookConfig {
  id?: string                          // Subscription ID (auto-generated)
  webhookUrl: string                   // Target URL
  filter?: QueryFilter                 // Message filter
  batchSize?: number                   // Messages per delivery (default: 100)
  batchTimeoutMs?: number              // Partial batch timeout (default: 5000)
  retryPolicy?: WebhookRetryPolicy    // Retry configuration
  secret?: string                      // HMAC secret for signing
  headers?: Record<string, string>     // Custom headers
  active?: boolean                     // Enabled (default: true)
  insecure?: boolean                   // Allow unsigned webhooks
}
```

### WebhookRetryPolicy

```typescript
interface WebhookRetryPolicy {
  maxRetries?: number                                // Default: 3
  backoff?: 'exponential' | 'linear' | 'fixed'      // Default: 'exponential'
  initialDelayMs?: number                            // Default: 1000
  maxDelayMs?: number                                // Default: 60000
}
```

### Branded Types

KafkaLake uses branded types for type-safe offsets and timestamps.

#### Offset

```typescript
type Offset = bigint & { readonly __brand: 'Offset' }

// Creating offsets
const offset = toOffset(100n)
const offset2 = toOffset(100)     // from number
const offset3 = toOffset('100')   // from string

// Checking
isOffset(value)  // type guard
```

#### TimestampNs

```typescript
type TimestampNs = bigint & { readonly __brand: 'TimestampNs' }

// Creating timestamps
const ts = toTimestampNs(1704067200000000000n)

// Conversions
const date = timestampNsToDate(ts)
const ts2 = dateToTimestampNs(new Date())
const ms = timestampNsToMs(ts)
const ts3 = msToTimestampNs(1704067200123n)

// Checking
isTimestampNs(value)  // type guard
```

### Aggregation Pipeline Stage Types

```typescript
type AggregatePipelineStage =
  | AggregateMatchStage      // { $match: QueryFilter }
  | AggregateGroupStage      // { $group: { _id: ..., ...accumulators } }
  | AggregateSortStage       // { $sort: Record<string, 1 | -1> }
  | AggregateLimitStage      // { $limit: number }
  | AggregateSkipStage       // { $skip: number }
  | AggregateProjectStage    // { $project: Record<string, 0 | 1 | string> }
  | AggregateUnwindStage     // { $unwind: string | { path, preserveNullAndEmptyArrays } }
  | AggregateCountStage      // { $count: string }
```

### AccumulatorOperators

Operators for `$group` stage accumulators.

```typescript
interface AccumulatorOperators {
  $sum?: string | number     // Sum numeric values
  $avg?: string              // Average numeric values
  $min?: string              // Minimum value
  $max?: string              // Maximum value
  $count?: {}                // Count documents
  $first?: string            // First value in group
  $last?: string             // Last value in group
  $push?: string             // Push values into array
  $addToSet?: string         // Add unique values to set
}
```

---

## Configuration

### KafkaLakeOptions

Main configuration for the client.

```typescript
interface KafkaLakeOptions {
  // Local mode
  localPath?: string                    // Path to .kafkalake directory

  // Cloud mode (Cloudflare Workers)
  bindings?: {
    BUCKET: R2Bucket
    PARTITION: DurableObjectNamespace
    CONSUMER_GROUP: DurableObjectNamespace
  }

  // Remote mode
  endpoint?: string                     // API endpoint URL
  apiKey?: string                       // API key for auth
  serviceFetcher?: ServiceFetcher       // Service binding for worker-to-worker

  // Observability
  observability?: ObservabilityConfig
  timeouts?: TimeoutConfig
  logger?: Logger
  config?: KafkaLakeConfigOverride      // Override internal defaults
}
```

### TimeoutConfig

Per-operation timeout configuration (all values in milliseconds).

```typescript
interface TimeoutConfig {
  produce?: number    // Default: 10,000
  consume?: number    // Default: 30,000
  query?: number      // Default: 60,000
  flush?: number      // Default: 120,000
  connect?: number    // Default: 5,000
}
```

```typescript
const client = createClient({
  timeouts: {
    produce: 15000,
    query: 120000,
  },
})
```

### ObservabilityConfig

```typescript
interface ObservabilityConfig {
  metrics?: Metrics   // Metrics implementation
  tracer?: Tracer     // Tracer implementation
}
```

### ServiceFetcher

Interface for Cloudflare Service Bindings.

```typescript
interface ServiceFetcher {
  fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>
}

// Usage with Cloudflare Service Binding
const client = createClient({
  endpoint: 'http://kafkalake-service',
  serviceFetcher: env.KAFKALAKE_SERVICE,
})
```

### DEFAULT_CONFIG

All internal default configuration values are centralized in `DEFAULT_CONFIG`.

```typescript
import { DEFAULT_CONFIG } from '@dotdo/kafkalake'

DEFAULT_CONFIG.buffer.flushThresholdMessages  // 1000
DEFAULT_CONFIG.retry.maxRetries               // 3
DEFAULT_CONFIG.consumer.autoCommitIntervalMs  // 5000
DEFAULT_CONFIG.streaming.maxSSEMessageSize    // 1MB
DEFAULT_CONFIG.shareGroup.acquisitionTimeoutMs // 30000
```

Override via `KafkaLakeOptions.config`:

```typescript
const client = createClient({
  config: {
    buffer: { flushThresholdMessages: 5000 },
    retry: { maxRetries: 5, baseDelayMs: 200 },
  },
})
```

---

## Errors

KafkaLake provides a structured error hierarchy for different failure modes.

### Error Class Hierarchy

```
KafkaLakeError (base)
  |-- ConsumerError        - Consumer operations
  |-- ProducerError        - Producer operations
  |-- ValidationError      - Input validation
  |-- QueryError           - Query operations
  |-- StreamingError       - Streaming operations
  |-- RetryableError       - Transient failures (retryable)
  |   |-- CircuitBreakerOpenError - Circuit breaker is open
  |-- PermanentError       - Permanent failures (not retryable)
  |   |-- SerializationError - Serialization/deserialization
  |-- SSEParseError        - SSE message parsing
  |-- SSEMessageTooLargeError - SSE message size limit exceeded
  |-- PartialBatchError    - Partial batch failures
```

### KafkaLakeError

Base error class for all KafkaLake errors.

```typescript
class KafkaLakeError extends Error {
  name: 'KafkaLakeError'
}
```

### RetryableError

Error that may succeed on retry (e.g., 503, 429, network timeouts).

```typescript
class RetryableError extends KafkaLakeError {
  statusCode?: number        // HTTP status code
  attempts: number           // Retry attempts made
  isRateLimited: boolean     // Whether rate-limited (429)
  retryAfterMs?: number      // Suggested retry delay
}
```

### PermanentError

Error that should not be retried (e.g., 400, 404, 422).

```typescript
class PermanentError extends KafkaLakeError {
  statusCode?: number   // HTTP status code
  code?: string         // Error code for programmatic handling
}
```

### SSEParseError

Error for SSE stream parse failures.

```typescript
class SSEParseError extends KafkaLakeError {
  rawData: string      // Raw data that failed to parse
  errorCount: number   // Parse errors so far
  maxErrors: number    // Maximum allowed
}
```

### SSEMessageTooLargeError

Prevents memory exhaustion from oversized SSE messages.

```typescript
class SSEMessageTooLargeError extends KafkaLakeError {
  size: number      // Actual message size
  maxSize: number   // Maximum allowed size
}
```

### PartialBatchError

Error for partially failed batch operations.

```typescript
class PartialBatchError extends KafkaLakeError {
  successfulOffsets: bigint[]  // Offsets that succeeded
  failedIndices: number[]      // Indices that failed
  errors: Error[]              // Underlying errors
}
```

### CircuitBreakerOpenError

Thrown when a circuit breaker is preventing requests.

```typescript
class CircuitBreakerOpenError extends RetryableError {
  resetAt: number   // When the circuit will allow requests
}
```

### Share Group Errors

```typescript
class ShareGroupError extends Error { }
class AcquisitionNotFoundError extends ShareGroupError { }
class NotAcquiredByClientError extends ShareGroupError { }
class ClientDisconnectedError extends ShareGroupError { }
class InvalidConfigError extends ShareGroupError { }
```

### Error Handling Example

```typescript
import {
  KafkaLakeError,
  RetryableError,
  PermanentError,
  ValidationError,
} from '@dotdo/kafkalake'

try {
  await client.produce('events', data)
} catch (error) {
  if (error instanceof ValidationError) {
    console.error('Invalid input:', error.message)
  } else if (error instanceof RetryableError) {
    console.warn(`Transient error (attempt ${error.attempts}):`, error.message)
    if (error.retryAfterMs) {
      await sleep(error.retryAfterMs)
    }
  } else if (error instanceof PermanentError) {
    console.error('Permanent failure:', error.message)
  }
}
```

---

## Utilities

### Logging

KafkaLake includes built-in logger implementations.

```typescript
import {
  noopLogger,        // Silent (default)
  consoleLogger,     // Console output
  createNoopLogger,  // Factory for fresh noop instance
  createConsoleLogger, // Factory for fresh console instance
} from '@dotdo/kafkalake'

// Use console logger
const client = createClient({ logger: consoleLogger })
```

### Logger Interface

```typescript
interface Logger {
  debug(message: string, context?: Record<string, unknown>): void
  info(message: string, context?: Record<string, unknown>): void
  warn(message: string, context?: Record<string, unknown>): void
  error(message: string, error?: unknown, context?: Record<string, unknown>): void
}
```

Custom logger example:

```typescript
import pino from 'pino'

const pinoLogger: Logger = {
  debug(msg, ctx) { pino.debug(ctx, msg) },
  info(msg, ctx) { pino.info(ctx, msg) },
  warn(msg, ctx) { pino.warn(ctx, msg) },
  error(msg, err, ctx) { pino.error({ err, ...ctx }, msg) },
}

const client = createClient({ logger: pinoLogger })
```

### Metrics Interface

```typescript
interface Metrics {
  increment(name: string, tags?: Record<string, string>): void
  gauge(name: string, value: number, tags?: Record<string, string>): void
  timing(name: string, durationMs: number, tags?: Record<string, string>): void
  histogram?(name: string, value: number, tags?: Record<string, string>): void
}
```

### Tracer and Span Interfaces

```typescript
interface Tracer {
  startSpan(name: string, options?: {
    attributes?: Record<string, string | number | boolean>
    kind?: string
  }): Span
}

interface Span {
  setAttribute(key: string, value: string | number | boolean): void
  addEvent(name: string, attributes?: Record<string, string | number | boolean>): void
  setStatus(status: 'ok' | 'error' | 'unset', message?: string): void
  end(): void
}
```

### No-op Observability

```typescript
import { noopMetrics, noopTracer, noopSpan } from '@dotdo/kafkalake'

// These perform no operations (used as defaults)
noopMetrics.increment('my.counter')
noopMetrics.timing('my.timing', 42)
```

### Query Utilities

```typescript
import {
  matchesFilter,
  convertToParquetFilter,
  canFullyPushDown,
  estimateSelectivity,
  filterToParquetPredicate,
  canSkipZoneMap,
} from '@dotdo/kafkalake'

// Check if a message matches a filter
const matches = matchesFilter(message, { status: 'active' })

// Check if a filter can be fully pushed down to Parquet
const pushable = canFullyPushDown(filter)
```

### KafkaJS Compatibility

KafkaLake includes a compatibility layer for KafkaJS users:

```typescript
import { KafkaJS, KafkaJSProducer, KafkaJSConsumer } from '@dotdo/kafkalake'
```
