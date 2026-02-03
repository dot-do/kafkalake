# @dotdo/kafkalake

Kafka reimagined for the lakehouse era - built on Delta Lake and Cloudflare primitives.

## Overview

KafkaLake provides a Kafka-compatible API with:

- **Simple Local Mode**: `.kafkalake/{topic}.parquet` - zero config, instant queryability
- **Cloud Mode**: Durable Objects + R2 with Delta Lake format
- **MongoDB-Style Queries**: `find({ action: 'purchase', amount: { $gte: 100 } })`
- **SQL Escape Hatch**: DuckDB-compatible queries
- **Share Groups**: Per-message ACK (inspired by Kafka KIP-932)

## Quick Start

```typescript
import { kafka } from '@dotdo/kafkalake'

// Zero config - just works!
await kafka.produce('events', { user: 'alice', action: 'click' })
await kafka.produce('events', { user: 'bob', action: 'purchase', amount: 99 })

// Query with MongoDB operators (predicate pushdown!)
const purchases = await kafka.find('events', {
  action: 'purchase',
  amount: { $gte: 50 }
})

// Or consume as stream
for await (const msg of kafka.consume('events')) {
  console.log(msg)
}

// SQL escape hatch
const stats = await kafka.sql(`
  SELECT action, COUNT(*) as count, SUM(amount) as total
  FROM events
  GROUP BY action
`)
```

## Local Files

```
.kafkalake/
├── events.parquet      # Simple mode: one file per topic
└── _metadata/
    └── consumer-groups/
        └── my-app.json
```

Query with any tool:
```bash
duckdb -c "SELECT * FROM '.kafkalake/events.parquet' WHERE action = 'purchase'"
```

## Architecture

```
Producers (HTTP / SDK / Kafka Protocol)
    ↓
Cloudflare Worker (routing, auth, protocol)
    ↓
Partition DOs (buffering, WAL, offset tracking)
    ↓
R2 + Delta Lake (_delta_log/ + Parquet files)
    ↓
Query (DuckDB, Spark, Trino via Delta Lake)
```

## API

### Topic Operations

```typescript
const events = kafka.topic<Event>('events')

// Write
await events.produce({ type: 'click', user: 'alice' })
await events.produceMany([...messages])

// Query (batch - predicate pushdown)
await events.find({ type: 'click' }).toArray()
await events.findOne({ _offset: 12345n })
await events.aggregate([...pipeline])
await events.count({ action: 'purchase' })

// Stream (consume - offset tracking)
await events.consume({ filter: { action: 'purchase' } })
await events.tail({ follow: true })  // like tail -f
```

### Consumer Groups

```typescript
const consumer = kafka.consumer({ groupId: 'my-app' })
await consumer.subscribe({ topics: ['events'] })

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    await process(message)
  }
})
```

### Share Groups (Per-Message ACK)

```typescript
const share = kafka.shareGroup({ groupId: 'workers' })

const batch = await share.acquire({ maxMessages: 10 })
for (const msg of batch) {
  try {
    await process(msg)
    await share.accept(msg.offset)
  } catch (e) {
    if (e.retryable) {
      await share.release(msg.offset)  // Retry later
    } else {
      await share.reject(msg.offset)   // Send to DLQ
    }
  }
}
```

## Comparison

| Aspect | Traditional Kafka | KafkaLake |
|--------|------------------|-----------|
| Setup | Docker + ZK/KRaft | `npm install` |
| Local Dev | Complex compose | Zero config |
| Analytics | Separate ETL | Direct SQL query |
| Data Format | Kafka internal | Standard Parquet |
| Cost | Server + storage | Pay per use |

## Testing

```bash
npm run test:unit        # vitest-pool-workers (miniflare)
npm run test:integration # multi-worker miniflare
npm run test:e2e         # against kafkalake.dev
```
