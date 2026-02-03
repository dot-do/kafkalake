# @dotdo/kafkalake - Claude Code Context

## Project Purpose

Kafka reimagined for the lakehouse era. Zero-config local, production-ready on Cloudflare.
Built on @dotdo/deltalake (Delta Lake format foundation).

## Key Concepts

### Simple Mode (Local)
- `.kafkalake/{topic}.parquet` - single file per topic
- Consumer offsets in parquet key-value metadata
- Auto-escalates to partitioned when file > 100MB

### Cloud Mode (Production)
- Partition DOs for coordination/buffering
- R2 for Delta Lake storage
- Consumer groups track offsets per partition

## Core Types

```typescript
// Message shape (always has these fields)
interface KafkaLakeMessage<T> {
  _offset: bigint       // Auto-increment
  _ts: bigint           // Nanosecond timestamp
  _partition: number    // Partition ID
  _key?: Variant        // Optional key
  _value: T             // Payload (Variant encoded)
}
```

## Dependencies

- `@dotdo/deltalake` - Storage, Parquet, Query, CDC
- `hyparquet` - Pure JS Parquet (via deltalake)

## Test Structure

- **Unit**: `tests/unit/` - vitest-pool-workers
- **Integration**: `tests/integration/` - multi-DO setup
- **E2E**: `tests/e2e/` - client against kafkalake.dev API

## Key Files

```
src/
├── client/        # SDK: produce(), consume(), find()
├── partition/     # PartitionDO: buffering, WAL, flush
├── consumer/      # Consumer groups, offset tracking
├── share/         # Share groups (KIP-932 style)
└── local/         # Simple mode: single parquet file
```

## MongoLake Pattern Alignment

Both use identical query syntax:
- `kafka.find('events', { action: 'click' })`
- `db.collection('users').find({ active: true })`

Same predicate pushdown via @dotdo/deltalake/query.

## Testing Patterns

**ACCEPTABLE MOCKS:**
- TCP socket mocks (tests/unit/wire-protocol/tcp-server.test.ts) - can't test TCP without mocking
- Observability noop implementations - valid unit tests
- Message factories (createTestMessage, etc.) - helpers not mocks
- vi.fn() for testing callbacks were invoked with correct args

**NOT ACCEPTABLE:**
- Mocking real implementations that exist (ConsumerGroupDO, LocalKafkaLake)
- vi.fn() for user callbacks when simple functions work
- fetch mocks when mock-api-server provides real HTTP

**PREFERRED PATTERNS:**
- Use tests/lib/do-helpers.ts for DO stub creation
- Use tests/lib/mock-api-server.ts for E2E HTTP testing
- Use tests/lib/test-utils.ts factories for test data
