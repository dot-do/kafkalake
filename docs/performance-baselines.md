# Performance Baselines for KafkaLake

This document defines performance baselines and targets for KafkaLake operations. These baselines serve as regression detection and documentation of expected performance characteristics.

## 1. Methodology

### Test Environment

**Local (Node.js)**
- Environment: Vitest with Node.js runtime
- Configuration: `vitest.performance.config.ts`
- Pool: Single fork (`pool: 'forks'`, `singleFork: true`)
- Isolation: Each test file runs in isolation
- Timeout: 120 seconds per test
- Storage: In-memory LocalKafkaLake (`persist: false`)

**Cloud (Cloudflare Workers)**
- Environment: `vitest-pool-workers` (workerd runtime)
- Storage: Durable Objects + R2 (Delta Lake format)
- Configuration: `vitest.config.ts` (default)

### Measurement Tools

**Custom Timing Utilities**
```typescript
// Basic timing measurement
async function measureTime<T>(fn: () => Promise<T>): Promise<{ result: T; durationMs: number }> {
  const start = performance.now()
  const result = await fn()
  const end = performance.now()
  return { result, durationMs: end - start }
}

// Latency percentile measurement with warmup
async function measureLatencies(
  fn: () => Promise<void>,
  iterations: number,
  warmupIterations = 5,
): Promise<LatencyStats>
```

**Vitest Benchmarks**
- Located in `tests/performance/`
- Run with `npm run test:performance`
- Verbose reporter for timing output

### Statistical Approach

All performance measurements include:

| Metric | Description |
|--------|-------------|
| **P50** | Median latency (50th percentile) |
| **P95** | 95th percentile latency |
| **P99** | 99th percentile latency (tail latency) |
| **Min** | Minimum observed latency |
| **Max** | Maximum observed latency |
| **Avg** | Arithmetic mean |

Warmup phase (5 iterations by default) is excluded from statistics to eliminate cold-start noise.

---

## 2. Produce Performance

### Targets

| Operation | Local Target | Cloud Target | Notes |
|-----------|--------------|--------------|-------|
| Single message latency | <10ms | <50ms | P99 threshold: 50ms |
| Sequential 1000 msgs | <5,000ms | - | ~200 msg/sec |
| Batched 1000 msgs (10x100) | <2,000ms | - | ~500 msg/sec |
| Large message (500KB) | <500ms | - | Single message |
| Concurrent 5 producers (200 msgs each) | <3,000ms | - | 1000 total msgs |

### Current Baselines (Local Node.js)

Based on test run output:

```
Sequential produce 1000 messages: 5.79ms
Average per message: 0.006ms

Batched produce 1000 messages (10 batches of 100): 0.44ms
Average per batch: 0.044ms
Average per message: 0.000ms

Large message produce (500KB): 1.27ms

5 concurrent producers (200 msgs each): 2.94ms
Throughput: 339,823 msgs/sec
```

### Latency Percentiles

| Operation | P50 | P95 | P99 | Target P99 |
|-----------|-----|-----|-----|------------|
| Produce single message | <1ms | <5ms | <50ms | 50ms |

### Batch vs Sequential Comparison

```
Sequential 100 messages: 0.27ms
Batched 100 messages: 0.05ms
Batch speedup: ~6x
```

**Recommendation**: Use `produceMany()` for bulk operations to achieve 5-10x throughput improvement.

---

## 3. Consume Performance

### Targets

| Operation | Local Target | Cloud Target | Notes |
|-----------|--------------|--------------|-------|
| Single fetch latency | <10ms | <50ms | P99 threshold: 50ms |
| Consume 1000 msgs | <1,000ms | - | >1,000 msg/sec |
| Streaming throughput | >10,000 msg/sec | - | No memory spike |
| Consumer group consume | <100ms | - | For 100 messages |

### Current Baselines (Local Node.js)

```
Consume 1000 messages: 0.38ms
Throughput: 2,648,712 msgs/sec

Consume with filter: 0.94ms
Filtered count: 100

Consumer group consume 100 messages: 53.59ms

5 concurrent consumers (different topics): 0.15ms
Total messages consumed: 500
```

### Streaming Performance

```
Stream 10000 messages: ~10ms
Throughput: >1,000,000 msgs/sec
Memory increase during stream: <100MB
```

### Latency Percentiles

| Operation | P50 | P95 | P99 | Target P99 |
|-----------|-----|-----|-----|------------|
| Consume single message | <1ms | <10ms | <50ms | 50ms |

---

## 4. Query Performance

### Targets

| Operation | Local Target | Notes |
|-----------|--------------|-------|
| `find()` no filter (1000 msgs) | <500ms | Full scan |
| `find()` with equality filter | <1,000ms | Pushdown-eligible |
| `find()` with comparison filter | <1,000ms | Pushdown-eligible |
| `find()` with $regex filter | <5,000ms | Non-pushdown |
| `aggregate()` with $group | <2,000ms | 1000 messages |
| `aggregate()` $match + $group + $sort | <2,000ms | Complex pipeline |

### Current Baselines (Local Node.js)

```
find() no filter on 1000 messages: 0.22ms
find() with equality filter: 0.47ms (250 results)
find() with comparison filter ($gte): 0.84ms
aggregate() with $group on 1000 messages: 2.69ms
aggregate() $match + $group: 1.31ms
```

### Filter Strategy Comparison (5000 messages)

| Strategy | Duration | Results | Relative to Baseline |
|----------|----------|---------|---------------------|
| No filter (baseline) | ~1ms | 5000 | 1.0x |
| Simple equality (pushdown) | ~1ms | 1000 | ~1.0x |
| Range $gte (pushdown) | ~1ms | ~2500 | ~1.0x |
| $in 3 values (non-pushdown) | ~2ms | 3000 | ~2.0x |
| $regex (non-pushdown) | ~3ms | 5000 | ~3.0x |
| Skip/limit | ~0.5ms | 1000 | ~0.5x |

### Latency Percentiles

| Operation | P50 | P95 | P99 | Target P99 |
|-----------|-----|-----|-----|------------|
| `find()` with filter | <1ms | <10ms | <100ms | 100ms |
| `aggregate()` pipeline | <5ms | <50ms | <200ms | 200ms |

### Predicate Pushdown Notes

**Pushdown-Eligible Filters** (fastest path):
- Simple equality: `{ category: 'electronics' }`
- Range comparisons: `{ price: { $gte: 50 } }`
- Combined conditions: `{ category: 'electronics', active: true }`

**Non-Pushdown Filters** (require full scan):
- Regex: `{ email: { $regex: '^user\\d+@' } }`
- $in with many values: `{ status: { $in: ['a', 'b', 'c', ...] } }`
- Negation: `{ type: { $ne: 'admin' } }`

---

## 5. Wire Protocol Performance

### Architecture

```
KafkaJS Client -> TCP -> Bun Proxy -> HTTP -> KafkaLake Backend
```

### Targets

| Metric | Target | Notes |
|--------|--------|-------|
| TCP roundtrip overhead vs HTTP | <5ms additional | Protocol translation |
| Connection setup | <100ms | Initial handshake |
| Message serialization | <1ms | Kafka binary format |

### Current Status

Wire protocol tests are functional but streaming consumer tests have timing issues in the test environment. The wire protocol adds minimal overhead for produce operations:

```
Wire protocol produce -> HTTP backend verification: <30,000ms (includes setup)
```

**Note**: Streaming consumer timing through the wire protocol proxy is inconsistent, making precise latency measurements difficult. The wire protocol is optimized for compatibility with KafkaJS clients rather than raw performance.

---

## 6. Scale Performance

### High Partition Count

| Operation | Partitions | Consumers | Target |
|-----------|------------|-----------|--------|
| Hash partitioner routing | 128 | - | <200ms for 10,000 keys |
| Round-robin distribution | 256 | - | <100ms for 10,000 msgs |
| Rebalance | 128 | 10 | <100ms |
| Rebalance | 1024 | 20 | <500ms |
| Rebalance | 200 | 50 | <200ms |
| Rebalance | 500 | 100 | <500ms |

### Current Baselines

```
Hash partitioner: 10000 keys across 128 partitions: <50ms
Round-robin: 10000 messages across 256 partitions: <20ms
Rebalance 128 partitions across 10 consumers: <5ms
Rebalance 1024 partitions across 20 consumers: <10ms
```

### High Volume Throughput

| Operation | Volume | Target |
|-----------|--------|--------|
| Batch produce | 50,000 msgs | <30,000ms |
| Consume all | 50,000 msgs | <15,000ms |
| Find with filter | 50,000 msgs | <30,000ms |
| Aggregate | 50,000 msgs | <30,000ms |

**Note**: Some high-volume tests currently have issues with message counting due to internal limits. Targets are conservative for CI environments.

---

## 7. Memory and Resource Usage

### Targets

| Scenario | Memory Target | Notes |
|----------|---------------|-------|
| Produce 10,000 messages | <100MB increase | Batch production |
| Stream 10,000 messages | <50MB increase | No buffering all in memory |
| Filtered stream (10% match) | <30MB increase | Early termination |

### Current Behavior

The streaming API (`find()`, `consume()`) yields messages one at a time without buffering the entire result set, enabling efficient processing of large datasets.

---

## 8. Configuration Thresholds

These thresholds are defined in `tests/performance/baseline.test.ts`:

```typescript
const THRESHOLDS = {
  // Produce
  SEQUENTIAL_PRODUCE_1000_MS: 5000,
  BATCHED_PRODUCE_1000_MS: 2000,
  LARGE_MESSAGE_PRODUCE_MS: 500,

  // Consume
  CONSUME_1000_MS: 1000,

  // Query
  FIND_NO_FILTER_1000_MS: 500,
  FIND_WITH_FILTER_1000_MS: 1000,
  AGGREGATE_GROUP_1000_MS: 2000,

  // Concurrency
  CONCURRENT_PRODUCERS_MS: 3000,
  CONCURRENT_CONSUMERS_MS: 3000,

  // Memory/Streaming
  STREAM_10000_MS: 30000,

  // P99 Latency
  PRODUCE_SINGLE_P99_MS: 50,
  CONSUME_SINGLE_P99_MS: 50,
  FIND_FILTERED_P99_MS: 100,
  AGGREGATE_PIPELINE_P99_MS: 200,
}
```

---

## 9. Running Performance Tests

```bash
# Run all performance tests
npm run test:performance

# Run with verbose output
NODE_OPTIONS='--max-old-space-size=8192' vitest run \
  --config vitest.performance.config.ts \
  --reporter=verbose

# Run specific test file
npm run test:performance -- baseline.test.ts
```

### Test Files

| File | Focus |
|------|-------|
| `tests/performance/baseline.test.ts` | Core operations, latency percentiles |
| `tests/performance/scale.test.ts` | High partition count, large consumer groups |
| `tests/performance/predicate-pushdown-perf.test.ts` | Filter strategy comparison |

---

## 10. Monitoring and Regression Detection

### CI Integration

Performance tests run as part of the test suite. Tests fail if any operation exceeds its threshold.

### Baseline Updates

When optimizations are made:
1. Run performance tests multiple times to verify improvement
2. Update threshold constants in test files
3. Update this document with new baselines
4. Document the optimization in commit message

### Performance Degradation

If performance regresses:
1. Identify the commit that caused regression
2. Profile the affected code path
3. Either fix the regression or update thresholds with justification

---

## Appendix: Environment Considerations

### CI vs Local

CI environments typically show 2-5x slower performance than local development machines. Thresholds are set conservatively to pass in CI.

### Memory Constraints

The `--max-old-space-size=8192` flag ensures sufficient heap for high-volume tests.

### Isolation

Tests run sequentially (`maxConcurrency: 1`, `fileParallelism: false`) to avoid interference between timing measurements.
