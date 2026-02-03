/**
 * Performance Baseline Tests for KafkaLake
 *
 * These tests establish baseline performance measurements for core operations.
 * They serve as regression detection and documentation of expected performance.
 *
 * Note: Performance varies by environment. These thresholds are conservative
 * baselines that should pass on most systems. CI environments may be slower.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'
import type { KafkaLakeMessage } from '../../src/types.js'
import { uniqueTestId } from '../lib/unique-id.js'

// Performance thresholds (conservative for CI environments)
const THRESHOLDS = {
  // 1000 sequential produces in < 5 seconds
  SEQUENTIAL_PRODUCE_1000_MS: 5000,
  // 1000 batched produces (in 10 batches of 100) in < 2 seconds
  BATCHED_PRODUCE_1000_MS: 2000,
  // Large message (500KB) produce in < 500ms
  LARGE_MESSAGE_PRODUCE_MS: 500,
  // Consume 1000 messages in < 1 second
  CONSUME_1000_MS: 1000,
  // find() on 1000 messages in < 500ms
  FIND_NO_FILTER_1000_MS: 500,
  // find() with filter in < 1 second
  FIND_WITH_FILTER_1000_MS: 1000,
  // aggregate() with $group in < 2 seconds
  AGGREGATE_GROUP_1000_MS: 2000,
  // 5 concurrent producers should complete in < 3 seconds
  CONCURRENT_PRODUCERS_MS: 3000,
  // 5 concurrent consumers should complete in < 3 seconds
  CONCURRENT_CONSUMERS_MS: 3000,
  // 10000 messages without memory spike (baseline check)
  STREAM_10000_MS: 30000,

  // P99 latency thresholds (conservative for CI environments)
  PRODUCE_SINGLE_P99_MS: 50,
  CONSUME_SINGLE_P99_MS: 50,
  FIND_FILTERED_P99_MS: 100,
  AGGREGATE_PIPELINE_P99_MS: 200,
}

/**
 * Helper to measure execution time
 */
async function measureTime<T>(fn: () => Promise<T>): Promise<{ result: T; durationMs: number }> {
  const start = performance.now()
  const result = await fn()
  const end = performance.now()
  return { result, durationMs: end - start }
}

/**
 * Latency percentile statistics
 */
interface LatencyStats {
  p50: number
  p95: number
  p99: number
  min: number
  max: number
  avg: number
}

/**
 * Measure latency percentiles by running a function multiple times.
 * Includes a warmup phase to eliminate cold-start noise.
 */
async function measureLatencies(
  fn: () => Promise<void>,
  iterations: number,
  warmupIterations = 5,
): Promise<LatencyStats> {
  // Warmup phase - discard these timings
  for (let i = 0; i < warmupIterations; i++) {
    await fn()
  }

  const latencies: number[] = []

  for (let i = 0; i < iterations; i++) {
    const start = performance.now()
    await fn()
    const end = performance.now()
    latencies.push(end - start)
  }

  latencies.sort((a, b) => a - b)

  const sum = latencies.reduce((acc, val) => acc + val, 0)
  const percentile = (p: number) => {
    const index = Math.ceil((p / 100) * latencies.length) - 1
    return latencies[Math.max(0, index)]
  }

  return {
    p50: percentile(50),
    p95: percentile(95),
    p99: percentile(99),
    min: latencies[0],
    max: latencies[latencies.length - 1],
    avg: sum / latencies.length,
  }
}

/**
 * Format latency stats for console output
 */
function formatLatencyStats(label: string, stats: LatencyStats): string {
  return [
    `${label}:`,
    `  min=${stats.min.toFixed(3)}ms  avg=${stats.avg.toFixed(3)}ms  max=${stats.max.toFixed(3)}ms`,
    `  p50=${stats.p50.toFixed(3)}ms  p95=${stats.p95.toFixed(3)}ms  p99=${stats.p99.toFixed(3)}ms`,
  ].join('\n')
}

/**
 * Generate a large payload of approximately the specified size
 */
function generateLargePayload(sizeBytes: number): { data: string; metadata: { size: number } } {
  // Generate string of approximately the target size
  // Each character in a string is roughly 1-2 bytes in UTF-8
  const data = 'x'.repeat(sizeBytes)
  return { data, metadata: { size: sizeBytes } }
}

describe('Performance Baseline Tests', () => {
  let kafka: LocalKafkaLake

  beforeEach(() => {
    LocalStorage.clearAllInstances()
    kafka = new LocalKafkaLake({ persist: false })
  })

  afterEach(() => {
    LocalStorage.clearAllInstances()
  })

  // ===========================================================================
  // 1. PRODUCE PERFORMANCE
  // ===========================================================================

  describe('Produce Performance', () => {
    it('should produce 1000 messages sequentially within threshold', async () => {
      const topic = 'perf-sequential-produce'

      const { durationMs } = await measureTime(async () => {
        for (let i = 0; i < 1000; i++) {
          await kafka.produce(topic, { index: i, timestamp: Date.now() })
        }
      })

      console.log(`Sequential produce 1000 messages: ${durationMs.toFixed(2)}ms`)
      console.log(`Average per message: ${(durationMs / 1000).toFixed(3)}ms`)

      expect(durationMs).toBeLessThan(THRESHOLDS.SEQUENTIAL_PRODUCE_1000_MS)

      // Verify all messages were produced
      let count = 0
      for await (const _msg of kafka.find(topic)) {
        count++
      }
      expect(count).toBe(1000)
    })

    it('should produce 1000 messages in batches of 100 within threshold', async () => {
      const topic = 'perf-batched-produce'

      const { durationMs } = await measureTime(async () => {
        for (let batch = 0; batch < 10; batch++) {
          const messages = Array.from({ length: 100 }, (_, i) => ({
            index: batch * 100 + i,
            batch,
            timestamp: Date.now(),
          }))
          await kafka.produceMany(topic, messages)
        }
      })

      console.log(`Batched produce 1000 messages (10 batches of 100): ${durationMs.toFixed(2)}ms`)
      console.log(`Average per batch: ${(durationMs / 10).toFixed(3)}ms`)
      console.log(`Average per message: ${(durationMs / 1000).toFixed(3)}ms`)

      expect(durationMs).toBeLessThan(THRESHOLDS.BATCHED_PRODUCE_1000_MS)

      // Verify all messages were produced
      let count = 0
      for await (const _msg of kafka.find(topic)) {
        count++
      }
      expect(count).toBe(1000)
    })

    it('should handle large message (500KB) within threshold', async () => {
      const topic = 'perf-large-message'
      const largePayload = generateLargePayload(500 * 1024) // 500KB

      const { durationMs } = await measureTime(async () => {
        await kafka.produce(topic, largePayload)
      })

      console.log(`Large message produce (500KB): ${durationMs.toFixed(2)}ms`)

      expect(durationMs).toBeLessThan(THRESHOLDS.LARGE_MESSAGE_PRODUCE_MS)

      // Verify message was produced and can be read back
      const msg = await kafka.findOne<typeof largePayload>(topic)
      expect(msg).not.toBeNull()
      expect(msg!._value.data.length).toBe(500 * 1024)
    })

    it('should compare sequential vs batched produce performance', async () => {
      const topicSeq = 'perf-compare-sequential'
      const topicBatch = 'perf-compare-batched'

      // Sequential
      const sequentialTime = await measureTime(async () => {
        for (let i = 0; i < 100; i++) {
          await kafka.produce(topicSeq, { index: i })
        }
      })

      // Batched
      const batchedTime = await measureTime(async () => {
        const messages = Array.from({ length: 100 }, (_, i) => ({ index: i }))
        await kafka.produceMany(topicBatch, messages)
      })

      console.log(`Sequential 100 messages: ${sequentialTime.durationMs.toFixed(2)}ms`)
      console.log(`Batched 100 messages: ${batchedTime.durationMs.toFixed(2)}ms`)
      console.log(`Batch speedup: ${(sequentialTime.durationMs / batchedTime.durationMs).toFixed(2)}x`)

      // Batched should generally be faster (at least not significantly slower)
      // We allow some variance since system load can affect this
      // Add 5ms tolerance since both can be sub-millisecond in local mode
      expect(batchedTime.durationMs).toBeLessThan(sequentialTime.durationMs * 2 + 5)
    })
  })

  // ===========================================================================
  // 2. CONSUME PERFORMANCE
  // ===========================================================================

  describe('Consume Performance', () => {
    beforeEach(async () => {
      // Pre-populate topic with 1000 messages
      const messages = Array.from({ length: 1000 }, (_, i) => ({
        index: i,
        category: i % 10 === 0 ? 'special' : 'normal',
        value: Math.random() * 1000,
        timestamp: Date.now(),
      }))
      await kafka.produceMany('perf-consume', messages)
    })

    it('should consume 1000 messages within threshold', async () => {
      const consumed: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        for await (const msg of kafka.consume('perf-consume')) {
          consumed.push(msg)
        }
      })

      console.log(`Consume 1000 messages: ${durationMs.toFixed(2)}ms`)
      console.log(`Throughput: ${(1000 / (durationMs / 1000)).toFixed(0)} msgs/sec`)

      expect(durationMs).toBeLessThan(THRESHOLDS.CONSUME_1000_MS)
      expect(consumed).toHaveLength(1000)
    })

    it('should consume with filtering within threshold', async () => {
      const consumed: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        for await (const msg of kafka.find('perf-consume', { category: 'special' })) {
          consumed.push(msg)
        }
      })

      console.log(`Consume with filter: ${durationMs.toFixed(2)}ms`)
      console.log(`Filtered count: ${consumed.length}`)

      expect(durationMs).toBeLessThan(THRESHOLDS.FIND_WITH_FILTER_1000_MS)
      // Should have ~100 special messages (1000 / 10)
      expect(consumed.length).toBe(100)
    })

    it('should consume with consumer groups', async () => {
      const topic = 'perf-consume-group'
      const messages = Array.from({ length: 100 }, (_, i) => ({ index: i }))
      await kafka.produceMany(topic, messages)

      const consumed: KafkaLakeMessage[] = []
      const groupId = 'perf-test-group'

      const { durationMs } = await measureTime(async () => {
        const iterator = kafka.consumeIterator(topic, {
          groupId,
          fromBeginning: true,
          maxWaitMs: 50,
        })

        for await (const msg of iterator) {
          consumed.push(msg)
        }
      })

      console.log(`Consumer group consume 100 messages: ${durationMs.toFixed(2)}ms`)
      expect(consumed).toHaveLength(100)
    })
  })

  // ===========================================================================
  // 3. QUERY PERFORMANCE
  // ===========================================================================

  describe('Query Performance', () => {
    beforeEach(async () => {
      // Pre-populate topic with 1000 messages
      const messages = Array.from({ length: 1000 }, (_, i) => ({
        index: i,
        category: ['electronics', 'clothing', 'food', 'books'][i % 4],
        price: Math.round(Math.random() * 1000) / 10,
        active: i % 2 === 0,
        timestamp: Date.now(),
      }))
      await kafka.produceMany('perf-query', messages)
    })

    it('should find() with no filter within threshold', async () => {
      const results: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        for await (const msg of kafka.find('perf-query')) {
          results.push(msg)
        }
      })

      console.log(`find() no filter on 1000 messages: ${durationMs.toFixed(2)}ms`)

      expect(durationMs).toBeLessThan(THRESHOLDS.FIND_NO_FILTER_1000_MS)
      expect(results).toHaveLength(1000)
    })

    it('should find() with equality filter within threshold', async () => {
      const results: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        for await (const msg of kafka.find('perf-query', { category: 'electronics' })) {
          results.push(msg)
        }
      })

      console.log(`find() with equality filter: ${durationMs.toFixed(2)}ms`)
      console.log(`Matching results: ${results.length}`)

      expect(durationMs).toBeLessThan(THRESHOLDS.FIND_WITH_FILTER_1000_MS)
      // Should have ~250 electronics (1000 / 4 categories)
      expect(results.length).toBe(250)
    })

    it('should find() with comparison filter within threshold', async () => {
      const results: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        for await (const msg of kafka.find('perf-query', { price: { $gte: 50 } })) {
          results.push(msg)
        }
      })

      console.log(`find() with comparison filter ($gte): ${durationMs.toFixed(2)}ms`)
      console.log(`Matching results: ${results.length}`)

      expect(durationMs).toBeLessThan(THRESHOLDS.FIND_WITH_FILTER_1000_MS)
      // Results depend on random distribution, just verify it runs
      expect(results.length).toBeGreaterThan(0)
    })

    it('should aggregate() with $group within threshold', async () => {
      const { result, durationMs } = await measureTime(async () => {
        return kafka.aggregate('perf-query', [
          { $group: { _id: '$category', total: { $sum: '$price' }, count: { $count: {} } } },
          { $sort: { total: -1 } },
        ])
      })

      console.log(`aggregate() with $group on 1000 messages: ${durationMs.toFixed(2)}ms`)
      console.log(`Groups: ${result.length}`)

      expect(durationMs).toBeLessThan(THRESHOLDS.AGGREGATE_GROUP_1000_MS)
      expect(result).toHaveLength(4) // 4 categories
    })

    it('should aggregate() with $match + $group within threshold', async () => {
      const { result, durationMs } = await measureTime(async () => {
        return kafka.aggregate('perf-query', [
          { $match: { active: true } },
          { $group: { _id: '$category', avgPrice: { $avg: '$price' }, count: { $count: {} } } },
        ])
      })

      console.log(`aggregate() $match + $group: ${durationMs.toFixed(2)}ms`)
      console.log(`Groups: ${result.length}`)

      expect(durationMs).toBeLessThan(THRESHOLDS.AGGREGATE_GROUP_1000_MS)
      // Due to how data is generated (i % 4 for category, i % 2 === 0 for active):
      // - electronics (i % 4 === 0): all even indices -> all active
      // - clothing (i % 4 === 1): all odd indices -> none active
      // - food (i % 4 === 2): all even indices -> all active
      // - books (i % 4 === 3): all odd indices -> none active
      // So only 2 categories have active items
      expect(result).toHaveLength(2)

      // Total active items across all groups should be 500 (half of 1000)
      const totalCount = result.reduce((sum, group) => sum + (group.count as number), 0)
      expect(totalCount).toBe(500)
    })

    it('should compare find() performance with and without filter', async () => {
      // No filter
      const noFilterResults: KafkaLakeMessage[] = []
      const noFilterTime = await measureTime(async () => {
        for await (const msg of kafka.find('perf-query')) {
          noFilterResults.push(msg)
        }
      })

      // With filter
      const withFilterResults: KafkaLakeMessage[] = []
      const withFilterTime = await measureTime(async () => {
        for await (const msg of kafka.find('perf-query', { category: 'electronics' })) {
          withFilterResults.push(msg)
        }
      })

      console.log(`No filter: ${noFilterTime.durationMs.toFixed(2)}ms (${noFilterResults.length} results)`)
      console.log(`With filter: ${withFilterTime.durationMs.toFixed(2)}ms (${withFilterResults.length} results)`)

      // Document the overhead of filtering
      const overhead = withFilterTime.durationMs - noFilterTime.durationMs
      console.log(`Filter overhead: ${overhead.toFixed(2)}ms`)
    })
  })

  // ===========================================================================
  // 4. CONCURRENCY
  // ===========================================================================

  describe('Concurrency', () => {
    it('should handle 5 concurrent producers without issues', async () => {
      const topics = ['conc-prod-0', 'conc-prod-1', 'conc-prod-2', 'conc-prod-3', 'conc-prod-4']
      const messagesPerProducer = 200

      const { durationMs } = await measureTime(async () => {
        const producers = topics.map(async (topic, producerIndex) => {
          for (let i = 0; i < messagesPerProducer; i++) {
            await kafka.produce(topic, {
              producer: producerIndex,
              messageIndex: i,
              timestamp: Date.now(),
            })
          }
        })

        await Promise.all(producers)
      })

      console.log(`5 concurrent producers (200 msgs each): ${durationMs.toFixed(2)}ms`)
      console.log(`Total messages: ${5 * messagesPerProducer}`)
      console.log(`Throughput: ${((5 * messagesPerProducer) / (durationMs / 1000)).toFixed(0)} msgs/sec`)

      expect(durationMs).toBeLessThan(THRESHOLDS.CONCURRENT_PRODUCERS_MS)

      // Verify all messages were produced
      for (let i = 0; i < topics.length; i++) {
        let count = 0
        for await (const _msg of kafka.find(topics[i])) {
          count++
        }
        expect(count).toBe(messagesPerProducer)
      }
    })

    it('should handle 5 concurrent consumers reading different topics', async () => {
      // Test concurrent consumers on different topics (no contention)
      // This tests parallel I/O without consumer group coordination complexity
      const topics = Array.from({ length: 5 }, (_, i) => `conc-consume-${i}`)
      const messagesPerTopic = 100

      // Pre-populate topics
      for (const topic of topics) {
        const messages = Array.from({ length: messagesPerTopic }, (_, i) => ({ index: i }))
        await kafka.produceMany(topic, messages)
      }

      const consumed = new Map<number, number[]>() // consumerIndex -> messageIndices

      const { durationMs } = await measureTime(async () => {
        const consumers = topics.map(async (topic, consumerIndex) => {
          const indices: number[] = []
          for await (const msg of kafka.find<{ index: number }>(topic)) {
            indices.push(msg._value.index)
          }
          consumed.set(consumerIndex, indices)
        })

        await Promise.all(consumers)
      })

      console.log(`5 concurrent consumers (different topics): ${durationMs.toFixed(2)}ms`)

      // Collect all consumed indices
      const allConsumed: number[] = []
      for (const [consumerIndex, indices] of consumed) {
        console.log(`  Consumer ${consumerIndex}: ${indices.length} messages`)
        allConsumed.push(...indices)
        // Each consumer should have consumed all messages from its topic
        expect(indices.length).toBe(messagesPerTopic)
      }

      console.log(`Total messages consumed: ${allConsumed.length}`)

      // Total should be 500 messages (5 topics * 100 messages)
      expect(allConsumed.length).toBe(5 * messagesPerTopic)

      expect(durationMs).toBeLessThan(THRESHOLDS.CONCURRENT_CONSUMERS_MS)
    })

    it('should handle consumer group coordination (sequential consumers)', async () => {
      // Test consumer group coordination by having sequential consumers
      // Each consumer continues where the previous left off
      const topic = 'conc-consume-group'
      const totalMessages = 100
      const messages = Array.from({ length: totalMessages }, (_, i) => ({ index: i }))
      await kafka.produceMany(topic, messages)

      const groupId = 'sequential-consumer-group'
      const allConsumed: number[] = []

      const { durationMs } = await measureTime(async () => {
        // Consumer 1: consume first half
        const iter1 = kafka.consumeIterator<{ index: number }>(topic, {
          groupId,
          fromBeginning: true,
          maxWaitMs: 50,
          maxBatchSize: 10,
        })

        let count = 0
        for await (const msg of iter1) {
          allConsumed.push(msg._value.index)
          count++
          if (count >= 50) break // Stop after 50 messages
        }

        // Consumer 2: consume remaining
        const iter2 = kafka.consumeIterator<{ index: number }>(topic, {
          groupId,
          maxWaitMs: 50,
          maxBatchSize: 10,
        })

        for await (const msg of iter2) {
          allConsumed.push(msg._value.index)
        }
      })

      console.log(`Consumer group sequential consumption: ${durationMs.toFixed(2)}ms`)
      console.log(`Total messages consumed: ${allConsumed.length}`)

      // All messages should be consumed exactly once
      const sortedConsumed = allConsumed.sort((a, b) => a - b)
      const expected = Array.from({ length: totalMessages }, (_, i) => i)

      expect(sortedConsumed).toEqual(expected)
    })

    it('should handle mixed concurrent reads and writes', async () => {
      const topic = 'conc-mixed'

      // Pre-populate with some messages
      const initialMessages = Array.from({ length: 50 }, (_, i) => ({ phase: 'initial', index: i }))
      await kafka.produceMany(topic, initialMessages)

      const produced: number[] = []
      const consumed: number[] = []

      const { durationMs } = await measureTime(async () => {
        await Promise.all([
          // Producer
          (async () => {
            for (let i = 0; i < 100; i++) {
              const { offset } = await kafka.produce(topic, { phase: 'concurrent', index: i })
              produced.push(Number(offset))
            }
          })(),
          // Consumer (reads what's available)
          (async () => {
            for await (const msg of kafka.find(topic)) {
              consumed.push(Number(msg._offset))
            }
          })(),
        ])
      })

      console.log(`Mixed concurrent read/write: ${durationMs.toFixed(2)}ms`)
      console.log(`Produced: ${produced.length}, Consumed: ${consumed.length}`)

      // All produced messages should exist
      expect(produced.length).toBe(100)

      // Consumer should have read at least the initial messages
      // (may or may not see all concurrent produces due to timing)
      expect(consumed.length).toBeGreaterThanOrEqual(50)
    })
  })

  // ===========================================================================
  // 5. MEMORY / STREAMING
  // ===========================================================================

  describe('Memory and Streaming', () => {
    it('should produce 10000 messages without memory issues', async () => {
      const topic = 'perf-memory-produce'

      // Record initial memory (if available)
      const initialMemory = typeof process !== 'undefined' ? process.memoryUsage?.().heapUsed : null

      const { durationMs } = await measureTime(async () => {
        // Produce in batches to avoid overwhelming
        for (let batch = 0; batch < 100; batch++) {
          const messages = Array.from({ length: 100 }, (_, i) => ({
            batch,
            index: i,
            data: `Message ${batch * 100 + i}`,
          }))
          await kafka.produceMany(topic, messages)
        }
      })

      const finalMemory = typeof process !== 'undefined' ? process.memoryUsage?.().heapUsed : null

      console.log(`Produce 10000 messages: ${durationMs.toFixed(2)}ms`)
      if (initialMemory && finalMemory) {
        const memoryIncreaseMB = (finalMemory - initialMemory) / 1024 / 1024
        console.log(`Memory increase: ${memoryIncreaseMB.toFixed(2)}MB`)
        // Memory increase should be reasonable (less than 100MB for 10k small messages)
        expect(memoryIncreaseMB).toBeLessThan(100)
      }

      expect(durationMs).toBeLessThan(THRESHOLDS.STREAM_10000_MS)

      // Verify count
      const count = await kafka.count(topic)
      expect(count).toBe(10000)
    })

    it('should stream 10000 messages without buffering all in memory', async () => {
      const topic = 'perf-memory-stream'

      // Pre-populate
      for (let batch = 0; batch < 100; batch++) {
        const messages = Array.from({ length: 100 }, (_, i) => ({
          batch,
          index: i,
        }))
        await kafka.produceMany(topic, messages)
      }

      // Record initial memory
      const initialMemory = typeof process !== 'undefined' ? process.memoryUsage?.().heapUsed : null

      let count = 0
      let lastOffset = -1n

      const { durationMs } = await measureTime(async () => {
        for await (const msg of kafka.find(topic)) {
          count++
          lastOffset = msg._offset
          // Don't hold references to messages - let them be GC'd
        }
      })

      const finalMemory = typeof process !== 'undefined' ? process.memoryUsage?.().heapUsed : null

      console.log(`Stream 10000 messages: ${durationMs.toFixed(2)}ms`)
      console.log(`Throughput: ${(10000 / (durationMs / 1000)).toFixed(0)} msgs/sec`)
      if (initialMemory && finalMemory) {
        const memoryIncreaseMB = (finalMemory - initialMemory) / 1024 / 1024
        console.log(`Memory increase during stream: ${memoryIncreaseMB.toFixed(2)}MB`)
      }

      expect(count).toBe(10000)
      expect(lastOffset).toBe(9999n)
      expect(durationMs).toBeLessThan(THRESHOLDS.STREAM_10000_MS)
    })

    it('should handle streaming with filter without memory issues', async () => {
      const topic = 'perf-memory-filter'

      // Pre-populate with varied data
      for (let batch = 0; batch < 100; batch++) {
        const messages = Array.from({ length: 100 }, (_, i) => ({
          batch,
          index: i,
          category: i % 10 === 0 ? 'target' : 'other',
        }))
        await kafka.produceMany(topic, messages)
      }

      let matchCount = 0

      const { durationMs } = await measureTime(async () => {
        for await (const _msg of kafka.find(topic, { category: 'target' })) {
          matchCount++
        }
      })

      console.log(`Filtered stream (10% match): ${durationMs.toFixed(2)}ms`)
      console.log(`Matching messages: ${matchCount}`)

      // Should have 1000 matching messages (10000 * 10%)
      expect(matchCount).toBe(1000)
    })
  })

  // ===========================================================================
  // 6. LATENCY PERCENTILES
  // ===========================================================================

  describe('Latency Percentiles', () => {
    it('should measure produce single message p50/p95/p99 latency', async () => {
      const topic = 'perf-latency-produce'
      const iterations = 100

      const stats = await measureLatencies(async () => {
        await kafka.produce(topic, { ts: Date.now(), data: 'latency-test' })
      }, iterations)

      console.log(formatLatencyStats('Produce single message', stats))

      expect(stats.p99).toBeLessThan(THRESHOLDS.PRODUCE_SINGLE_P99_MS)
      // Percentiles should be monotonically non-decreasing
      expect(stats.p50).toBeLessThanOrEqual(stats.p95)
      expect(stats.p95).toBeLessThanOrEqual(stats.p99)
      expect(stats.min).toBeLessThanOrEqual(stats.p50)
      expect(stats.p99).toBeLessThanOrEqual(stats.max)
    })

    it('should measure consume single message p50/p95/p99 latency', async () => {
      const topic = 'perf-latency-consume'
      const iterations = 100

      // Pre-populate with enough messages for all iterations (warmup + actual)
      const messages = Array.from({ length: iterations + 10 }, (_, i) => ({
        index: i,
        data: 'latency-test',
      }))
      await kafka.produceMany(topic, messages)

      let offset = 0n
      const stats = await measureLatencies(async () => {
        const iter = kafka.consumeIterator(topic, {
          groupId: `latency-group-${uniqueTestId()}`,
          fromBeginning: true,
          maxWaitMs: 10,
          maxBatchSize: 1,
        })
        for await (const msg of iter) {
          offset = msg._offset
          break // consume just one message
        }
      }, iterations)

      console.log(formatLatencyStats('Consume single message', stats))

      expect(stats.p99).toBeLessThan(THRESHOLDS.CONSUME_SINGLE_P99_MS)
      // Percentiles should be monotonically non-decreasing
      expect(stats.p50).toBeLessThanOrEqual(stats.p95)
      expect(stats.p95).toBeLessThanOrEqual(stats.p99)
      expect(stats.min).toBeLessThanOrEqual(stats.p50)
      expect(stats.p99).toBeLessThanOrEqual(stats.max)
    })

    it('should measure find with filter p50/p95/p99 latency', async () => {
      const topic = 'perf-latency-find'
      const iterations = 100

      // Pre-populate topic with messages
      const messages = Array.from({ length: 500 }, (_, i) => ({
        index: i,
        category: i % 5 === 0 ? 'target' : 'other',
        value: Math.random() * 100,
      }))
      await kafka.produceMany(topic, messages)

      const stats = await measureLatencies(async () => {
        for await (const _msg of kafka.find(topic, { category: 'target' })) {
          // iterate all matching messages
        }
      }, iterations)

      console.log(formatLatencyStats('Find with filter (100 of 500)', stats))

      expect(stats.p99).toBeLessThan(THRESHOLDS.FIND_FILTERED_P99_MS)
      // Percentiles should be monotonically non-decreasing
      expect(stats.p50).toBeLessThanOrEqual(stats.p95)
      expect(stats.p95).toBeLessThanOrEqual(stats.p99)
      expect(stats.min).toBeLessThanOrEqual(stats.p50)
      expect(stats.p99).toBeLessThanOrEqual(stats.max)
    })

    it('should measure aggregate pipeline p50/p95/p99 latency', async () => {
      const topic = 'perf-latency-aggregate'
      const iterations = 100

      // Pre-populate topic with messages
      const messages = Array.from({ length: 500 }, (_, i) => ({
        index: i,
        category: ['electronics', 'clothing', 'food', 'books'][i % 4],
        price: Math.round(Math.random() * 1000) / 10,
        active: i % 2 === 0,
      }))
      await kafka.produceMany(topic, messages)

      const stats = await measureLatencies(async () => {
        await kafka.aggregate(topic, [
          { $match: { active: true } },
          { $group: { _id: '$category', total: { $sum: '$price' }, count: { $count: {} } } },
          { $sort: { total: -1 } },
        ])
      }, iterations)

      console.log(formatLatencyStats('Aggregate $match + $group + $sort (500 msgs)', stats))

      expect(stats.p99).toBeLessThan(THRESHOLDS.AGGREGATE_PIPELINE_P99_MS)
      // Percentiles should be monotonically non-decreasing
      expect(stats.p50).toBeLessThanOrEqual(stats.p95)
      expect(stats.p95).toBeLessThanOrEqual(stats.p99)
      expect(stats.min).toBeLessThanOrEqual(stats.p50)
      expect(stats.p99).toBeLessThanOrEqual(stats.max)
    })

    it('should produce latency percentile comparison report', async () => {
      const topic = 'perf-latency-report'

      // Pre-populate for read operations
      const messages = Array.from({ length: 500 }, (_, i) => ({
        index: i,
        category: ['a', 'b', 'c'][i % 3],
        value: Math.random() * 100,
      }))
      await kafka.produceMany(topic, messages)

      const iterations = 50

      // Produce latency
      const produceStats = await measureLatencies(async () => {
        await kafka.produce(topic, { ts: Date.now() })
      }, iterations)

      // Find (no filter) latency
      const findAllStats = await measureLatencies(async () => {
        for await (const _msg of kafka.find(topic)) {
          // iterate all
        }
      }, iterations)

      // Find (with filter) latency
      const findFilterStats = await measureLatencies(async () => {
        for await (const _msg of kafka.find(topic, { category: 'a' })) {
          // iterate matching
        }
      }, iterations)

      // Aggregate latency
      const aggregateStats = await measureLatencies(async () => {
        await kafka.aggregate(topic, [
          { $group: { _id: '$category', count: { $count: {} } } },
        ])
      }, iterations)

      console.log('\n========== LATENCY PERCENTILE REPORT ==========')
      console.log(formatLatencyStats('Produce single', produceStats))
      console.log(formatLatencyStats('Find all (500+ msgs)', findAllStats))
      console.log(formatLatencyStats('Find filtered (500+ msgs)', findFilterStats))
      console.log(formatLatencyStats('Aggregate $group (500+ msgs)', aggregateStats))
      console.log('=================================================\n')

      // All operations should have measured non-negative latencies
      expect(produceStats.avg).toBeGreaterThanOrEqual(0)
      expect(findAllStats.avg).toBeGreaterThanOrEqual(0)
      expect(findFilterStats.avg).toBeGreaterThanOrEqual(0)
      expect(aggregateStats.avg).toBeGreaterThanOrEqual(0)

      // Percentile ordering should hold for all operations
      for (const stats of [produceStats, findAllStats, findFilterStats, aggregateStats]) {
        expect(stats.min).toBeLessThanOrEqual(stats.p50)
        expect(stats.p50).toBeLessThanOrEqual(stats.p95)
        expect(stats.p95).toBeLessThanOrEqual(stats.p99)
        expect(stats.p99).toBeLessThanOrEqual(stats.max)
      }
    })
  })

  // ===========================================================================
  // SUMMARY BENCHMARK
  // ===========================================================================

  describe('Summary Benchmark', () => {
    it('should produce comprehensive performance report', async () => {
      const results: Array<{ operation: string; durationMs: number; throughput?: number }> = []

      // Sequential produce (100 messages for quick benchmark)
      const seqProduce = await measureTime(async () => {
        for (let i = 0; i < 100; i++) {
          await kafka.produce('summary-seq', { i })
        }
      })
      results.push({
        operation: 'Sequential Produce (100)',
        durationMs: seqProduce.durationMs,
        throughput: 100 / (seqProduce.durationMs / 1000),
      })

      // Batch produce (100 messages)
      const batchProduce = await measureTime(async () => {
        await kafka.produceMany('summary-batch', Array.from({ length: 100 }, (_, i) => ({ i })))
      })
      results.push({
        operation: 'Batch Produce (100)',
        durationMs: batchProduce.durationMs,
        throughput: 100 / (batchProduce.durationMs / 1000),
      })

      // Pre-populate for read tests
      await kafka.produceMany('summary-read', Array.from({ length: 500 }, (_, i) => ({
        i,
        category: ['a', 'b'][i % 2],
      })))

      // Find all
      const findAll = await measureTime(async () => {
        const msgs: KafkaLakeMessage[] = []
        for await (const m of kafka.find('summary-read')) {
          msgs.push(m)
        }
        return msgs.length
      })
      results.push({
        operation: 'Find All (500)',
        durationMs: findAll.durationMs,
        throughput: findAll.result / (findAll.durationMs / 1000),
      })

      // Find filtered
      const findFiltered = await measureTime(async () => {
        const msgs: KafkaLakeMessage[] = []
        for await (const m of kafka.find('summary-read', { category: 'a' })) {
          msgs.push(m)
        }
        return msgs.length
      })
      results.push({
        operation: 'Find Filtered (250 of 500)',
        durationMs: findFiltered.durationMs,
        throughput: findFiltered.result / (findFiltered.durationMs / 1000),
      })

      // Aggregate
      const aggregate = await measureTime(async () => {
        return kafka.aggregate('summary-read', [
          { $group: { _id: '$category', count: { $count: {} } } },
        ])
      })
      results.push({
        operation: 'Aggregate $group (500)',
        durationMs: aggregate.durationMs,
      })

      // Print summary
      console.log('\n========== PERFORMANCE SUMMARY ==========')
      for (const r of results) {
        if (r.throughput) {
          console.log(`${r.operation}: ${r.durationMs.toFixed(2)}ms (${r.throughput.toFixed(0)} msg/sec)`)
        } else {
          console.log(`${r.operation}: ${r.durationMs.toFixed(2)}ms`)
        }
      }
      console.log('==========================================\n')

      // All operations should complete
      expect(results.length).toBeGreaterThan(0)
    })
  })
})
