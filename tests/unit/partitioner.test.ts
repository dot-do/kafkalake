/**
 * Tests for custom partitioner interface and built-in partitioners.
 *
 * Verifies:
 * - hashPartitioner: consistent key-based hashing, round-robin fallback for keyless
 * - roundRobinPartitioner: stateful cycling through partitions
 * - Custom partitioner integration with KafkaLakeClient
 * - Edge cases: single partition, Uint8Array keys, numeric keys
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { hashPartitioner, roundRobinPartitioner } from '../../src/partitioner.js'
import { KafkaLakeClient, createClient } from '../../src/client/index.js'
import type { Partitioner, ProduceMessage } from '../../src/types.js'

// =============================================================================
// hashPartitioner
// =============================================================================

describe('hashPartitioner', () => {
  it('should return consistent partition for same key', () => {
    const p = hashPartitioner()
    const partition1 = p.partition('user-123', 4)
    const partition2 = p.partition('user-123', 4)

    expect(partition1).toBe(partition2)
    expect(partition1).toBeGreaterThanOrEqual(0)
    expect(partition1).toBeLessThan(4)
  })

  it('should return -1 for undefined key', () => {
    const p = hashPartitioner()
    const partition = p.partition(undefined, 4)

    expect(partition).toBe(-1)
  })

  it('should return 0 for single partition regardless of key', () => {
    const p = hashPartitioner()

    expect(p.partition('any-key', 1)).toBe(0)
    expect(p.partition(undefined, 1)).toBe(0)
    expect(p.partition('another-key', 1)).toBe(0)
  })

  it('should distribute different keys across partitions', () => {
    const p = hashPartitioner()
    const partitions = new Set<number>()

    // Generate enough keys to likely hit multiple partitions
    for (let i = 0; i < 100; i++) {
      partitions.add(p.partition(`key-${i}`, 8))
    }

    // Should use more than 1 partition with 100 different keys
    expect(partitions.size).toBeGreaterThan(1)
  })

  it('should handle numeric keys', () => {
    const p = hashPartitioner()
    const partition = p.partition(42, 4)

    expect(partition).toBeGreaterThanOrEqual(0)
    expect(partition).toBeLessThan(4)

    // Same numeric key should always return same partition
    expect(p.partition(42, 4)).toBe(partition)
  })

  it('should handle Uint8Array keys', () => {
    const p = hashPartitioner()
    const key = new TextEncoder().encode('user-123')
    const partition = p.partition(key, 4)

    expect(partition).toBeGreaterThanOrEqual(0)
    expect(partition).toBeLessThan(4)

    // Uint8Array of same content should match string key
    const stringPartition = p.partition('user-123', 4)
    expect(partition).toBe(stringPartition)
  })

  it('should return valid partition for empty string key', () => {
    const p = hashPartitioner()
    const partition = p.partition('', 4)

    // Empty string is still a defined key, so should not return -1
    // hashCode('') returns 0, so partition should be 0
    expect(partition).toBeGreaterThanOrEqual(0)
    expect(partition).toBeLessThan(4)
  })
})

// =============================================================================
// roundRobinPartitioner
// =============================================================================

describe('roundRobinPartitioner', () => {
  it('should cycle through partitions sequentially', () => {
    const p = roundRobinPartitioner()

    expect(p.partition(undefined, 3)).toBe(0)
    expect(p.partition(undefined, 3)).toBe(1)
    expect(p.partition(undefined, 3)).toBe(2)
    expect(p.partition(undefined, 3)).toBe(0) // wraps
  })

  it('should ignore key and always round-robin', () => {
    const p = roundRobinPartitioner()

    expect(p.partition('key-a', 3)).toBe(0)
    expect(p.partition('key-b', 3)).toBe(1)
    expect(p.partition('key-a', 3)).toBe(2) // same key, different partition
    expect(p.partition('key-a', 3)).toBe(0) // wraps
  })

  it('should return 0 for single partition', () => {
    const p = roundRobinPartitioner()

    expect(p.partition('any', 1)).toBe(0)
    expect(p.partition('any', 1)).toBe(0)
    expect(p.partition(undefined, 1)).toBe(0)
  })

  it('should maintain separate state per instance', () => {
    const p1 = roundRobinPartitioner()
    const p2 = roundRobinPartitioner()

    // Both start at 0
    expect(p1.partition(undefined, 4)).toBe(0)
    expect(p2.partition(undefined, 4)).toBe(0)

    // Advance p1 only
    expect(p1.partition(undefined, 4)).toBe(1)
    expect(p1.partition(undefined, 4)).toBe(2)

    // p2 should still be at 1
    expect(p2.partition(undefined, 4)).toBe(1)
  })

  it('should handle changing partition counts', () => {
    const p = roundRobinPartitioner()

    expect(p.partition(undefined, 3)).toBe(0)
    expect(p.partition(undefined, 3)).toBe(1)
    // Now with different partition count
    expect(p.partition(undefined, 5)).toBe(2) // counter is 2, 2 % 5 = 2
    expect(p.partition(undefined, 5)).toBe(3) // counter is 3, 3 % 5 = 3
  })
})

// =============================================================================
// Custom partitioner integration with KafkaLakeClient
// =============================================================================

describe('Custom partitioner with KafkaLakeClient', () => {
  it('should use custom partitioner for single produce', async () => {
    // Partitioner that always routes to partition 0
    const fixedPartitioner: Partitioner = {
      partition(_key, _count) {
        return 0
      },
    }

    const client = createClient({ partitioner: fixedPartitioner })
    const result = await client.produce('test-topic', { data: 'hello' }, 'some-key')

    expect(result.partition).toBe(0)
  })

  it('should use custom partitioner for batch produce', async () => {
    // Partitioner that sends even keys to partition 0, odd to partition 1
    const evenOddPartitioner: Partitioner = {
      partition(key, partitionCount) {
        if (key === undefined) return -1
        const num = parseInt(String(key), 10)
        if (isNaN(num)) return 0
        return num % 2 === 0 ? 0 : Math.min(1, partitionCount - 1)
      },
    }

    const client = createClient({ partitioner: evenOddPartitioner })

    const messages: ProduceMessage<{ n: number }>[] = [
      { key: '2', value: { n: 2 } },
      { key: '3', value: { n: 3 } },
      { key: '4', value: { n: 4 } },
    ]

    // In local mode with single partition, all go to partition 0
    const results = await client.produceMany('partitioned-topic', messages)
    expect(results.length).toBeGreaterThanOrEqual(1)
  })

  it('should fall back to round-robin when custom partitioner returns -1', async () => {
    const partitioner: Partitioner = {
      partition(key, _count) {
        if (key === undefined) return -1 // signal round-robin
        return 0
      },
    }

    const client = createClient({ partitioner })

    // Keyless messages should use round-robin (all go to 0 in local single-partition mode)
    const r1 = await client.produce('rr-fallback-topic', { seq: 1 })
    const r2 = await client.produce('rr-fallback-topic', { seq: 2 })

    // Both should succeed (partition 0 in local mode)
    expect(r1.partition).toBe(0)
    expect(r2.partition).toBe(0)
  })

  it('should use default partitioning when no partitioner is configured', async () => {
    const client = createClient()

    const r1 = await client.produce('default-partition-topic', { data: 'a' }, 'key-1')
    const r2 = await client.produce('default-partition-topic', { data: 'b' })

    // Both should succeed in local mode
    expect(r1.partition).toBe(0)
    expect(r2.partition).toBe(0)
  })

  it('should use roundRobinPartitioner via options', async () => {
    const client = createClient({
      partitioner: roundRobinPartitioner(),
    })

    // All messages go to partition 0 in local mode (single partition)
    const r1 = await client.produce('rr-topic', { seq: 1 }, 'key-a')
    const r2 = await client.produce('rr-topic', { seq: 2 }, 'key-a')

    expect(r1.partition).toBe(0)
    expect(r2.partition).toBe(0)
  })

  it('should use hashPartitioner via options', async () => {
    const client = createClient({
      partitioner: hashPartitioner(),
    })

    const r1 = await client.produce('hash-topic', { seq: 1 }, 'user-123')
    const r2 = await client.produce('hash-topic', { seq: 2 }, 'user-123')

    // Same key -> same partition
    expect(r1.partition).toBe(r2.partition)
  })

  it('should handle custom partitioner with Uint8Array key in batch', async () => {
    let receivedKey: string | number | Uint8Array | undefined

    const spyPartitioner: Partitioner = {
      partition(key, partitionCount) {
        receivedKey = key
        return 0
      },
    }

    const client = createClient({ partitioner: spyPartitioner })

    const messages: ProduceMessage<{ data: string }>[] = [
      { key: new Uint8Array([104, 101, 108, 108, 111]), value: { data: 'test' } },
    ]

    await client.produceMany('uint8-key-topic', messages)

    // Custom partitioner receives the raw key (Uint8Array)
    expect(receivedKey).toBeInstanceOf(Uint8Array)
  })

  it('should pass correct partition count to custom partitioner', async () => {
    let receivedCount = 0

    const countCapture: Partitioner = {
      partition(_key, partitionCount) {
        receivedCount = partitionCount
        return 0
      },
    }

    const client = createClient({ partitioner: countCapture })

    // Create topic with known partition count
    await client.createTopic('multi-part-topic', { partitions: 4 })

    await client.produce('multi-part-topic', { data: 'test' }, 'key')

    expect(receivedCount).toBe(4)
  })
})
