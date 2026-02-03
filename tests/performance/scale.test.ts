/**
 * High Partition Count & Scale Tests for KafkaLake
 *
 * Tests for topics with 100+ partitions, large consumer groups,
 * and high message volume throughput scenarios.
 *
 * These tests validate that partitioning, rebalancing, and routing
 * algorithms work correctly and efficiently at scale.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'
import { hashPartitioner, roundRobinPartitioner } from '../../src/partitioner.js'
import {
  CooperativeStickyAssignor,
  type RebalanceMember,
  type TopicPartitionConfig,
} from '../../src/consumer/rebalance.js'
import type { KafkaLakeMessage } from '../../src/types.js'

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
 * Helper to measure synchronous execution time
 */
function measureTimeSync<T>(fn: () => T): { result: T; durationMs: number } {
  const start = performance.now()
  const result = fn()
  const end = performance.now()
  return { result, durationMs: end - start }
}

// Scale test thresholds (conservative for CI)
const SCALE_THRESHOLDS = {
  // Rebalance 128 partitions across members in < 100ms
  REBALANCE_128_PARTITIONS_MS: 100,
  // Rebalance 1024 partitions across members in < 500ms
  REBALANCE_1024_PARTITIONS_MS: 500,
  // Hash partitioner: route 10000 keys across 128 partitions in < 200ms
  HASH_10000_KEYS_128_PARTITIONS_MS: 200,
  // Round-robin partitioner: route 10000 messages across 256 partitions in < 100ms
  ROUND_ROBIN_10000_256_PARTITIONS_MS: 100,
  // Rebalance with 50 consumers in < 200ms
  REBALANCE_50_CONSUMERS_MS: 200,
  // Rebalance with 100 consumers in < 500ms
  REBALANCE_100_CONSUMERS_MS: 500,
  // High volume: produce 50000 messages in < 30s
  PRODUCE_50000_MS: 30000,
  // High volume: consume 50000 messages in < 15s
  CONSUME_50000_MS: 15000,
}

describe('Scale Tests', () => {
  let kafka: LocalKafkaLake

  beforeEach(() => {
    LocalStorage.clearAllInstances()
    kafka = new LocalKafkaLake({ persist: false })
  })

  afterEach(() => {
    LocalStorage.clearAllInstances()
  })

  // ===========================================================================
  // 1. HIGH PARTITION COUNT - ROUTING & DISTRIBUTION
  // ===========================================================================

  describe('High Partition Count Routing', () => {
    it('should distribute keys evenly across 128 partitions with hash partitioner', () => {
      const partitioner = hashPartitioner()
      const partitionCount = 128
      const keyCount = 10000
      const distribution = new Map<number, number>()

      const { durationMs } = measureTimeSync(() => {
        for (let i = 0; i < keyCount; i++) {
          const key = `user-${i}`
          const partition = partitioner.partition(key, partitionCount)
          distribution.set(partition, (distribution.get(partition) ?? 0) + 1)
        }
      })

      console.log(`Hash partitioner: ${keyCount} keys across ${partitionCount} partitions: ${durationMs.toFixed(2)}ms`)

      // All partitions should be used
      expect(distribution.size).toBe(partitionCount)

      // Check distribution evenness
      const expectedPerPartition = keyCount / partitionCount
      const counts = Array.from(distribution.values())
      const min = Math.min(...counts)
      const max = Math.max(...counts)
      const avg = counts.reduce((a, b) => a + b, 0) / counts.length

      console.log(`  Expected per partition: ${expectedPerPartition}`)
      console.log(`  min=${min} avg=${avg.toFixed(1)} max=${max}`)
      console.log(`  Spread ratio: ${(max / min).toFixed(2)}x`)

      // Distribution should be reasonably even (within 15x spread)
      // Note: Java-style hashCode with sequential string keys (user-0..user-N)
      // produces wider spread than random keys due to hash clustering
      expect(max / min).toBeLessThan(15)
      expect(durationMs).toBeLessThan(SCALE_THRESHOLDS.HASH_10000_KEYS_128_PARTITIONS_MS)
    })

    it('should distribute keys evenly across 256 partitions with hash partitioner', () => {
      const partitioner = hashPartitioner()
      const partitionCount = 256
      const keyCount = 50000
      const distribution = new Map<number, number>()

      for (let i = 0; i < keyCount; i++) {
        const key = `event-${i}-${Math.random().toString(36).slice(2, 8)}`
        const partition = partitioner.partition(key, partitionCount)
        distribution.set(partition, (distribution.get(partition) ?? 0) + 1)
      }

      // All partitions should be used
      expect(distribution.size).toBe(partitionCount)

      const counts = Array.from(distribution.values())
      const min = Math.min(...counts)
      const max = Math.max(...counts)
      const avg = counts.reduce((a, b) => a + b, 0) / counts.length

      console.log(`Hash partitioner: ${keyCount} keys across ${partitionCount} partitions`)
      console.log(`  min=${min} avg=${avg.toFixed(1)} max=${max}`)

      // With random keys, distribution should be even (within 4x spread)
      expect(max / min).toBeLessThan(4)
    })

    it('should provide perfect round-robin distribution across 256 partitions', () => {
      const partitioner = roundRobinPartitioner()
      const partitionCount = 256
      const messageCount = 10000
      const distribution = new Map<number, number>()

      const { durationMs } = measureTimeSync(() => {
        for (let i = 0; i < messageCount; i++) {
          const partition = partitioner.partition(undefined, partitionCount)
          distribution.set(partition, (distribution.get(partition) ?? 0) + 1)
        }
      })

      console.log(`Round-robin: ${messageCount} messages across ${partitionCount} partitions: ${durationMs.toFixed(2)}ms`)

      // All partitions should be used
      expect(distribution.size).toBe(partitionCount)

      // Round-robin should be perfectly even (or off by 1 for non-divisible counts)
      const expectedPerPartition = Math.floor(messageCount / partitionCount)
      const counts = Array.from(distribution.values())
      const min = Math.min(...counts)
      const max = Math.max(...counts)

      console.log(`  Expected per partition: ${expectedPerPartition}-${expectedPerPartition + 1}`)
      console.log(`  min=${min} max=${max}`)

      expect(max - min).toBeLessThanOrEqual(1)
      expect(durationMs).toBeLessThan(SCALE_THRESHOLDS.ROUND_ROBIN_10000_256_PARTITIONS_MS)
    })

    it('should maintain key consistency across 128 partitions', () => {
      const partitioner = hashPartitioner()
      const partitionCount = 128
      const keys = Array.from({ length: 1000 }, (_, i) => `consistent-key-${i}`)

      // Route each key twice and verify consistency
      for (const key of keys) {
        const partition1 = partitioner.partition(key, partitionCount)
        const partition2 = partitioner.partition(key, partitionCount)
        expect(partition1).toBe(partition2)
      }

      // All partitions should be valid
      for (const key of keys) {
        const partition = partitioner.partition(key, partitionCount)
        expect(partition).toBeGreaterThanOrEqual(0)
        expect(partition).toBeLessThan(partitionCount)
      }
    })

    it('should handle partition count of 512 without issues', () => {
      const partitioner = hashPartitioner()
      const partitionCount = 512
      const keyCount = 100000
      const distribution = new Map<number, number>()

      const { durationMs } = measureTimeSync(() => {
        for (let i = 0; i < keyCount; i++) {
          const partition = partitioner.partition(`key-${i}`, partitionCount)
          distribution.set(partition, (distribution.get(partition) ?? 0) + 1)
        }
      })

      console.log(`Hash partitioner: ${keyCount} keys across ${partitionCount} partitions: ${durationMs.toFixed(2)}ms`)

      // All partitions should be used with 100k keys
      expect(distribution.size).toBe(partitionCount)

      // All partition IDs should be valid
      for (const partitionId of distribution.keys()) {
        expect(partitionId).toBeGreaterThanOrEqual(0)
        expect(partitionId).toBeLessThan(partitionCount)
      }
    })

    it('should handle keyless messages returning -1 for round-robin fallback', () => {
      const partitioner = hashPartitioner()
      const partitionCount = 128

      // Keyless messages should signal round-robin
      for (let i = 0; i < 100; i++) {
        const partition = partitioner.partition(undefined, partitionCount)
        expect(partition).toBe(-1)
      }
    })

    it('should handle numeric and binary keys across 128 partitions', () => {
      const partitioner = hashPartitioner()
      const partitionCount = 128

      // Numeric keys
      const numericDistribution = new Map<number, number>()
      for (let i = 0; i < 5000; i++) {
        const partition = partitioner.partition(i, partitionCount)
        numericDistribution.set(partition, (numericDistribution.get(partition) ?? 0) + 1)
        expect(partition).toBeGreaterThanOrEqual(0)
        expect(partition).toBeLessThan(partitionCount)
      }

      // Binary keys
      const binaryDistribution = new Map<number, number>()
      for (let i = 0; i < 5000; i++) {
        const key = new Uint8Array([i & 0xff, (i >> 8) & 0xff, (i >> 16) & 0xff])
        const partition = partitioner.partition(key, partitionCount)
        binaryDistribution.set(partition, (binaryDistribution.get(partition) ?? 0) + 1)
        expect(partition).toBeGreaterThanOrEqual(0)
        expect(partition).toBeLessThan(partitionCount)
      }

      console.log(`Numeric keys used ${numericDistribution.size} of ${partitionCount} partitions`)
      console.log(`Binary keys used ${binaryDistribution.size} of ${partitionCount} partitions`)

      // Both should use most partitions
      expect(numericDistribution.size).toBeGreaterThan(partitionCount * 0.5)
      expect(binaryDistribution.size).toBeGreaterThan(partitionCount * 0.5)
    })
  })

  // ===========================================================================
  // 2. LARGE CONSUMER GROUP REBALANCING
  // ===========================================================================

  describe('Large Consumer Group Rebalancing', () => {
    let assignor: CooperativeStickyAssignor

    beforeEach(() => {
      assignor = new CooperativeStickyAssignor()
    })

    it('should rebalance 128 partitions across 10 consumers', () => {
      const partitionCount = 128
      const memberCount = 10
      const topic = 'scale-topic-128'

      const topics: TopicPartitionConfig[] = [{ topic, partitionCount }]
      const members: RebalanceMember[] = Array.from({ length: memberCount }, (_, i) => ({
        memberId: `consumer-${i}`,
        subscribedTopics: [topic],
        currentAssignments: new Map(),
      }))

      const { result, durationMs } = measureTimeSync(() => assignor.assign(topics, members))

      console.log(`Rebalance ${partitionCount} partitions across ${memberCount} consumers: ${durationMs.toFixed(2)}ms`)

      // Verify all partitions are assigned
      const allPartitions = new Set<number>()
      let totalAssigned = 0
      for (const [memberId, assignments] of result) {
        const partitions = assignments.get(topic) ?? []
        totalAssigned += partitions.length
        for (const p of partitions) {
          expect(allPartitions.has(p)).toBe(false) // no duplicates
          allPartitions.add(p)
        }
      }

      expect(totalAssigned).toBe(partitionCount)
      expect(allPartitions.size).toBe(partitionCount)

      // Check balance: each member should have 12 or 13 partitions (128/10)
      const expectedMin = Math.floor(partitionCount / memberCount)
      const expectedMax = Math.ceil(partitionCount / memberCount)
      for (const [memberId, assignments] of result) {
        const count = assignments.get(topic)?.length ?? 0
        expect(count).toBeGreaterThanOrEqual(expectedMin)
        expect(count).toBeLessThanOrEqual(expectedMax)
      }

      expect(durationMs).toBeLessThan(SCALE_THRESHOLDS.REBALANCE_128_PARTITIONS_MS)
    })

    it('should rebalance 1024 partitions across 20 consumers', () => {
      const partitionCount = 1024
      const memberCount = 20
      const topic = 'scale-topic-1024'

      const topics: TopicPartitionConfig[] = [{ topic, partitionCount }]
      const members: RebalanceMember[] = Array.from({ length: memberCount }, (_, i) => ({
        memberId: `consumer-${i}`,
        subscribedTopics: [topic],
        currentAssignments: new Map(),
      }))

      const { result, durationMs } = measureTimeSync(() => assignor.assign(topics, members))

      console.log(`Rebalance ${partitionCount} partitions across ${memberCount} consumers: ${durationMs.toFixed(2)}ms`)

      // Verify all partitions assigned exactly once
      const allPartitions = new Set<number>()
      for (const [, assignments] of result) {
        for (const p of assignments.get(topic) ?? []) {
          expect(allPartitions.has(p)).toBe(false)
          allPartitions.add(p)
        }
      }
      expect(allPartitions.size).toBe(partitionCount)

      // Check balance
      const expectedMin = Math.floor(partitionCount / memberCount)
      const expectedMax = Math.ceil(partitionCount / memberCount)
      for (const [, assignments] of result) {
        const count = assignments.get(topic)?.length ?? 0
        expect(count).toBeGreaterThanOrEqual(expectedMin)
        expect(count).toBeLessThanOrEqual(expectedMax)
      }

      expect(durationMs).toBeLessThan(SCALE_THRESHOLDS.REBALANCE_1024_PARTITIONS_MS)
    })

    it('should handle 50 consumers rebalancing efficiently', () => {
      const partitionCount = 200
      const memberCount = 50
      const topic = 'scale-50-consumers'

      const topics: TopicPartitionConfig[] = [{ topic, partitionCount }]
      const members: RebalanceMember[] = Array.from({ length: memberCount }, (_, i) => ({
        memberId: `consumer-${i}`,
        subscribedTopics: [topic],
        currentAssignments: new Map(),
      }))

      const { result, durationMs } = measureTimeSync(() => assignor.assign(topics, members))

      console.log(`Rebalance ${partitionCount} partitions across ${memberCount} consumers: ${durationMs.toFixed(2)}ms`)

      // Each consumer should have exactly 4 partitions (200/50)
      for (const [, assignments] of result) {
        const count = assignments.get(topic)?.length ?? 0
        expect(count).toBe(4)
      }

      // All partitions assigned
      const allPartitions = new Set<number>()
      for (const [, assignments] of result) {
        for (const p of assignments.get(topic) ?? []) {
          allPartitions.add(p)
        }
      }
      expect(allPartitions.size).toBe(partitionCount)

      expect(durationMs).toBeLessThan(SCALE_THRESHOLDS.REBALANCE_50_CONSUMERS_MS)
    })

    it('should handle 100 consumers rebalancing efficiently', () => {
      const partitionCount = 500
      const memberCount = 100
      const topic = 'scale-100-consumers'

      const topics: TopicPartitionConfig[] = [{ topic, partitionCount }]
      const members: RebalanceMember[] = Array.from({ length: memberCount }, (_, i) => ({
        memberId: `consumer-${i}`,
        subscribedTopics: [topic],
        currentAssignments: new Map(),
      }))

      const { result, durationMs } = measureTimeSync(() => assignor.assign(topics, members))

      console.log(`Rebalance ${partitionCount} partitions across ${memberCount} consumers: ${durationMs.toFixed(2)}ms`)

      // Each consumer should have exactly 5 partitions (500/100)
      for (const [, assignments] of result) {
        const count = assignments.get(topic)?.length ?? 0
        expect(count).toBe(5)
      }

      // Verify uniqueness
      const allPartitions = new Set<number>()
      for (const [, assignments] of result) {
        for (const p of assignments.get(topic) ?? []) {
          expect(allPartitions.has(p)).toBe(false)
          allPartitions.add(p)
        }
      }
      expect(allPartitions.size).toBe(partitionCount)

      expect(durationMs).toBeLessThan(SCALE_THRESHOLDS.REBALANCE_100_CONSUMERS_MS)
    })

    it('should minimize churn when adding a consumer to a 128-partition group', () => {
      const partitionCount = 128
      const topic = 'scale-churn-test'
      const topics: TopicPartitionConfig[] = [{ topic, partitionCount }]

      // Initial assignment with 10 consumers
      const initialMembers: RebalanceMember[] = Array.from({ length: 10 }, (_, i) => ({
        memberId: `consumer-${i}`,
        subscribedTopics: [topic],
        currentAssignments: new Map(),
      }))

      const initialResult = assignor.assign(topics, initialMembers)

      // Add an 11th consumer, preserving current assignments
      const membersWithNew: RebalanceMember[] = Array.from({ length: 11 }, (_, i) => ({
        memberId: `consumer-${i}`,
        subscribedTopics: [topic],
        currentAssignments: i < 10 ? initialResult.get(`consumer-${i}`)! : new Map(),
      }))

      const { result: newResult, durationMs } = measureTimeSync(() =>
        assignor.assign(topics, membersWithNew)
      )

      console.log(`Rebalance after adding consumer: ${durationMs.toFixed(2)}ms`)

      // Count how many partitions moved
      let movedPartitions = 0
      for (let i = 0; i < 10; i++) {
        const oldPartitions = new Set(initialResult.get(`consumer-${i}`)?.get(topic) ?? [])
        const newPartitions = new Set(newResult.get(`consumer-${i}`)?.get(topic) ?? [])
        for (const p of oldPartitions) {
          if (!newPartitions.has(p)) {
            movedPartitions++
          }
        }
      }

      const newConsumerPartitions = newResult.get('consumer-10')?.get(topic) ?? []
      console.log(`  Partitions moved: ${movedPartitions}`)
      console.log(`  New consumer received: ${newConsumerPartitions.length} partitions`)

      // The new consumer should receive some partitions
      expect(newConsumerPartitions.length).toBeGreaterThan(0)

      // Movement should be minimal - at most the partitions the new consumer received
      // plus a small tolerance. Ideally only ~11-12 partitions move (128/11 ≈ 11.6)
      expect(movedPartitions).toBeLessThanOrEqual(newConsumerPartitions.length + 2)

      // All partitions still assigned
      const allPartitions = new Set<number>()
      for (const [, assignments] of newResult) {
        for (const p of assignments.get(topic) ?? []) {
          allPartitions.add(p)
        }
      }
      expect(allPartitions.size).toBe(partitionCount)
    })

    it('should handle removing a consumer from a 128-partition group', () => {
      const partitionCount = 128
      const topic = 'scale-remove-consumer'
      const topics: TopicPartitionConfig[] = [{ topic, partitionCount }]

      // Initial assignment with 10 consumers
      const initialMembers: RebalanceMember[] = Array.from({ length: 10 }, (_, i) => ({
        memberId: `consumer-${i}`,
        subscribedTopics: [topic],
        currentAssignments: new Map(),
      }))

      const initialResult = assignor.assign(topics, initialMembers)

      // Remove consumer-9 (simulate crash), keeping assignments for remaining
      const remainingMembers: RebalanceMember[] = Array.from({ length: 9 }, (_, i) => ({
        memberId: `consumer-${i}`,
        subscribedTopics: [topic],
        currentAssignments: initialResult.get(`consumer-${i}`)!,
      }))

      const { result: newResult } = measureTimeSync(() =>
        assignor.assign(topics, remainingMembers)
      )

      // All 128 partitions should still be assigned to the remaining 9
      const allPartitions = new Set<number>()
      for (const [, assignments] of newResult) {
        for (const p of assignments.get(topic) ?? []) {
          allPartitions.add(p)
        }
      }
      expect(allPartitions.size).toBe(partitionCount)

      // Check balance: 128/9 = 14 or 15 per consumer
      const expectedMin = Math.floor(partitionCount / 9)
      const expectedMax = Math.ceil(partitionCount / 9)
      for (const [, assignments] of newResult) {
        const count = assignments.get(topic)?.length ?? 0
        expect(count).toBeGreaterThanOrEqual(expectedMin)
        expect(count).toBeLessThanOrEqual(expectedMax)
      }

      // Existing consumers should retain most of their previous partitions
      for (let i = 0; i < 9; i++) {
        const oldPartitions = new Set(initialResult.get(`consumer-${i}`)?.get(topic) ?? [])
        const newPartitions = new Set(newResult.get(`consumer-${i}`)?.get(topic) ?? [])
        // Each consumer should keep all or almost all of their old partitions
        let retained = 0
        for (const p of oldPartitions) {
          if (newPartitions.has(p)) retained++
        }
        expect(retained).toBe(oldPartitions.size) // sticky: all old partitions retained
      }
    })

    it('should handle multiple topics across 100 consumers', () => {
      const topicConfigs: TopicPartitionConfig[] = [
        { topic: 'events', partitionCount: 64 },
        { topic: 'logs', partitionCount: 128 },
        { topic: 'metrics', partitionCount: 32 },
      ]
      const memberCount = 100

      const members: RebalanceMember[] = Array.from({ length: memberCount }, (_, i) => ({
        memberId: `consumer-${i}`,
        // All consumers subscribe to all topics
        subscribedTopics: ['events', 'logs', 'metrics'],
        currentAssignments: new Map(),
      }))

      const { result, durationMs } = measureTimeSync(() => assignor.assign(topicConfigs, members))

      console.log(`Multi-topic rebalance (64+128+32 partitions, ${memberCount} consumers): ${durationMs.toFixed(2)}ms`)

      // Verify each topic has all partitions assigned
      for (const { topic, partitionCount } of topicConfigs) {
        const allPartitions = new Set<number>()
        for (const [, assignments] of result) {
          for (const p of assignments.get(topic) ?? []) {
            allPartitions.add(p)
          }
        }
        expect(allPartitions.size).toBe(partitionCount)
      }

      // Some consumers will have 0 partitions for some topics (more consumers than partitions)
      // That's expected behavior
      let totalAssignments = 0
      for (const [, assignments] of result) {
        for (const [, partitions] of assignments) {
          totalAssignments += partitions.length
        }
      }
      const totalPartitions = topicConfigs.reduce((sum, t) => sum + t.partitionCount, 0)
      expect(totalAssignments).toBe(totalPartitions)
    })

    it('should handle more consumers than partitions gracefully', () => {
      const partitionCount = 10
      const memberCount = 50
      const topic = 'scale-excess-consumers'

      const topics: TopicPartitionConfig[] = [{ topic, partitionCount }]
      const members: RebalanceMember[] = Array.from({ length: memberCount }, (_, i) => ({
        memberId: `consumer-${i}`,
        subscribedTopics: [topic],
        currentAssignments: new Map(),
      }))

      const result = assignor.assign(topics, members)

      // Only 10 consumers should have partitions, 40 should be idle
      let activeConsumers = 0
      let idleConsumers = 0
      for (const [, assignments] of result) {
        const count = assignments.get(topic)?.length ?? 0
        if (count > 0) activeConsumers++
        else idleConsumers++
      }

      console.log(`${partitionCount} partitions, ${memberCount} consumers: ${activeConsumers} active, ${idleConsumers} idle`)

      expect(activeConsumers).toBe(partitionCount)
      expect(idleConsumers).toBe(memberCount - partitionCount)

      // Active consumers should each have exactly 1 partition
      const allPartitions = new Set<number>()
      for (const [, assignments] of result) {
        const partitions = assignments.get(topic) ?? []
        if (partitions.length > 0) {
          expect(partitions.length).toBe(1)
          allPartitions.add(partitions[0]!)
        }
      }
      expect(allPartitions.size).toBe(partitionCount)
    })
  })

  // ===========================================================================
  // 3. HIGH MESSAGE VOLUME THROUGHPUT
  // ===========================================================================

  describe('High Message Volume Throughput', () => {
    it('should produce 50000 messages in batches within threshold', async () => {
      const topic = 'scale-high-volume-produce'
      const totalMessages = 50000
      const batchSize = 500

      const { durationMs } = await measureTime(async () => {
        for (let batch = 0; batch < totalMessages / batchSize; batch++) {
          const messages = Array.from({ length: batchSize }, (_, i) => ({
            index: batch * batchSize + i,
            partition: batch % 128,
            data: `message-${batch * batchSize + i}`,
          }))
          await kafka.produceMany(topic, messages)
        }
      })

      const throughput = totalMessages / (durationMs / 1000)
      console.log(`Produce ${totalMessages} messages: ${durationMs.toFixed(2)}ms`)
      console.log(`Throughput: ${throughput.toFixed(0)} msgs/sec`)

      expect(durationMs).toBeLessThan(SCALE_THRESHOLDS.PRODUCE_50000_MS)

      // Verify count
      const count = await kafka.count(topic)
      expect(count).toBe(totalMessages)
    })

    it('should consume 50000 messages within threshold', async () => {
      const topic = 'scale-high-volume-consume'
      const totalMessages = 50000
      const batchSize = 500

      // Pre-populate
      for (let batch = 0; batch < totalMessages / batchSize; batch++) {
        const messages = Array.from({ length: batchSize }, (_, i) => ({
          index: batch * batchSize + i,
          data: `message-${batch * batchSize + i}`,
        }))
        await kafka.produceMany(topic, messages)
      }

      let consumed = 0
      const { durationMs } = await measureTime(async () => {
        for await (const _msg of kafka.consume(topic)) {
          consumed++
        }
      })

      const throughput = consumed / (durationMs / 1000)
      console.log(`Consume ${consumed} messages: ${durationMs.toFixed(2)}ms`)
      console.log(`Throughput: ${throughput.toFixed(0)} msgs/sec`)

      expect(consumed).toBe(totalMessages)
      expect(durationMs).toBeLessThan(SCALE_THRESHOLDS.CONSUME_50000_MS)
    })

    it('should handle find with filter on 50000 messages', async () => {
      const topic = 'scale-high-volume-find'
      const totalMessages = 50000
      const batchSize = 500

      // Pre-populate with varied data
      for (let batch = 0; batch < totalMessages / batchSize; batch++) {
        const messages = Array.from({ length: batchSize }, (_, i) => ({
          index: batch * batchSize + i,
          category: (batch * batchSize + i) % 100 === 0 ? 'rare' : 'common',
          value: Math.random() * 1000,
        }))
        await kafka.produceMany(topic, messages)
      }

      let matchCount = 0
      const { durationMs } = await measureTime(async () => {
        for await (const _msg of kafka.find(topic, { category: 'rare' })) {
          matchCount++
        }
      })

      console.log(`Find with filter on ${totalMessages} messages: ${durationMs.toFixed(2)}ms`)
      console.log(`Matching messages: ${matchCount}`)

      // 1% of messages should match (every 100th)
      expect(matchCount).toBe(totalMessages / 100)
    })

    it('should handle aggregate on 50000 messages', async () => {
      const topic = 'scale-high-volume-aggregate'
      const totalMessages = 50000
      const batchSize = 500
      const categories = ['electronics', 'clothing', 'food', 'books', 'sports',
                         'toys', 'health', 'garden', 'auto', 'home']

      // Pre-populate
      for (let batch = 0; batch < totalMessages / batchSize; batch++) {
        const messages = Array.from({ length: batchSize }, (_, i) => ({
          index: batch * batchSize + i,
          category: categories[(batch * batchSize + i) % categories.length],
          price: Math.round(Math.random() * 10000) / 100,
          quantity: Math.floor(Math.random() * 10) + 1,
        }))
        await kafka.produceMany(topic, messages)
      }

      const { result, durationMs } = await measureTime(async () => {
        return kafka.aggregate(topic, [
          { $group: {
            _id: '$category',
            totalRevenue: { $sum: '$price' },
            avgPrice: { $avg: '$price' },
            count: { $count: {} },
          }},
          { $sort: { totalRevenue: -1 } },
        ])
      })

      console.log(`Aggregate on ${totalMessages} messages: ${durationMs.toFixed(2)}ms`)
      console.log(`Groups: ${result.length}`)

      expect(result).toHaveLength(categories.length)

      // Total count across groups should equal total messages
      const totalCount = result.reduce((sum, group) => sum + (group.count as number), 0)
      expect(totalCount).toBe(totalMessages)
    })

    it('should handle concurrent producers writing to the same topic', async () => {
      const topic = 'scale-concurrent-write'
      const producerCount = 10
      const messagesPerProducer = 100

      const { durationMs } = await measureTime(async () => {
        const producers = Array.from({ length: producerCount }, (_, producerIdx) =>
          (async () => {
            const messages = Array.from({ length: messagesPerProducer }, (_, i) => ({
              producer: producerIdx,
              index: i,
              timestamp: Date.now(),
            }))
            await kafka.produceMany(topic, messages)
          })()
        )
        await Promise.all(producers)
      })

      console.log(`${producerCount} concurrent producers (${messagesPerProducer} each): ${durationMs.toFixed(2)}ms`)

      // All messages should be present
      const count = await kafka.count(topic)
      expect(count).toBe(producerCount * messagesPerProducer)

      // Verify offsets are unique
      const offsets = new Set<bigint>()
      for await (const msg of kafka.find(topic)) {
        expect(offsets.has(msg._offset)).toBe(false)
        offsets.add(msg._offset)
      }
      expect(offsets.size).toBe(producerCount * messagesPerProducer)
    })

    it('should maintain message ordering under high volume', async () => {
      const topic = 'scale-ordering'
      const totalMessages = 10000

      // Produce messages sequentially
      const messages = Array.from({ length: totalMessages }, (_, i) => ({
        index: i,
        data: `ordered-message-${i}`,
      }))
      await kafka.produceMany(topic, messages)

      // Consume and verify ordering
      let lastOffset = -1n
      let count = 0
      for await (const msg of kafka.consume(topic)) {
        expect(msg._offset).toBeGreaterThan(lastOffset)
        lastOffset = msg._offset
        count++
      }

      expect(count).toBe(totalMessages)
    })
  })

  // ===========================================================================
  // 4. COMBINED SCALE SCENARIOS
  // ===========================================================================

  describe('Combined Scale Scenarios', () => {
    it('should handle multiple topics with high volume simultaneously', async () => {
      const topicCount = 10
      const messagesPerTopic = 1000
      const topics = Array.from({ length: topicCount }, (_, i) => `multi-topic-${i}`)

      const { durationMs } = await measureTime(async () => {
        // Produce to all topics concurrently
        const producers = topics.map(async (topic) => {
          const messages = Array.from({ length: messagesPerTopic }, (_, i) => ({
            index: i,
            topic,
            timestamp: Date.now(),
          }))
          await kafka.produceMany(topic, messages)
        })
        await Promise.all(producers)
      })

      console.log(`Produce ${topicCount} topics x ${messagesPerTopic} messages: ${durationMs.toFixed(2)}ms`)

      // Verify all topics have correct message counts
      for (const topic of topics) {
        const count = await kafka.count(topic)
        expect(count).toBe(messagesPerTopic)
      }
    })

    it('should report comprehensive scale benchmark', async () => {
      const results: Array<{ operation: string; durationMs: number; throughput?: number }> = []

      // Batch produce 10000
      const batchProduce = await measureTime(async () => {
        for (let batch = 0; batch < 100; batch++) {
          await kafka.produceMany('bench-batch', Array.from({ length: 100 }, (_, i) => ({
            i: batch * 100 + i,
            category: ['a', 'b', 'c', 'd'][i % 4],
          })))
        }
      })
      results.push({
        operation: 'Batch Produce (10000)',
        durationMs: batchProduce.durationMs,
        throughput: 10000 / (batchProduce.durationMs / 1000),
      })

      // Consume all
      const consumeAll = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.consume('bench-batch')) {
          count++
        }
        return count
      })
      results.push({
        operation: `Consume All (${consumeAll.result})`,
        durationMs: consumeAll.durationMs,
        throughput: consumeAll.result / (consumeAll.durationMs / 1000),
      })

      // Find with filter
      const findFiltered = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('bench-batch', { category: 'a' })) {
          count++
        }
        return count
      })
      results.push({
        operation: `Find Filtered (${findFiltered.result} of 10000)`,
        durationMs: findFiltered.durationMs,
        throughput: findFiltered.result / (findFiltered.durationMs / 1000),
      })

      // Aggregate
      const aggregate = await measureTime(async () => {
        return kafka.aggregate('bench-batch', [
          { $group: { _id: '$category', count: { $count: {} } } },
          { $sort: { count: -1 } },
        ])
      })
      results.push({
        operation: 'Aggregate $group (10000)',
        durationMs: aggregate.durationMs,
      })

      // Rebalance benchmark
      const assignor = new CooperativeStickyAssignor()
      const rebalance = measureTimeSync(() => {
        return assignor.assign(
          [{ topic: 'bench', partitionCount: 256 }],
          Array.from({ length: 50 }, (_, i) => ({
            memberId: `c-${i}`,
            subscribedTopics: ['bench'],
            currentAssignments: new Map(),
          }))
        )
      })
      results.push({
        operation: 'Rebalance (256 partitions, 50 consumers)',
        durationMs: rebalance.durationMs,
      })

      // Print summary
      console.log('\n========== SCALE BENCHMARK SUMMARY ==========')
      for (const r of results) {
        if (r.throughput) {
          console.log(`${r.operation}: ${r.durationMs.toFixed(2)}ms (${r.throughput.toFixed(0)} msg/sec)`)
        } else {
          console.log(`${r.operation}: ${r.durationMs.toFixed(2)}ms`)
        }
      }
      console.log('================================================\n')

      expect(results.length).toBeGreaterThan(0)
    })
  })
})
