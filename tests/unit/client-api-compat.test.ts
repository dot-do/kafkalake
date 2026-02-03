/**
 * Integration tests for KafkaLake client API backward compatibility
 *
 * These tests ensure that after splitting client/index.ts into focused modules,
 * all public API methods continue to work correctly with the same behavior.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import {
  KafkaLakeClient,
  createClient,
  kafka,
  MAX_SSE_MESSAGE_SIZE,
} from '../../src/client/index.js'
import { uniqueTestId } from '../lib/unique-id.js'
import type {
  KafkaLakeMessage,
  ProduceMessage,
  ConsumerConfig,
  ShareGroupConfig,
  PartitionConfig,
} from '../../src/types.js'

// Helper to generate unique topic names per test
const uniqueTopic = (prefix: string) => `${prefix}-${uniqueTestId()}`

/**
 * These tests verify that the public API contract is maintained after refactoring.
 * Each test covers a specific public method or feature.
 */
describe('KafkaLakeClient API Backward Compatibility', () => {
  let client: KafkaLakeClient

  beforeEach(() => {
    client = createClient()
  })

  // ==========================================================================
  // PRODUCE API
  // ==========================================================================

  describe('produce() API', () => {
    it('should produce a message and return offset and partition', async () => {
      const result = await client.produce('compat-produce', { test: true })

      expect(result).toBeDefined()
      expect(typeof result.offset).toBe('bigint')
      expect(typeof result.partition).toBe('number')
      expect(result.offset).toBeGreaterThanOrEqual(0n)
      expect(result.partition).toBe(0)
    })

    it('should produce with a key', async () => {
      const result = await client.produce('compat-produce-key', { data: 'test' }, 'my-key')

      expect(result.offset).toBeGreaterThanOrEqual(0n)

      const message = await client.findOne<{ data: string }>('compat-produce-key')
      expect(message?._key).toBe('my-key')
    })

    it('should produce sequential offsets', async () => {
      const r1 = await client.produce('compat-seq', { seq: 1 })
      const r2 = await client.produce('compat-seq', { seq: 2 })
      const r3 = await client.produce('compat-seq', { seq: 3 })

      expect(r2.offset).toBe(r1.offset + 1n)
      expect(r3.offset).toBe(r2.offset + 1n)
    })
  })

  describe('produceMany() API', () => {
    it('should produce multiple messages in a batch', async () => {
      const messages: ProduceMessage<{ index: number }>[] = [
        { value: { index: 0 } },
        { value: { index: 1 } },
        { value: { index: 2 } },
      ]

      const results = await client.produceMany('compat-batch', messages)

      expect(results).toHaveLength(1)
      expect(results[0].offsets).toHaveLength(3)
      expect(results[0].offsets[0]).toBeLessThan(results[0].offsets[1])
      expect(results[0].offsets[1]).toBeLessThan(results[0].offsets[2])
    })

    it('should handle empty batch', async () => {
      const messages: ProduceMessage<unknown>[] = []
      const results = await client.produceMany('compat-empty', messages)

      expect(results).toHaveLength(1)
      expect(results[0].offsets).toHaveLength(0)
    })

    it('should produce batch with keys', async () => {
      const messages: ProduceMessage<{ data: string }>[] = [
        { key: 'key-a', value: { data: 'a' } },
        { key: 'key-b', value: { data: 'b' } },
      ]

      const results = await client.produceMany('compat-batch-keys', messages)

      expect(results[0].offsets).toHaveLength(2)
    })
  })

  // ==========================================================================
  // FIND/QUERY API
  // ==========================================================================

  describe('find() API', () => {
    it('should find all messages without filter', async () => {
      const topic = uniqueTopic('compat-find')
      await client.produce(topic, { type: 'a', value: 1 })
      await client.produce(topic, { type: 'b', value: 2 })
      await client.produce(topic, { type: 'a', value: 3 })

      const messages: KafkaLakeMessage<{ type: string; value: number }>[] = []
      for await (const msg of client.find<{ type: string; value: number }>(topic)) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(3)
    })

    it('should find messages matching filter', async () => {
      const topic = uniqueTopic('compat-find')
      await client.produce(topic, { type: 'a', value: 1 })
      await client.produce(topic, { type: 'b', value: 2 })
      await client.produce(topic, { type: 'a', value: 3 })

      const messages: KafkaLakeMessage<{ type: string; value: number }>[] = []
      for await (const msg of client.find<{ type: string; value: number }>(topic, { type: 'a' })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
      expect(messages.every((m) => m._value.type === 'a')).toBe(true)
    })

    it('should support limit option', async () => {
      const topic = uniqueTopic('compat-find')
      await client.produce(topic, { type: 'a', value: 1 })
      await client.produce(topic, { type: 'b', value: 2 })
      await client.produce(topic, { type: 'a', value: 3 })

      const messages: KafkaLakeMessage<{ type: string; value: number }>[] = []
      for await (const msg of client.find<{ type: string; value: number }>(topic, undefined, { limit: 2 })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
    })

    it('should support skip option', async () => {
      const topic = uniqueTopic('compat-find')
      await client.produce(topic, { type: 'a', value: 1 })
      await client.produce(topic, { type: 'b', value: 2 })
      await client.produce(topic, { type: 'a', value: 3 })

      const messages: KafkaLakeMessage<{ type: string; value: number }>[] = []
      for await (const msg of client.find<{ type: string; value: number }>(topic, undefined, { skip: 1 })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
      expect(messages[0]._offset).toBe(1n)
    })
  })

  describe('findOne() API', () => {
    it('should find single message', async () => {
      const topic = uniqueTopic('compat-findone')
      await client.produce(topic, { id: 1, name: 'first' })
      await client.produce(topic, { id: 2, name: 'second' })

      const message = await client.findOne<{ id: number; name: string }>(topic)

      expect(message).not.toBeNull()
      expect(message?._value.id).toBe(1)
    })

    it('should find message matching filter', async () => {
      const topic = uniqueTopic('compat-findone')
      await client.produce(topic, { id: 1, name: 'first' })
      await client.produce(topic, { id: 2, name: 'second' })

      const message = await client.findOne<{ id: number; name: string }>(topic, { id: 2 })

      expect(message?._value.name).toBe('second')
    })

    it('should return null when no match', async () => {
      const topic = uniqueTopic('compat-findone')
      await client.produce(topic, { id: 1, name: 'first' })
      await client.produce(topic, { id: 2, name: 'second' })

      const message = await client.findOne<{ id: number; name: string }>(topic, { id: 999 })

      expect(message).toBeNull()
    })
  })

  describe('count() API', () => {
    it('should count all messages', async () => {
      const topic = uniqueTopic('compat-count')
      await client.produce(topic, { category: 'x' })
      await client.produce(topic, { category: 'y' })
      await client.produce(topic, { category: 'x' })

      const count = await client.count(topic)

      expect(count).toBe(3)
    })

    it('should count messages matching filter', async () => {
      const topic = uniqueTopic('compat-count')
      await client.produce(topic, { category: 'x' })
      await client.produce(topic, { category: 'y' })
      await client.produce(topic, { category: 'x' })

      const count = await client.count(topic, { category: 'x' })

      expect(count).toBe(2)
    })

    it('should return 0 for empty topic', async () => {
      const count = await client.count(uniqueTopic('compat-empty-topic'))

      expect(count).toBe(0)
    })
  })

  describe('sql() API', () => {
    // Skipped: SQL tests require DuckDB which is not available in workers environment.
    // DuckDB uses native bindings that don't work with vitest-pool-workers.
    it.skip('should execute SQL query', async () => {
      const topic = uniqueTopic('compat-sql')
      await client.produce(topic, { value: 10 })
      await client.produce(topic, { value: 20 })
      await client.produce(topic, { value: 30 })

      // Replace dashes with underscores for SQL table name
      const tableName = topic.replace(/-/g, '_')
      const results = await client.sql<{ value: number }>(`SELECT * FROM ${tableName}`)

      expect(results).toBeDefined()
      expect(Array.isArray(results)).toBe(true)
    })
  })

  describe('aggregate() API', () => {
    it('should execute aggregation pipeline', async () => {
      const topic = uniqueTopic('compat-agg')
      await client.produce(topic, { type: 'purchase', amount: 100 })
      await client.produce(topic, { type: 'purchase', amount: 200 })
      await client.produce(topic, { type: 'refund', amount: 50 })

      const results = await client.aggregate(topic, [
        { $match: { type: 'purchase' } },
        { $group: { _id: null, total: { $sum: '$amount' }, count: { $count: {} } } },
      ])

      expect(results).toHaveLength(1)
      expect(results[0].total).toBe(300)
      expect(results[0].count).toBe(2)
    })

    it('should support $sort stage', async () => {
      const topic = uniqueTopic('compat-agg')
      await client.produce(topic, { type: 'purchase', amount: 100 })
      await client.produce(topic, { type: 'purchase', amount: 200 })
      await client.produce(topic, { type: 'refund', amount: 50 })

      const results = await client.aggregate(topic, [
        { $sort: { amount: -1 } },
        { $limit: 1 },
      ])

      expect(results[0].amount).toBe(200)
    })
  })

  // ==========================================================================
  // CONSUME API
  // ==========================================================================

  describe('consumeStream() API', () => {
    it('should return async iterator', async () => {
      const topic = uniqueTopic('compat-consume')
      await client.produce(topic, { id: 1 })

      const iterator = client.consumeStream<{ id: number }>(topic)

      expect(iterator[Symbol.asyncIterator]).toBeDefined()
      expect(typeof iterator[Symbol.asyncIterator]).toBe('function')
    })

    it('should consume messages with fromBeginning', async () => {
      const topic = uniqueTopic('compat-consume')
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })
      await client.produce(topic, { id: 3 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.consumeStream<{ id: number }>(topic, { fromBeginning: true })) {
        messages.push(msg)
        if (messages.length >= 3) break
      }

      expect(messages).toHaveLength(3)
      expect(messages[0]._value.id).toBe(1)
    })

    it('should consume from specific offset', async () => {
      const topic = uniqueTopic('compat-consume')
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })
      await client.produce(topic, { id: 3 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.consumeStream<{ id: number }>(topic, { offset: 1n })) {
        messages.push(msg)
        if (messages.length >= 2) break
      }

      expect(messages[0]._offset).toBe(1n)
    })
  })

  describe('consumer() API', () => {
    it('should create Consumer instance', () => {
      const config: ConsumerConfig = {
        groupId: 'test-group',
        topics: ['test-topic'],
      }

      const consumer = client.consumer(config)

      expect(consumer).toBeDefined()
    })
  })

  describe('shareGroup() API', () => {
    it('should create ShareGroup instance', () => {
      const config: ShareGroupConfig = {
        groupId: 'test-share-group',
        topics: ['test-topic'],
      }

      const shareGroup = client.shareGroup(config)

      expect(shareGroup).toBeDefined()
    })
  })

  // ==========================================================================
  // STREAMING API
  // ==========================================================================

  describe('stream() API', () => {
    it('should stream messages', async () => {
      const topic = uniqueTopic('compat-stream')
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })
      await client.produce(topic, { id: 3 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
        if (messages.length >= 3) break
      }

      expect(messages).toHaveLength(3)
    })

    it('should stream from specific offset', async () => {
      const topic = uniqueTopic('compat-stream')
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })
      await client.produce(topic, { id: 3 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { offset: 1n, follow: false })) {
        messages.push(msg)
        if (messages.length >= 2) break
      }

      expect(messages[0]._value.id).toBe(2)
    })
  })

  describe('tail() API', () => {
    it('should tail existing messages', async () => {
      const topic = uniqueTopic('compat-tail')
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.tail<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
    })
  })

  // ==========================================================================
  // TOPIC MANAGEMENT API
  // ==========================================================================

  describe('createTopic() API', () => {
    it('should create topic with partition count', async () => {
      const topicName = `compat-create-topic-${uniqueTestId()}`
      const config: PartitionConfig = { partitions: 3 }

      await client.createTopic(topicName, config)

      const partitionCount = await client.getPartitionCount(topicName)
      expect(partitionCount).toBe(3)
    })
  })

  describe('getPartitionCount() API', () => {
    it('should return partition count for topic', async () => {
      const topicName = `compat-partition-count-${uniqueTestId()}`
      await client.createTopic(topicName, { partitions: 5 })

      const count = await client.getPartitionCount(topicName)

      expect(count).toBe(5)
    })

    it('should return 1 for unknown topic', async () => {
      const count = await client.getPartitionCount('unknown-topic-xyz')

      expect(count).toBe(1)
    })
  })

  // ==========================================================================
  // TOPIC HANDLE FLUENT API
  // ==========================================================================

  describe('topic() fluent API', () => {
    it('should return topic handle with correct name', () => {
      const topic = client.topic('compat-topic-handle')

      expect(topic.name).toBe('compat-topic-handle')
    })

    it('should have produce method', async () => {
      const topic = client.topic<{ data: string }>('compat-topic-produce')

      const result = await topic.produce({ data: 'test' })

      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should have produceMany method', async () => {
      const topic = client.topic<{ data: string }>('compat-topic-produce-many')

      const result = await topic.produceMany([
        { value: { data: 'a' } },
        { value: { data: 'b' } },
      ])

      expect(result[0].offsets).toHaveLength(2)
    })

    it('should have find method', async () => {
      const topic = client.topic<{ id: number }>('compat-topic-find')
      await topic.produce({ id: 1 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of topic.find()) {
        messages.push(msg)
      }

      expect(messages.length).toBeGreaterThan(0)
    })

    it('should have findOne method', async () => {
      const topic = client.topic<{ id: number }>('compat-topic-findone')
      await topic.produce({ id: 42 })

      const message = await topic.findOne()

      expect(message?._value.id).toBe(42)
    })

    it('should have count method', async () => {
      const topic = client.topic<{ id: number }>('compat-topic-count')
      await topic.produce({ id: 1 })
      await topic.produce({ id: 2 })

      const count = await topic.count()

      expect(count).toBe(2)
    })

    it('should have consume method', () => {
      const topic = client.topic<{ id: number }>('compat-topic-consume')

      const iterator = topic.consume()

      expect(iterator[Symbol.asyncIterator]).toBeDefined()
    })

    it('should have tail method', async () => {
      const topic = client.topic<{ id: number }>('compat-topic-tail')
      await topic.produce({ id: 1 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of topic.tail({ follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
    })

    it('should have stream method', async () => {
      const topic = client.topic<{ id: number }>('compat-topic-stream')
      await topic.produce({ id: 1 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of topic.stream({ follow: false })) {
        messages.push(msg)
        if (messages.length >= 1) break
      }

      expect(messages.length).toBe(1)
    })
  })

  // ==========================================================================
  // ZERO-CONFIG KAFKA EXPORT
  // ==========================================================================

  describe('kafka default export', () => {
    it('should have topic method', () => {
      const topic = kafka.topic('compat-kafka-topic')

      expect(topic.name).toBe('compat-kafka-topic')
    })

    it('should have produce method', async () => {
      const result = await kafka.produce('compat-kafka-produce', { test: true })

      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should have find method', async () => {
      await kafka.produce('compat-kafka-find', { id: 1 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of kafka.find<{ id: number }>('compat-kafka-find')) {
        messages.push(msg)
      }

      expect(messages.length).toBeGreaterThan(0)
    })

    it('should have findOne method', async () => {
      await kafka.produce('compat-kafka-findone', { id: 42 })

      const message = await kafka.findOne<{ id: number }>('compat-kafka-findone')

      expect(message?._value.id).toBe(42)
    })

    it('should have count method', async () => {
      await kafka.produce('compat-kafka-count', { id: 1 })

      const count = await kafka.count('compat-kafka-count')

      expect(count).toBeGreaterThan(0)
    })

    // Skipped: SQL tests require DuckDB which is not available in workers environment.
    // DuckDB uses native bindings that don't work with vitest-pool-workers.
    it.skip('should have sql method', async () => {
      const topic = uniqueTopic('compat-kafka-sql')
      await kafka.produce(topic, { value: 1 })

      const tableName = topic.replace(/-/g, '_')
      const results = await kafka.sql(`SELECT * FROM ${tableName}`)

      expect(Array.isArray(results)).toBe(true)
    })

    it('should have consume method', () => {
      const iterator = kafka.consume('compat-kafka-consume')

      expect(iterator[Symbol.asyncIterator]).toBeDefined()
    })

    it('should have consumer method', () => {
      const consumer = kafka.consumer({ groupId: 'test' })

      expect(consumer).toBeDefined()
    })

    it('should have shareGroup method', () => {
      const shareGroup = kafka.shareGroup({ groupId: 'test' })

      expect(shareGroup).toBeDefined()
    })

    it('should have createTopic method', async () => {
      const topicName = `compat-kafka-create-${uniqueTestId()}`

      await kafka.createTopic(topicName, { partitions: 2 })

      const count = await kafka.getPartitionCount(topicName)
      expect(count).toBe(2)
    })

    it('should have getPartitionCount method', async () => {
      const count = await kafka.getPartitionCount('unknown-topic')

      expect(count).toBe(1)
    })

    it('should have aggregate method', async () => {
      await kafka.produce('compat-kafka-agg', { value: 10 })
      await kafka.produce('compat-kafka-agg', { value: 20 })

      const results = await kafka.aggregate('compat-kafka-agg', [
        { $group: { _id: null, total: { $sum: '$value' } } },
      ])

      expect(results[0].total).toBe(30)
    })

    it('should have stream method', async () => {
      await kafka.produce('compat-kafka-stream', { id: 1 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of kafka.stream<{ id: number }>('compat-kafka-stream', { follow: false })) {
        messages.push(msg)
        if (messages.length >= 1) break
      }

      expect(messages.length).toBe(1)
    })
  })

  // ==========================================================================
  // EXPORTS
  // ==========================================================================

  describe('module exports', () => {
    it('should export KafkaLakeClient class', () => {
      expect(KafkaLakeClient).toBeDefined()
      expect(typeof KafkaLakeClient).toBe('function')
    })

    it('should export createClient function', () => {
      expect(createClient).toBeDefined()
      expect(typeof createClient).toBe('function')
    })

    it('should export kafka object', () => {
      expect(kafka).toBeDefined()
      expect(typeof kafka).toBe('object')
    })

    it('should export MAX_SSE_MESSAGE_SIZE constant', () => {
      expect(MAX_SSE_MESSAGE_SIZE).toBeDefined()
      expect(typeof MAX_SSE_MESSAGE_SIZE).toBe('number')
    })
  })
})
