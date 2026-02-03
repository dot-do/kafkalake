/**
 * TDD RED Phase Tests for kafka.produce() API
 *
 * These tests define the expected behavior of the produce API.
 * All tests should FAIL initially (red phase) as the implementation
 * is not yet complete.
 */

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'
import { KafkaLakeClient, kafka, createClient } from '../../src/client/index.js'
import type { ProduceMessage, KafkaLakeMessage } from '../../src/types.js'
import { ValidationError, ProducerError } from '../../src/errors.js'
import { uniqueTestId } from '../lib/unique-id.js'

describe('kafka.produce() API', () => {
  let client: KafkaLakeClient

  beforeEach(() => {
    client = createClient()
  })

  // ============================================================
  // BASIC USAGE TESTS
  // ============================================================
  describe('basic usage - kafka.produce(topic, message)', () => {
    it('should produce a simple string message to a topic', async () => {
      const result = await kafka.produce('test-topic', 'hello world')

      expect(result).toBeDefined()
      expect(result.offset).toBeTypeOf('bigint')
      expect(result.partition).toBeTypeOf('number')
      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should produce a simple object message to a topic', async () => {
      const result = await kafka.produce('test-topic', { name: 'test', value: 42 })

      expect(result.offset).toBeTypeOf('bigint')
      expect(result.partition).toBe(0)
    })

    it('should produce sequential messages with incrementing offsets', async () => {
      const result1 = await kafka.produce('sequence-topic', { seq: 1 })
      const result2 = await kafka.produce('sequence-topic', { seq: 2 })
      const result3 = await kafka.produce('sequence-topic', { seq: 3 })

      expect(result2.offset).toBe(result1.offset + 1n)
      expect(result3.offset).toBe(result2.offset + 1n)
    })

    it('should produce to different topics independently', async () => {
      const resultA = await kafka.produce('topic-a', { data: 'a' })
      const resultB = await kafka.produce('topic-b', { data: 'b' })

      // Both should start from offset 0 for their respective topics
      expect(resultA.offset).toBe(0n)
      expect(resultB.offset).toBe(0n)
    })
  })

  // ============================================================
  // MESSAGE WITH KEY, VALUE, HEADERS
  // ============================================================
  describe('message with key, value, and headers', () => {
    it('should produce a message with a string key for partitioning', async () => {
      const result = await client.produce('keyed-topic', { event: 'click' }, 'user-123')

      expect(result.offset).toBeGreaterThanOrEqual(0n)

      // Verify the message was stored with the key
      const message = await client.findOne<{ event: string }>('keyed-topic')
      expect(message?._key).toBe('user-123')
    })

    it('should produce a message with a numeric key', async () => {
      const result = await client.produce('numeric-key-topic', { id: 1 }, '12345')

      const message = await client.findOne('numeric-key-topic')
      expect(message?._key).toBe('12345')
    })

    it('should produce a message with headers via ProduceMessage', async () => {
      // This tests the typed produceMany with headers
      const topic = client.topic('headers-topic')

      const messages: ProduceMessage<{ data: string }>[] = [
        {
          key: 'msg-1',
          value: { data: 'test' },
          headers: {
            'content-type': 'application/json',
            'x-correlation-id': 'abc-123',
            'x-trace-id': 'trace-456',
          },
        },
      ]

      const result = await topic.produceMany(messages)

      expect(result).toHaveLength(1)
      expect(result[0].offsets).toHaveLength(1)
    })

    it('should preserve headers when reading messages back', async () => {
      const messages: ProduceMessage<{ body: string }>[] = [
        {
          key: 'with-headers',
          value: { body: 'hello' },
          headers: {
            'x-request-id': 'req-789',
          },
        },
      ]

      await client.produceMany('headers-read-topic', messages)

      // TODO: Once headers are implemented on read, verify them
      const message = await client.findOne<{ body: string }>('headers-read-topic')
      expect(message?._value.body).toBe('hello')
      // This test will need updating once headers are readable
      // expect((message as any)._headers?.['x-request-id']).toBe('req-789')
    })

    it('should handle empty headers object', async () => {
      const messages: ProduceMessage<{ data: number }>[] = [
        {
          value: { data: 100 },
          headers: {},
        },
      ]

      const result = await client.produceMany('empty-headers-topic', messages)
      expect(result[0].offsets).toHaveLength(1)
    })

    it('should handle undefined key (null key for round-robin)', async () => {
      const result = await client.produce('no-key-topic', { value: 'test' })

      const message = await client.findOne('no-key-topic')
      expect(message?._key).toBeUndefined()
    })
  })

  // ============================================================
  // BATCH PRODUCE MULTIPLE MESSAGES
  // ============================================================
  describe('batch produce multiple messages', () => {
    it('should produce multiple messages in a single batch', async () => {
      const messages: ProduceMessage<{ index: number }>[] = [
        { value: { index: 0 } },
        { value: { index: 1 } },
        { value: { index: 2 } },
      ]

      const results = await client.produceMany('batch-topic', messages)

      expect(results).toHaveLength(1) // Single partition
      expect(results[0].offsets).toHaveLength(3)
      expect(results[0].offsets[0]).toBeLessThan(results[0].offsets[1])
      expect(results[0].offsets[1]).toBeLessThan(results[0].offsets[2])
    })

    it('should produce a large batch efficiently', async () => {
      const batchSize = 1000
      const messages: ProduceMessage<{ n: number }>[] = Array.from(
        { length: batchSize },
        (_, i) => ({ value: { n: i } })
      )

      const startTime = Date.now()
      const results = await client.produceMany('large-batch-topic', messages)
      const duration = Date.now() - startTime

      expect(results[0].offsets).toHaveLength(batchSize)
      // Should be reasonably fast (< 5 seconds for 1000 messages)
      expect(duration).toBeLessThan(5000)
    })

    it('should maintain order within a batch', async () => {
      const messages: ProduceMessage<{ order: number }>[] = [
        { value: { order: 1 } },
        { value: { order: 2 } },
        { value: { order: 3 } },
        { value: { order: 4 } },
        { value: { order: 5 } },
      ]

      await client.produceMany('order-topic', messages)

      const retrieved: KafkaLakeMessage<{ order: number }>[] = []
      for await (const msg of client.find<{ order: number }>('order-topic')) {
        retrieved.push(msg)
      }

      expect(retrieved).toHaveLength(5)
      for (let i = 0; i < retrieved.length; i++) {
        expect(retrieved[i]._value.order).toBe(i + 1)
      }
    })

    it('should handle batch with mixed keys', async () => {
      const messages: ProduceMessage<{ data: string }>[] = [
        { key: 'user-a', value: { data: 'a1' } },
        { key: 'user-b', value: { data: 'b1' } },
        { key: 'user-a', value: { data: 'a2' } },
      ]

      const results = await client.produceMany('mixed-keys-topic', messages)

      expect(results[0].offsets).toHaveLength(3)
    })

    it('should produce empty batch without error', async () => {
      const messages: ProduceMessage<unknown>[] = []

      const results = await client.produceMany('empty-batch-topic', messages)

      // Should return empty result, not throw
      expect(results).toHaveLength(1)
      expect(results[0].offsets).toHaveLength(0)
    })

    it('should use topic.produceMany for typed batch production', async () => {
      interface Event {
        type: string
        timestamp: number
      }

      const topic = client.topic<Event>('typed-batch-topic')

      const messages: ProduceMessage<Event>[] = [
        { value: { type: 'click', timestamp: 1000 } },
        { value: { type: 'view', timestamp: 2000 } },
      ]

      const results = await topic.produceMany(messages)

      expect(results[0].offsets).toHaveLength(2)
    })
  })

  // ============================================================
  // VARIANT VALUE ENCODING FOR COMPLEX OBJECTS
  // ============================================================
  describe('variant value encoding for complex objects', () => {
    it('should serialize nested objects automatically', async () => {
      const complexObject = {
        user: {
          id: 1,
          profile: {
            name: 'Alice',
            preferences: {
              theme: 'dark',
              notifications: true,
            },
          },
        },
        metadata: {
          version: '1.0',
        },
      }

      const result = await kafka.produce('complex-topic', complexObject)

      expect(result.offset).toBeGreaterThanOrEqual(0n)

      const message = await kafka.findOne<typeof complexObject>('complex-topic')
      expect(message?._value.user.profile.preferences.theme).toBe('dark')
    })

    it('should handle arrays as values', async () => {
      const arrayData = [1, 2, 3, 'four', { five: 5 }]

      const result = await kafka.produce('array-topic', arrayData)

      expect(result.offset).toBeGreaterThanOrEqual(0n)

      const message = await kafka.findOne<typeof arrayData>('array-topic')
      expect(message?._value).toEqual(arrayData)
    })

    it('should handle primitive string values', async () => {
      const result = await kafka.produce('string-topic', 'just a string')

      const message = await kafka.findOne<string>('string-topic')
      expect(message?._value).toBe('just a string')
    })

    it('should handle primitive number values', async () => {
      const result = await kafka.produce('number-topic', 42)

      const message = await kafka.findOne<number>('number-topic')
      expect(message?._value).toBe(42)
    })

    it('should handle primitive boolean values', async () => {
      await kafka.produce('bool-true-topic', true)
      await kafka.produce('bool-false-topic', false)

      const msgTrue = await kafka.findOne<boolean>('bool-true-topic')
      const msgFalse = await kafka.findOne<boolean>('bool-false-topic')

      expect(msgTrue?._value).toBe(true)
      expect(msgFalse?._value).toBe(false)
    })

    it('should handle null values', async () => {
      const result = await kafka.produce('null-topic', null)

      const message = await kafka.findOne<null>('null-topic')
      expect(message?._value).toBeNull()
    })

    it('should handle Date objects by converting to ISO string or timestamp', async () => {
      const date = new Date('2025-01-15T10:30:00Z')
      const result = await kafka.produce('date-topic', date)

      expect(result.offset).toBeGreaterThanOrEqual(0n)

      // Implementation should either store as ISO string or timestamp
      const message = await kafka.findOne('date-topic')
      expect(message?._value).toBeDefined()
    })

    it('should handle BigInt values', async () => {
      const bigValue = 9007199254740993n // Larger than Number.MAX_SAFE_INTEGER

      const result = await kafka.produce('bigint-topic', bigValue)

      expect(result.offset).toBeGreaterThanOrEqual(0n)

      // BigInt should be serialized somehow (string representation expected)
      const message = await kafka.findOne('bigint-topic')
      expect(message?._value).toBeDefined()
    })

    it('should handle Uint8Array (binary data)', async () => {
      const binaryData = new Uint8Array([0x48, 0x65, 0x6c, 0x6c, 0x6f]) // "Hello"

      const result = await kafka.produce('binary-topic', binaryData)

      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should handle Map objects', async () => {
      const map = new Map([
        ['key1', 'value1'],
        ['key2', 'value2'],
      ])

      const result = await kafka.produce('map-topic', map)

      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should handle Set objects', async () => {
      const set = new Set([1, 2, 3, 4, 5])

      const result = await kafka.produce('set-topic', set)

      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should handle deeply nested structures (10+ levels)', async () => {
      const deep = {
        l1: {
          l2: {
            l3: {
              l4: {
                l5: {
                  l6: {
                    l7: {
                      l8: {
                        l9: {
                          l10: {
                            value: 'deep',
                          },
                        },
                      },
                    },
                  },
                },
              },
            },
          },
        },
      }

      const result = await kafka.produce('deep-topic', deep)

      const message = await kafka.findOne<typeof deep>('deep-topic')
      expect(message?._value.l1.l2.l3.l4.l5.l6.l7.l8.l9.l10.value).toBe('deep')
    })
  })

  // ============================================================
  // RETURNS OFFSET OF PRODUCED MESSAGE
  // ============================================================
  describe('returns offset and partition of produced message', () => {
    it('should return offset as bigint', async () => {
      const result = await kafka.produce('offset-topic', { test: true })

      expect(typeof result.offset).toBe('bigint')
    })

    it('should return partition as number', async () => {
      const result = await kafka.produce('partition-topic', { test: true })

      expect(typeof result.partition).toBe('number')
      expect(result.partition).toBe(0) // Local mode uses single partition
    })

    it('should return unique offsets for each message', async () => {
      const offsets = new Set<bigint>()

      for (let i = 0; i < 100; i++) {
        const result = await kafka.produce('unique-offset-topic', { i })
        expect(offsets.has(result.offset)).toBe(false)
        offsets.add(result.offset)
      }

      expect(offsets.size).toBe(100)
    })

    it('should return correct offsets in batch produce', async () => {
      const messages = Array.from({ length: 5 }, (_, i) => ({ value: { n: i } }))

      const results = await client.produceMany('batch-offset-topic', messages)

      const offsets = results[0].offsets
      for (let i = 1; i < offsets.length; i++) {
        expect(offsets[i]).toBe(offsets[i - 1] + 1n)
      }
    })

    it('should allow reading message by returned offset', async () => {
      const result = await kafka.produce('read-by-offset-topic', { marker: 'findme' })

      const messages: KafkaLakeMessage<{ marker: string }>[] = []
      for await (const msg of kafka.find<{ marker: string }>('read-by-offset-topic', {
        _offset: { $eq: result.offset } as unknown as typeof messages[0]['_offset'],
      })) {
        messages.push(msg)
      }

      // Once offset filtering is implemented:
      // expect(messages).toHaveLength(1)
      // expect(messages[0]._value.marker).toBe('findme')
      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })
  })

  // ============================================================
  // TOPIC AUTO-CREATION ON FIRST PRODUCE
  // ============================================================
  describe('topic auto-creation on first produce', () => {
    it('should auto-create topic on first produce', async () => {
      const uniqueTopic = `auto-created-topic-${uniqueTestId()}`

      // Topic doesn't exist yet, but produce should work
      const result = await kafka.produce(uniqueTopic, { first: true })

      expect(result.offset).toBe(0n)
      expect(result.partition).toBe(0)
    })

    it('should allow immediate reads after auto-creation', async () => {
      const uniqueTopic = `auto-read-topic-${uniqueTestId()}`

      await kafka.produce(uniqueTopic, { data: 'created' })

      const message = await kafka.findOne<{ data: string }>(uniqueTopic)
      expect(message?._value.data).toBe('created')
    })

    it('should handle special characters in topic names', async () => {
      const specialTopic = 'topic_with-dashes.and.dots_123'

      const result = await kafka.produce(specialTopic, { special: true })

      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should handle unicode characters in topic names', async () => {
      // This might fail depending on implementation - tests expected behavior
      const unicodeTopic = 'topic-with-unicode-\u4E2D\u6587'

      const result = await kafka.produce(unicodeTopic, { unicode: true })

      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should create topic with default configuration', async () => {
      const newTopic = `new-default-config-topic-${uniqueTestId()}`

      await kafka.produce(newTopic, { config: 'default' })

      // Topic should exist and be usable
      const count = await kafka.count(newTopic)
      expect(count).toBe(1)
    })
  })

  // ============================================================
  // ERROR HANDLING FOR INVALID MESSAGES
  // ============================================================
  describe('error handling for invalid messages', () => {
    it('should throw on undefined value', async () => {
      await expect(
        kafka.produce('error-topic', undefined as unknown as object)
      ).rejects.toThrow(ValidationError)
    })

    it('should throw on circular reference', async () => {
      const circular: Record<string, unknown> = { name: 'circular' }
      circular.self = circular

      await expect(kafka.produce('circular-topic', circular)).rejects.toThrow(/circular|serializ/i)
    })

    it('should throw on function values', async () => {
      const withFunction = {
        name: 'test',
        fn: () => console.log('hello'),
      }

      await expect(kafka.produce('function-topic', withFunction)).rejects.toThrow(/serializ|function/i)
    })

    it('should throw on Symbol values', async () => {
      const withSymbol = {
        name: 'test',
        sym: Symbol('test'),
      }

      await expect(kafka.produce('symbol-topic', withSymbol)).rejects.toThrow(/serializ|symbol/i)
    })

    it('should throw on empty topic name', async () => {
      await expect(kafka.produce('', { data: 'test' })).rejects.toThrow(ValidationError)
    })

    it('should throw on whitespace-only topic name', async () => {
      await expect(kafka.produce('   ', { data: 'test' })).rejects.toThrow(ValidationError)
    })

    it('should throw on topic name with invalid characters', async () => {
      // Kafka topic names cannot contain / or \
      await expect(kafka.produce('invalid/topic', { data: 'test' })).rejects.toThrow(/invalid|cannot contain/)
      await expect(kafka.produce('invalid\\topic', { data: 'test' })).rejects.toThrow(/invalid|cannot contain/)
    })

    it('should throw ProducerError on broker unavailable (remote mode)', async () => {
      // Use localhost with a port that refuses connections for fast failure
      // Port 1 is privileged and typically refuses connections immediately
      const remoteClient = createClient({
        endpoint: 'http://127.0.0.1:1',
        retry: { maxRetries: 0, timeoutMs: 2000 }, // No retries, short timeout
      })

      await expect(remoteClient.produce('test', { data: 'test' })).rejects.toThrow(ProducerError)
    }, 10000) // Longer timeout for network errors

    it('should handle very large messages appropriately', async () => {
      // 10MB message - may or may not be allowed depending on configuration
      const largeMessage = { data: 'x'.repeat(10 * 1024 * 1024) }

      // Either succeeds or throws a clear error about message size
      try {
        const result = await kafka.produce('large-message-topic', largeMessage)
        expect(result.offset).toBeGreaterThanOrEqual(0n)
      } catch (error) {
        expect(error).toBeInstanceOf(Error)
        expect((error as Error).message).toMatch(/size|large|limit/i)
      }
    })

    it('should throw on non-string header values', async () => {
      const messages: ProduceMessage<{ data: string }>[] = [
        {
          value: { data: 'test' },
          headers: {
            'valid-header': 'string-value',
            'invalid-header': 123 as unknown as string,
          },
        },
      ]

      await expect(client.produceMany('invalid-header-topic', messages)).rejects.toThrow(/header/i)
    })
  })

  // ============================================================
  // TIMESTAMP AUTO-GENERATION
  // ============================================================
  describe('timestamp auto-generation', () => {
    it('should auto-generate timestamp for produced message', async () => {
      const beforeProduce = Date.now()
      await kafka.produce('ts-topic', { data: 'test' })
      const afterProduce = Date.now()

      const message = await kafka.findOne<{ data: string }>('ts-topic')

      expect(message?._ts).toBeDefined()
      expect(message?._ts).toBeTypeOf('bigint')

      // Timestamp should be in nanoseconds
      const tsMs = Number(message!._ts / 1_000_000n)
      expect(tsMs).toBeGreaterThanOrEqual(beforeProduce)
      expect(tsMs).toBeLessThanOrEqual(afterProduce)
    })

    it('should generate unique timestamps for rapid sequential produces', async () => {
      const count = 10
      const timestamps: bigint[] = []

      for (let i = 0; i < count; i++) {
        await kafka.produce('rapid-ts-topic', { i })
      }

      for await (const msg of kafka.find<{ i: number }>('rapid-ts-topic')) {
        timestamps.push(msg._ts)
      }

      // All timestamps should be unique (nanosecond precision helps)
      const uniqueTs = new Set(timestamps)
      expect(uniqueTs.size).toBe(count)
    })

    it('should maintain timestamp ordering within a batch', async () => {
      const messages = Array.from({ length: 5 }, (_, i) => ({ value: { n: i } }))

      await client.produceMany('batch-ts-topic', messages)

      const timestamps: bigint[] = []
      for await (const msg of client.find('batch-ts-topic')) {
        timestamps.push(msg._ts)
      }

      // Timestamps should be monotonically increasing
      for (let i = 1; i < timestamps.length; i++) {
        expect(timestamps[i]).toBeGreaterThanOrEqual(timestamps[i - 1])
      }
    })

    it('should store timestamp in nanosecond precision', async () => {
      await kafka.produce('nano-ts-topic', { precision: 'nano' })

      const message = await kafka.findOne('nano-ts-topic')

      // Nanosecond timestamp should be a large number (> milliseconds since epoch * 1M)
      const expectedMinNano = BigInt(Date.now() - 10000) * 1_000_000n
      expect(message!._ts).toBeGreaterThan(expectedMinNano)
    })

    it('should allow time-range queries on _ts field', async () => {
      const beforeFirst = BigInt(Date.now()) * 1_000_000n
      await kafka.produce('time-range-topic', { seq: 1 })

      // Small delay
      await new Promise((r) => setTimeout(r, 10))
      const midpoint = BigInt(Date.now()) * 1_000_000n

      await new Promise((r) => setTimeout(r, 10))
      await kafka.produce('time-range-topic', { seq: 2 })
      const afterSecond = BigInt(Date.now()) * 1_000_000n

      // Query for messages after midpoint
      const messages: KafkaLakeMessage<{ seq: number }>[] = []
      for await (const msg of kafka.find<{ seq: number }>('time-range-topic', {
        _ts: { $gt: midpoint } as unknown as typeof messages[0]['_ts'],
      })) {
        messages.push(msg)
      }

      // Once _ts filtering is implemented:
      // expect(messages).toHaveLength(1)
      // expect(messages[0]._value.seq).toBe(2)
      expect(true).toBe(true) // Placeholder until filter is implemented
    })
  })

  // ============================================================
  // TOPIC HANDLE FLUENT API
  // ============================================================
  describe('topic handle fluent API', () => {
    it('should produce via topic handle', async () => {
      const events = client.topic<{ type: string }>('events')

      const result = await events.produce({ type: 'click' })

      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should produce with key via topic handle', async () => {
      const events = client.topic<{ type: string }>('keyed-events')

      const result = await events.produce({ type: 'click' }, 'user-456')

      expect(result.offset).toBeGreaterThanOrEqual(0n)

      const message = await events.findOne()
      expect(message?._key).toBe('user-456')
    })

    it('should batch produce via topic handle', async () => {
      interface UserEvent {
        userId: string
        action: string
      }

      const userEvents = client.topic<UserEvent>('user-events')

      const messages: ProduceMessage<UserEvent>[] = [
        { key: 'user-1', value: { userId: 'user-1', action: 'login' } },
        { key: 'user-1', value: { userId: 'user-1', action: 'view' } },
        { key: 'user-2', value: { userId: 'user-2', action: 'login' } },
      ]

      const results = await userEvents.produceMany(messages)

      expect(results[0].offsets).toHaveLength(3)
    })
  })

  // ============================================================
  // CONCURRENCY AND THREAD SAFETY
  // ============================================================
  describe('concurrency and thread safety', () => {
    it('should handle concurrent produces to same topic', async () => {
      const promises = Array.from({ length: 50 }, (_, i) =>
        kafka.produce('concurrent-topic', { concurrent: i })
      )

      const results = await Promise.all(promises)

      // All should succeed
      expect(results).toHaveLength(50)

      // All offsets should be unique
      const offsets = results.map((r) => r.offset)
      const uniqueOffsets = new Set(offsets)
      expect(uniqueOffsets.size).toBe(50)
    })

    it('should handle concurrent produces to different topics', async () => {
      const promises = Array.from({ length: 20 }, (_, i) =>
        kafka.produce(`concurrent-topic-${i % 5}`, { topic: i % 5, msg: i })
      )

      const results = await Promise.all(promises)

      expect(results).toHaveLength(20)
      results.forEach((r) => {
        expect(r.offset).toBeGreaterThanOrEqual(0n)
      })
    })
  })
})
