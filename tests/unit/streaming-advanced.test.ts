/**
 * Advanced streaming edge case tests for KafkaLake
 *
 * Tests cover:
 * 1. Long-lived stream failure recovery
 * 2. Backpressure handling
 * 3. Stream reconnection with offset recovery
 * 4. High-throughput scenarios
 * 5. Error scenarios
 *
 * All tests use real KafkaLakeClient instances with local mode - no mocking.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { KafkaLakeClient, createClient } from '../../src/client/index.js'
import type { KafkaLakeMessage } from '../../src/types.js'
import { uniqueTestId } from '../lib/unique-id.js'

describe('Streaming Advanced Edge Cases', () => {
  let client: KafkaLakeClient

  beforeEach(() => {
    // Create a fresh client for each test using local mode
    client = createClient()
  })

  describe('1. Long-lived Stream Failure Recovery', () => {
    it('should track last received offset for potential reconnection', async () => {
      const topic = `test-offset-tracking-${uniqueTestId()}`

      // Produce messages
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })
      await client.produce(topic, { id: 3 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      let lastOffset: bigint | undefined

      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
        lastOffset = msg._offset
      }

      expect(messages.length).toBe(3)
      expect(lastOffset).toBe(2n)
    })

    it('should allow resuming from last committed offset after connection drop', async () => {
      const topic = `test-resume-offset-${uniqueTestId()}`

      // Produce initial messages
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })

      // First read - get messages 0 and 1
      const messages1: KafkaLakeMessage<{ id: number }>[] = []
      let lastOffset = 0n

      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages1.push(msg)
        lastOffset = msg._offset
      }

      expect(messages1.length).toBe(2)
      expect(lastOffset).toBe(1n)

      // Produce more messages
      await client.produce(topic, { id: 3 })
      await client.produce(topic, { id: 4 })

      // Second read - resume from offset 2
      const messages2: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, {
        offset: lastOffset + 1n,
        follow: false,
      })) {
        messages2.push(msg)
      }

      expect(messages2.length).toBe(2)
      expect(messages2[0]._offset).toBe(2n)
      expect(messages2[0]._value.id).toBe(3)
    })

    it('should not lose messages when reconnecting after failure', async () => {
      const topic = `test-no-loss-${uniqueTestId()}`
      const allMessages: number[] = []

      // Produce first batch
      for (let i = 1; i <= 5; i++) {
        await client.produce(topic, { id: i })
      }

      // First stream - get messages 1-5
      let lastSeenOffset = -1n
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        allMessages.push(msg._value.id)
        lastSeenOffset = msg._offset
      }

      // Produce second batch (messages 6-10)
      for (let i = 6; i <= 10; i++) {
        await client.produce(topic, { id: i })
      }

      // Second stream from last offset + 1
      for await (const msg of client.stream<{ id: number }>(topic, {
        offset: lastSeenOffset + 1n,
        follow: false,
      })) {
        allMessages.push(msg._value.id)
      }

      // Verify all messages received in order with no duplicates
      expect(allMessages).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
    })
  })

  describe('2. Backpressure Handling', () => {
    it('should handle slow consumer with fast producer', async () => {
      const topic = `test-backpressure-${uniqueTestId()}`

      // Produce 100 messages
      for (let i = 1; i <= 100; i++) {
        await client.produce(topic, { id: i })
      }

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      let processCount = 0

      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        // Simulate slow consumer processing
        await new Promise((resolve) => setTimeout(resolve, 1))
        messages.push(msg)
        processCount++
      }

      expect(messages.length).toBe(100)
      expect(processCount).toBe(100)
      // Verify all messages received in order
      for (let i = 0; i < 100; i++) {
        expect(messages[i]._value.id).toBe(i + 1)
      }
    })

    it('should handle multiple large messages without memory issues', async () => {
      const topic = `test-large-messages-${uniqueTestId()}`

      // Create large messages (1KB per message)
      const largeData = 'x'.repeat(1000)
      for (let i = 1; i <= 50; i++) {
        await client.produce(topic, { id: i, data: largeData })
      }

      let messageCount = 0
      for await (const _msg of client.stream(topic, { follow: false })) {
        messageCount++
      }

      expect(messageCount).toBe(50)
    })

    it('should respect iteration control when consumer breaks early', async () => {
      const topic = `test-early-break-${uniqueTestId()}`

      // Produce 100 messages
      for (let i = 1; i <= 100; i++) {
        await client.produce(topic, { id: i })
      }

      const messages: KafkaLakeMessage<{ id: number }>[] = []

      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
        if (messages.length >= 10) break // Early break
      }

      expect(messages.length).toBe(10)
    })
  })

  describe('3. Stream Reconnection with Offset Recovery', () => {
    it('should reconnect from last committed offset', async () => {
      const topic = `test-reconnect-${uniqueTestId()}`

      // Produce 53 messages (offsets 0-52)
      for (let i = 0; i < 53; i++) {
        await client.produce(topic, { id: i + 51 })
      }

      const committedOffset = 50n

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, {
        offset: committedOffset,
        follow: false,
      })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(3)
      expect(messages[0]._offset).toBe(50n)
    })

    it('should support resume from beginning option', async () => {
      const topic = `test-from-beginning-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, {
        offset: 0n, // From beginning
        follow: false,
      })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
      expect(messages[0]._offset).toBe(0n)
    })
  })

  describe('4. High-Throughput Scenarios', () => {
    it('should handle 1000+ messages consumption', async () => {
      const topic = `test-high-throughput-${uniqueTestId()}`
      const messageCount = 1000

      // Produce 1000 messages
      for (let i = 0; i < messageCount; i++) {
        await client.produce(topic, { id: i + 1 })
      }

      let count = 0
      let lastOffset = -1n
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        count++
        // Verify ordering
        expect(msg._offset).toBe(lastOffset + 1n)
        lastOffset = msg._offset
      }

      expect(count).toBe(1000)
    })

    it('should handle concurrent stream instances on different topics', async () => {
      const topic1 = `test-concurrent-1-${uniqueTestId()}`
      const topic2 = `test-concurrent-2-${uniqueTestId()}`

      // Produce messages to both topics
      for (let i = 0; i < 50; i++) {
        await client.produce(topic1, { topic: 'topic1', id: i })
        await client.produce(topic2, { topic: 'topic2', id: i })
      }

      const topic1Messages: unknown[] = []
      const topic2Messages: unknown[] = []

      // Run both streams concurrently
      await Promise.all([
        (async () => {
          for await (const msg of client.stream(topic1, { follow: false })) {
            topic1Messages.push(msg)
          }
        })(),
        (async () => {
          for await (const msg of client.stream(topic2, { follow: false })) {
            topic2Messages.push(msg)
          }
        })(),
      ])

      expect(topic1Messages.length).toBe(50)
      expect(topic2Messages.length).toBe(50)
    })

    it('should handle stream with filtering', async () => {
      const topic = `test-filtering-${uniqueTestId()}`

      // Create 100 messages, only 10 match filter
      for (let i = 0; i < 100; i++) {
        await client.produce(topic, {
          id: i + 1,
          category: i % 10 === 0 ? 'important' : 'normal',
        })
      }

      const messages: KafkaLakeMessage<{ id: number; category: string }>[] = []
      for await (const msg of client.stream<{ id: number; category: string }>(
        topic,
        { filter: { category: 'important' }, follow: false }
      )) {
        messages.push(msg)
      }

      // Should have filtered to only important messages
      expect(messages.length).toBe(10)
      expect(messages.every((m) => m._value.category === 'important')).toBe(true)
    })

    it('should handle rapid sequential streams', async () => {
      const streamCount = 5

      for (let s = 0; s < streamCount; s++) {
        const topic = `test-rapid-${s}-${uniqueTestId()}`

        // Produce messages for this stream
        for (let i = 0; i < 10; i++) {
          await client.produce(topic, { stream: s, id: i })
        }

        let count = 0
        for await (const _msg of client.stream(topic, { follow: false })) {
          count++
        }
        expect(count).toBe(10)
      }
    })
  })

  describe('5. Error Scenarios', () => {
    it('should handle server-side stream termination', async () => {
      const topic = `test-termination-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })
      // Stream ends normally after these messages

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
      }

      // Should receive all messages before termination
      expect(messages.length).toBe(2)
    })

    it('should handle empty stream gracefully', async () => {
      const topic = `test-empty-stream-${uniqueTestId()}`

      // Don't produce any messages
      const messages: unknown[] = []
      for await (const msg of client.stream(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(0)
    })

    it('should handle extremely large single message', async () => {
      const topic = `test-large-single-${uniqueTestId()}`
      const largePayload = { data: 'x'.repeat(100000) } // 100KB payload

      await client.produce(topic, largePayload)
      await client.produce(topic, { id: 2 })

      const messages: unknown[] = []
      for await (const msg of client.stream(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
    })
  })

  describe('Edge Case: Offset Types', () => {
    it('should handle bigint offsets correctly', async () => {
      const topic = `test-bigint-offset-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
      expect(typeof messages[0]._offset).toBe('bigint')
      expect(messages[0]._offset).toBe(0n)
    })
  })

  describe('Edge Case: Timestamp Handling', () => {
    it('should handle nanosecond timestamps correctly', async () => {
      const topic = `test-timestamps-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
      expect(typeof messages[0]._ts).toBe('bigint')
      // Timestamp should be in nanoseconds (large number)
      expect(messages[0]._ts).toBeGreaterThan(1_000_000_000_000_000_000n)
    })
  })

  describe('Edge Case: Partition Handling', () => {
    it('should correctly track partition in messages', async () => {
      const topic = `test-partition-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
      expect(messages[0]._partition).toBe(0)
      expect(messages[1]._partition).toBe(0)
    })
  })

  describe('Edge Case: Message Key Handling', () => {
    it('should handle string keys correctly', async () => {
      const topic = `test-string-keys-${uniqueTestId()}`

      await client.produce(topic, { id: 1 }, 'user-123')
      await client.produce(topic, { id: 2 }, 'user-456')

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
      expect(messages[0]._key).toBe('user-123')
      expect(messages[1]._key).toBe('user-456')
    })

    it('should handle missing keys (undefined)', async () => {
      const topic = `test-missing-keys-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
      expect(messages[0]._key).toBeUndefined()
      expect(messages[1]._key).toBeUndefined()
    })
  })

  describe('Edge Case: Special Character Handling', () => {
    it('should handle messages with unicode characters', async () => {
      const topic = `test-unicode-${uniqueTestId()}`

      await client.produce(topic, { text: 'Hello \u4e16\u754c \ud83c\udf1f \u0416\u0434\u0440\u0430\u0432\u0441\u0442\u0432\u0443\u0439' })

      const messages: KafkaLakeMessage<{ text: string }>[] = []
      for await (const msg of client.stream<{ text: string }>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
      expect(messages[0]._value.text).toContain('Hello')
    })

    it('should handle messages with escaped characters', async () => {
      const topic = `test-escaped-${uniqueTestId()}`

      await client.produce(topic, { text: 'Line1\nLine2\tTabbed\r\nCRLF' })

      const messages: KafkaLakeMessage<{ text: string }>[] = []
      for await (const msg of client.stream<{ text: string }>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
      expect(messages[0]._value.text).toBe('Line1\nLine2\tTabbed\r\nCRLF')
    })

    it('should handle messages with nested objects and arrays', async () => {
      const topic = `test-nested-${uniqueTestId()}`
      const complexValue = {
        nested: {
          deep: {
            array: [1, 2, { key: 'value' }],
          },
        },
        list: ['a', 'b', 'c'],
      }

      await client.produce(topic, complexValue)

      const messages: KafkaLakeMessage<typeof complexValue>[] = []
      for await (const msg of client.stream<typeof complexValue>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
      expect(messages[0]._value.nested.deep.array).toEqual([1, 2, { key: 'value' }])
      expect(messages[0]._value.list).toEqual(['a', 'b', 'c'])
    })
  })

  describe('Edge Case: Stream Iteration Control', () => {
    it('should properly clean up when iteration is stopped with return()', async () => {
      const topic = `test-return-cleanup-${uniqueTestId()}`

      // Produce 100 messages
      for (let i = 1; i <= 100; i++) {
        await client.produce(topic, { id: i })
      }

      const iterator = client.stream<{ id: number }>(topic, { follow: false })[Symbol.asyncIterator]()

      // Consume only 3 messages
      await iterator.next()
      await iterator.next()
      await iterator.next()

      // Explicitly call return() to stop iteration
      const result = await iterator.return?.()
      expect(result?.done).toBe(true)
    })

    it('should handle iterator completing after all messages consumed', async () => {
      const topic = `test-complete-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })

      const iterator = client.stream<{ id: number }>(topic, { follow: false })[Symbol.asyncIterator]()

      // Consume all messages
      const result1 = await iterator.next()
      expect(result1.done).toBe(false)
      expect(result1.value?._value.id).toBe(1)

      const result2 = await iterator.next()
      expect(result2.done).toBe(false)
      expect(result2.value?._value.id).toBe(2)

      // After all messages consumed, iterator should complete
      const result3 = await iterator.next()
      expect(result3.done).toBe(true)
      expect(result3.value).toBeUndefined()
    })
  })

  describe('Edge Case: Filter Options', () => {
    it('should filter messages by equality', async () => {
      const topic = `test-filter-equality-${uniqueTestId()}`

      await client.produce(topic, { type: 'click', id: 1 })
      await client.produce(topic, { type: 'view', id: 2 })
      await client.produce(topic, { type: 'click', id: 3 })

      const messages: unknown[] = []
      for await (const msg of client.stream(topic, {
        filter: { type: 'click' },
        follow: false,
      })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
    })

    it('should filter messages with complex expressions', async () => {
      const topic = `test-filter-complex-${uniqueTestId()}`

      await client.produce(topic, { count: 5, type: 'click' })
      await client.produce(topic, { count: 10, type: 'view' })
      await client.produce(topic, { count: 15, type: 'click' })
      await client.produce(topic, { count: 3, type: 'click' })

      const messages: KafkaLakeMessage<{ count: number; type: string }>[] = []
      for await (const msg of client.stream<{ count: number; type: string }>(topic, {
        filter: {
          count: { $gt: 4 },
          type: 'click',
        },
        follow: false,
      })) {
        messages.push(msg)
      }

      // Should have click events with count > 4
      expect(messages.length).toBe(2)
      expect(messages.every((m) => m._value.type === 'click' && m._value.count > 4)).toBe(true)
    })
  })

  describe('Edge Case: Zero Offset Handling', () => {
    it('should handle offset 0 correctly', async () => {
      const topic = `test-offset-zero-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, {
        offset: 0n,
        follow: false,
      })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
      expect(messages[0]._offset).toBe(0n)
    })

    it('should differentiate between undefined offset and 0n offset', async () => {
      const topic = `test-offset-diff-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })

      // Without offset (undefined) - should start from 0
      const messages1: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages1.push(msg)
      }

      // With explicit 0n offset
      const messages2: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, {
        offset: 0n,
        follow: false,
      })) {
        messages2.push(msg)
      }

      // Both should work and return the same message
      expect(messages1.length).toBe(1)
      expect(messages2.length).toBe(1)
      expect(messages1[0]._offset).toBe(0n)
      expect(messages2[0]._offset).toBe(0n)
    })
  })

  describe('Edge Case: Rapid Reconnection Patterns', () => {
    it('should handle rapid consecutive connections', async () => {
      // Simulate 5 rapid reconnections to different topics
      for (let i = 0; i < 5; i++) {
        const topic = `test-rapid-reconnect-${i}-${uniqueTestId()}`

        await client.produce(topic, { connection: i, seq: 0 })
        await client.produce(topic, { connection: i, seq: 1 })

        const messages: unknown[] = []
        for await (const msg of client.stream(topic, { follow: false })) {
          messages.push(msg)
        }
        expect(messages.length).toBe(2)
      }
    })

    it('should maintain offset consistency across reconnections', async () => {
      const topic = `test-offset-consistency-${uniqueTestId()}`
      const allOffsets: bigint[] = []

      // First connection - produce and read 5 messages
      for (let i = 0; i < 5; i++) {
        await client.produce(topic, { batch: 1, id: i })
      }

      for await (const msg of client.stream<{ batch: number; id: number }>(topic, { follow: false })) {
        allOffsets.push(msg._offset)
      }

      const lastOffset = allOffsets[allOffsets.length - 1]

      // Produce more messages
      for (let i = 0; i < 5; i++) {
        await client.produce(topic, { batch: 2, id: i })
      }

      // Second connection from last offset + 1
      for await (const msg of client.stream<{ batch: number; id: number }>(topic, {
        offset: lastOffset + 1n,
        follow: false,
      })) {
        allOffsets.push(msg._offset)
      }

      // Verify sequential offsets with no gaps
      expect(allOffsets.length).toBe(10)
      for (let i = 0; i < allOffsets.length; i++) {
        expect(allOffsets[i]).toBe(BigInt(i))
      }
    })
  })

  describe('Edge Case: Memory Pressure Scenarios', () => {
    it('should handle many small messages without memory issues', async () => {
      const topic = `test-memory-small-${uniqueTestId()}`
      const messageCount = 500

      // Create 500 small messages
      for (let i = 0; i < messageCount; i++) {
        await client.produce(topic, { id: i + 1 })
      }

      let count = 0
      for await (const _msg of client.stream(topic, { follow: false })) {
        count++
      }

      expect(count).toBe(500)
    })

    it('should handle medium-sized messages efficiently', async () => {
      const topic = `test-memory-medium-${uniqueTestId()}`

      // 10KB payload per message
      const mediumPayload = 'x'.repeat(10000)
      for (let i = 0; i < 20; i++) {
        await client.produce(topic, { id: i + 1, data: mediumPayload })
      }

      let count = 0
      for await (const msg of client.stream<{ id: number; data: string }>(topic, { follow: false })) {
        count++
        expect(msg._value.data.length).toBe(10000)
      }

      expect(count).toBe(20)
    })
  })
})
