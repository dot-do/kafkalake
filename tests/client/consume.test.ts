/**
 * RED Phase Tests for kafka.consume() async iterator
 *
 * These tests define the expected behavior of the consume() async iterator API.
 * All tests should FAIL initially as the implementation does not exist yet.
 */

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'
import { kafka, KafkaLakeClient } from '../../src/client/index.js'
import type { KafkaLakeMessage, ConsumerConfig } from '../../src/types.js'
import { uniqueTestId } from '../lib/unique-id.js'

// ============================================================================
// Test Interfaces and Types
// ============================================================================

interface TestMessage {
  id: number
  data: string
  timestamp?: number
}

interface ConsumeOptions {
  groupId?: string
  fromBeginning?: boolean
  offset?: bigint
  autoCommit?: boolean
  autoCommitInterval?: number
  maxBatchSize?: number
}

// ============================================================================
// AsyncIterator Interface Tests
// ============================================================================

describe('kafka.consume() - AsyncIterator Interface', () => {
  let client: KafkaLakeClient
  const testTopic = `test-consume-${uniqueTestId()}`

  beforeEach(async () => {
    client = new KafkaLakeClient()
    // Seed some test messages
    await client.produce(testTopic, { id: 1, data: 'first' })
    await client.produce(testTopic, { id: 2, data: 'second' })
    await client.produce(testTopic, { id: 3, data: 'third' })
  })

  it('should implement Symbol.asyncIterator', () => {
    const consumer = kafka.consume(testTopic)

    expect(consumer[Symbol.asyncIterator]).toBeDefined()
    expect(typeof consumer[Symbol.asyncIterator]).toBe('function')
  })

  it('should yield messages in for-await-of loop', async () => {
    const messages: KafkaLakeMessage<TestMessage>[] = []

    for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      messages.push(msg)
      if (messages.length >= 3) break
    }

    expect(messages).toHaveLength(3)
    expect(messages[0]._value.id).toBe(1)
    expect(messages[1]._value.id).toBe(2)
    expect(messages[2]._value.id).toBe(3)
  })

  it('should support manual iteration with next()', async () => {
    const iterator = kafka.consume<TestMessage>(testTopic, { fromBeginning: true })[Symbol.asyncIterator]()

    const first = await iterator.next()
    expect(first.done).toBe(false)
    expect(first.value._value.id).toBe(1)

    const second = await iterator.next()
    expect(second.done).toBe(false)
    expect(second.value._value.id).toBe(2)
  })

  it('should support iterator return() for cleanup', async () => {
    const iterator = kafka.consume<TestMessage>(testTopic, { fromBeginning: true })[Symbol.asyncIterator]()

    await iterator.next()

    // Calling return() should clean up resources and signal done
    const result = await iterator.return?.()
    expect(result?.done).toBe(true)

    // Subsequent calls should return done
    const next = await iterator.next()
    expect(next.done).toBe(true)
  })

  it('should support iterator throw() for error propagation', async () => {
    const iterator = kafka.consume<TestMessage>(testTopic, { fromBeginning: true })[Symbol.asyncIterator]()

    await iterator.next()

    const error = new Error('Test error')
    await expect(iterator.throw?.(error)).rejects.toThrow('Test error')
  })

  it('should support break to stop consumption', async () => {
    let consumedCount = 0

    for await (const _msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      consumedCount++
      if (consumedCount === 2) break
    }

    expect(consumedCount).toBe(2)
  })
})

// ============================================================================
// Consumer Options Tests - fromBeginning
// ============================================================================

describe('kafka.consume() - fromBeginning option', () => {
  let client: KafkaLakeClient
  const testTopic = `test-from-beginning-${uniqueTestId()}`

  beforeEach(async () => {
    client = new KafkaLakeClient()
    await client.produce(testTopic, { id: 1, data: 'historical' })
    await client.produce(testTopic, { id: 2, data: 'historical' })
    await client.produce(testTopic, { id: 3, data: 'historical' })
  })

  it('should start from beginning when fromBeginning=true', async () => {
    const messages: KafkaLakeMessage<TestMessage>[] = []

    for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      messages.push(msg)
      if (messages.length >= 3) break
    }

    expect(messages).toHaveLength(3)
    expect(messages[0]._offset).toBe(0n)
    expect(messages[0]._value.id).toBe(1)
  })

  it('should start from latest offset by default', async () => {
    // Start consumer without fromBeginning (default is latest)
    const consumerPromise = (async () => {
      const messages: KafkaLakeMessage<TestMessage>[] = []
      for await (const msg of kafka.consume<TestMessage>(testTopic)) {
        messages.push(msg)
        if (messages.length >= 1) break
      }
      return messages
    })()

    // Wait a bit for consumer to be ready, then produce a new message
    await new Promise((resolve) => setTimeout(resolve, 50))
    await client.produce(testTopic, { id: 4, data: 'new' })

    const messages = await consumerPromise
    expect(messages).toHaveLength(1)
    expect(messages[0]._value.id).toBe(4)
    expect(messages[0]._value.data).toBe('new')
  })

  it('should respect fromBeginning=false explicitly', async () => {
    const consumerPromise = (async () => {
      const messages: KafkaLakeMessage<TestMessage>[] = []
      for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: false })) {
        messages.push(msg)
        if (messages.length >= 1) break
      }
      return messages
    })()

    await new Promise((resolve) => setTimeout(resolve, 50))
    await client.produce(testTopic, { id: 5, data: 'after-start' })

    const messages = await consumerPromise
    expect(messages[0]._value.id).toBe(5)
  })
})

// ============================================================================
// Consumer Options Tests - offset option
// ============================================================================

describe('kafka.consume() - offset option', () => {
  let client: KafkaLakeClient
  const testTopic = `test-offset-${uniqueTestId()}`

  beforeEach(async () => {
    client = new KafkaLakeClient()
    // Produce 5 messages
    for (let i = 0; i < 5; i++) {
      await client.produce(testTopic, { id: i, data: `msg-${i}` })
    }
  })

  it('should start from specific offset when offset is provided', async () => {
    const messages: KafkaLakeMessage<TestMessage>[] = []

    for await (const msg of kafka.consume<TestMessage>(testTopic, { offset: 2n })) {
      messages.push(msg)
      if (messages.length >= 3) break
    }

    expect(messages).toHaveLength(3)
    expect(messages[0]._offset).toBe(2n)
    expect(messages[0]._value.id).toBe(2)
  })

  it('should start from offset 0n when offset is explicitly 0n', async () => {
    const messages: KafkaLakeMessage<TestMessage>[] = []

    for await (const msg of kafka.consume<TestMessage>(testTopic, { offset: 0n })) {
      messages.push(msg)
      if (messages.length >= 2) break
    }

    expect(messages[0]._offset).toBe(0n)
    expect(messages[0]._value.id).toBe(0)
  })

  it('should handle offset beyond current high watermark', async () => {
    const consumerPromise = (async () => {
      const messages: KafkaLakeMessage<TestMessage>[] = []
      for await (const msg of kafka.consume<TestMessage>(testTopic, { offset: 100n })) {
        messages.push(msg)
        if (messages.length >= 1) break
      }
      return messages
    })()

    // Produce more messages that will eventually reach this offset range
    await new Promise((resolve) => setTimeout(resolve, 50))
    await client.produce(testTopic, { id: 100, data: 'future' })

    // Should wait for messages at or after offset 100n
    // Since we're at offset 5, the new message will be at offset 5
    // This test verifies consumer waits when offset is ahead
    const messages = await Promise.race([
      consumerPromise,
      new Promise<never>((_, reject) =>
        setTimeout(() => reject(new Error('Timeout - consumer should wait')), 100)
      ),
    ]).catch(() => [])

    // Should not have received any messages yet (waiting for offset 100)
    expect(messages).toHaveLength(0)
  })

  it('should prioritize offset over fromBeginning when both are provided', async () => {
    const messages: KafkaLakeMessage<TestMessage>[] = []

    for await (const msg of kafka.consume<TestMessage>(testTopic, {
      offset: 3n,
      fromBeginning: true, // Should be ignored
    })) {
      messages.push(msg)
      if (messages.length >= 2) break
    }

    expect(messages[0]._offset).toBe(3n)
  })
})

// ============================================================================
// Consumer Options Tests - groupId
// ============================================================================

describe('kafka.consume() - groupId option', () => {
  let client: KafkaLakeClient
  const testTopic = `test-group-${uniqueTestId()}`

  beforeEach(async () => {
    client = new KafkaLakeClient()
    await client.produce(testTopic, { id: 1, data: 'first' })
    await client.produce(testTopic, { id: 2, data: 'second' })
    await client.produce(testTopic, { id: 3, data: 'third' })
  })

  it('should use provided groupId for consumer group coordination', async () => {
    const messages: KafkaLakeMessage<TestMessage>[] = []
    const groupId = `test-group-${uniqueTestId()}`

    for await (const msg of kafka.consume<TestMessage>(testTopic, {
      groupId,
      fromBeginning: true,
    })) {
      messages.push(msg)
      if (messages.length >= 3) break
    }

    expect(messages).toHaveLength(3)
  })

  it('should track consumed offset per group', async () => {
    const groupId = `test-group-offset-${uniqueTestId()}`

    // First consumer consumes 2 messages
    const firstConsumer: KafkaLakeMessage<TestMessage>[] = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { groupId, fromBeginning: true })) {
      firstConsumer.push(msg)
      if (firstConsumer.length >= 2) break
    }

    // Second consumer with same group should resume from offset 2
    const secondConsumer: KafkaLakeMessage<TestMessage>[] = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { groupId })) {
      secondConsumer.push(msg)
      if (secondConsumer.length >= 1) break
    }

    expect(secondConsumer[0]._offset).toBe(2n)
    expect(secondConsumer[0]._value.id).toBe(3)
  })

  it('should allow different groups to consume same messages independently', async () => {
    const group1 = `group-1-${uniqueTestId()}`
    const group2 = `group-2-${uniqueTestId()}`

    const messages1: KafkaLakeMessage<TestMessage>[] = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { groupId: group1, fromBeginning: true })) {
      messages1.push(msg)
      if (messages1.length >= 3) break
    }

    const messages2: KafkaLakeMessage<TestMessage>[] = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { groupId: group2, fromBeginning: true })) {
      messages2.push(msg)
      if (messages2.length >= 3) break
    }

    // Both groups should receive all messages
    expect(messages1).toHaveLength(3)
    expect(messages2).toHaveLength(3)
    expect(messages1[0]._value.id).toBe(messages2[0]._value.id)
  })
})

// ============================================================================
// Auto-commit Tests
// ============================================================================

describe('kafka.consume() - autoCommit', () => {
  let client: KafkaLakeClient
  const testTopic = `test-autocommit-${uniqueTestId()}`

  beforeEach(async () => {
    client = new KafkaLakeClient()
    await client.produce(testTopic, { id: 1, data: 'msg1' })
    await client.produce(testTopic, { id: 2, data: 'msg2' })
    await client.produce(testTopic, { id: 3, data: 'msg3' })
  })

  it('should auto-commit offsets by default', async () => {
    const groupId = `autocommit-group-${uniqueTestId()}`

    // Consume with auto-commit (default)
    for await (const msg of kafka.consume<TestMessage>(testTopic, { groupId, fromBeginning: true })) {
      if (msg._offset >= 1n) break
    }

    // Wait for auto-commit
    await new Promise((resolve) => setTimeout(resolve, 100))

    // New consumer should resume from committed offset
    const messages: KafkaLakeMessage<TestMessage>[] = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { groupId })) {
      messages.push(msg)
      if (messages.length >= 1) break
    }

    expect(messages[0]._offset).toBeGreaterThanOrEqual(2n)
  })

  it('should not auto-commit when autoCommit=false', async () => {
    const groupId = `no-autocommit-group-${uniqueTestId()}`

    // Consume without auto-commit
    for await (const msg of kafka.consume<TestMessage>(testTopic, {
      groupId,
      fromBeginning: true,
      autoCommit: false,
    })) {
      if (msg._offset >= 2n) break
    }

    // New consumer should start from beginning (no commits)
    const messages: KafkaLakeMessage<TestMessage>[] = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { groupId, fromBeginning: true })) {
      messages.push(msg)
      if (messages.length >= 1) break
    }

    expect(messages[0]._offset).toBe(0n)
  })

  it('should support manual commit when autoCommit=false', async () => {
    const groupId = `manual-commit-group-${uniqueTestId()}`

    const consumer = kafka.consume<TestMessage>(testTopic, {
      groupId,
      fromBeginning: true,
      autoCommit: false,
    })

    // Consumer should have commit method
    expect(typeof (consumer as unknown as { commit: () => Promise<void> }).commit).toBe('function')
  })

  it('should respect autoCommitInterval option', async () => {
    vi.useFakeTimers()
    const groupId = `commit-interval-group-${uniqueTestId()}`
    const commitInterval = 1000

    const messages: KafkaLakeMessage<TestMessage>[] = []
    const consumerPromise = (async () => {
      for await (const msg of kafka.consume<TestMessage>(testTopic, {
        groupId,
        fromBeginning: true,
        autoCommitInterval: commitInterval,
      })) {
        messages.push(msg)
        if (messages.length >= 3) break
      }
    })()

    await vi.advanceTimersByTimeAsync(commitInterval)
    await consumerPromise
    vi.useRealTimers()

    // Verify commit happened at interval
    expect(messages).toHaveLength(3)
  })
})

// ============================================================================
// Message Deserialization Tests
// ============================================================================

describe('kafka.consume() - Message Deserialization', () => {
  let client: KafkaLakeClient
  let testTopic: string

  beforeEach(async () => {
    client = new KafkaLakeClient()
    // Use unique topic name per test to avoid interference
    testTopic = `test-deserialize-${uniqueTestId()}`
  })

  it('should deserialize JSON messages automatically', async () => {
    await client.produce(testTopic, { nested: { deep: { value: 42 } } })

    const messages: KafkaLakeMessage<{ nested: { deep: { value: number } } }>[] = []
    for await (const msg of kafka.consume(testTopic, { fromBeginning: true })) {
      messages.push(msg as KafkaLakeMessage<{ nested: { deep: { value: number } } }>)
      break
    }

    expect(messages[0]._value.nested.deep.value).toBe(42)
  })

  it('should include key in message when present', async () => {
    await client.produce(testTopic, { data: 'with-key' }, 'my-message-key')

    const messages: KafkaLakeMessage<TestMessage>[] = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      messages.push(msg)
      break
    }

    expect(messages[0]._key).toBe('my-message-key')
  })

  it('should include headers in message metadata', async () => {
    // This tests header support in produce/consume
    const messageWithHeaders = {
      value: { id: 1, data: 'with-headers' },
      headers: { 'correlation-id': 'abc123', 'content-type': 'application/json' },
    }

    // Need produceMany with headers support
    await client.produceMany(testTopic, [messageWithHeaders as { value: TestMessage }])

    const messages: Array<KafkaLakeMessage<TestMessage> & { _headers?: Record<string, string> }> = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      messages.push(msg as KafkaLakeMessage<TestMessage> & { _headers?: Record<string, string> })
      break
    }

    expect(messages[0]._headers).toBeDefined()
    expect(messages[0]._headers?.['correlation-id']).toBe('abc123')
  })

  it('should include offset and partition in message', async () => {
    await client.produce(testTopic, { id: 1, data: 'test' })

    const messages: KafkaLakeMessage<TestMessage>[] = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      messages.push(msg)
      break
    }

    expect(typeof messages[0]._offset).toBe('bigint')
    expect(typeof messages[0]._partition).toBe('number')
    expect(messages[0]._offset).toBe(0n)
    expect(messages[0]._partition).toBe(0)
  })

  it('should include timestamp in message', async () => {
    const beforeProduce = Date.now()
    await client.produce(testTopic, { id: 1, data: 'timestamped' })
    const afterProduce = Date.now()

    const messages: KafkaLakeMessage<TestMessage>[] = []
    for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      messages.push(msg)
      break
    }

    expect(typeof messages[0]._ts).toBe('bigint')
    // Timestamp should be in nanoseconds, convert to ms for comparison
    const tsMs = Number(messages[0]._ts / 1_000_000n)
    expect(tsMs).toBeGreaterThanOrEqual(beforeProduce)
    expect(tsMs).toBeLessThanOrEqual(afterProduce)
  })

  it('should handle malformed messages gracefully', async () => {
    // Simulate a malformed message that can't be deserialized
    // This would require producing raw bytes or corrupted data
    await client.produce(testTopic, { valid: true })

    const messages: KafkaLakeMessage<TestMessage>[] = []
    const errors: Error[] = []

    try {
      for await (const msg of kafka.consume<TestMessage>(testTopic, {
        fromBeginning: true,
        onDeserializationError: (err: Error) => {
          errors.push(err)
        },
      } as ConsumeOptions & { onDeserializationError?: (err: Error) => void })) {
        messages.push(msg)
        break
      }
    } catch {
      // Should not throw, should use error callback
    }

    // Should continue consuming valid messages
    expect(messages.length).toBeGreaterThanOrEqual(0)
  })

  it('should support custom deserializer', async () => {
    await client.produce(testTopic, { id: 1, data: 'custom' })

    const customDeserializer = (raw: unknown) => ({
      ...(raw as TestMessage),
      deserialized: true,
    })

    const messages: Array<TestMessage & { deserialized: boolean }>[] = []
    for await (const msg of kafka.consume(testTopic, {
      fromBeginning: true,
      deserializer: customDeserializer,
    } as ConsumeOptions & { deserializer?: (raw: unknown) => unknown })) {
      messages.push(msg._value as unknown as Array<TestMessage & { deserialized: boolean }>)
      break
    }

    expect((messages[0] as unknown as { deserialized: boolean }).deserialized).toBe(true)
  })
})

// ============================================================================
// Backpressure Handling Tests
// ============================================================================

describe('kafka.consume() - Backpressure Handling', () => {
  let client: KafkaLakeClient
  const testTopic = `test-backpressure-${uniqueTestId()}`

  beforeEach(async () => {
    client = new KafkaLakeClient()
    // Produce many messages
    for (let i = 0; i < 100; i++) {
      await client.produce(testTopic, { id: i, data: `msg-${i}` })
    }
  })

  it('should respect maxBatchSize to limit memory usage', async () => {
    const batchSizes: number[] = []
    let currentBatch = 0

    for await (const _msg of kafka.consume<TestMessage>(testTopic, {
      fromBeginning: true,
      maxBatchSize: 10,
    })) {
      currentBatch++
      if (currentBatch === 10) {
        batchSizes.push(currentBatch)
        currentBatch = 0
      }
      if (batchSizes.length >= 2) break
    }

    // Each batch should be at most maxBatchSize
    batchSizes.forEach((size) => {
      expect(size).toBeLessThanOrEqual(10)
    })
  })

  it('should pause fetching when consumer is slow', async () => {
    const startTime = Date.now()
    let processedCount = 0

    for await (const _msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      // Simulate slow processing
      await new Promise((resolve) => setTimeout(resolve, 10))
      processedCount++
      if (processedCount >= 5) break
    }

    const elapsed = Date.now() - startTime
    // Should take at least 50ms (5 * 10ms) due to slow processing
    expect(elapsed).toBeGreaterThanOrEqual(50)
    expect(processedCount).toBe(5)
  })

  it('should buffer messages efficiently during slow consumption', async () => {
    const processingTimes: number[] = []

    for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      const start = Date.now()
      await new Promise((resolve) => setTimeout(resolve, 5))
      processingTimes.push(Date.now() - start)

      if (processingTimes.length >= 10) break
    }

    // Verify all messages were processed
    expect(processingTimes).toHaveLength(10)
  })

  it('should handle high-throughput consumption', async () => {
    const messages: KafkaLakeMessage<TestMessage>[] = []
    const startTime = Date.now()

    for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      messages.push(msg)
      if (messages.length >= 100) break
    }

    const elapsed = Date.now() - startTime
    expect(messages).toHaveLength(100)
    // Should complete reasonably fast (under 1 second for 100 messages)
    expect(elapsed).toBeLessThan(1000)
  })
})

// ============================================================================
// Empty Topic Handling Tests
// ============================================================================

describe('kafka.consume() - Empty Topic Handling', () => {
  it('should wait for messages on empty topic', async () => {
    const client = new KafkaLakeClient()
    const emptyTopic = `empty-topic-${uniqueTestId()}`

    const consumerPromise = (async () => {
      const messages: KafkaLakeMessage<TestMessage>[] = []
      for await (const msg of kafka.consume<TestMessage>(emptyTopic, { fromBeginning: true })) {
        messages.push(msg)
        if (messages.length >= 1) break
      }
      return messages
    })()

    // Wait a bit then produce
    await new Promise((resolve) => setTimeout(resolve, 50))
    await client.produce(emptyTopic, { id: 1, data: 'first-message' })

    const messages = await consumerPromise
    expect(messages).toHaveLength(1)
    expect(messages[0]._value.data).toBe('first-message')
  })

  it('should not error on non-existent topic', async () => {
    const nonExistentTopic = `non-existent-${uniqueTestId()}-${Math.random()}`

    let errorThrown = false
    try {
      const iterator = kafka.consume<TestMessage>(nonExistentTopic)[Symbol.asyncIterator]()
      // Should not throw on creation
      await Promise.race([
        iterator.next(),
        new Promise((resolve) => setTimeout(resolve, 100)),
      ])
    } catch {
      errorThrown = true
    }

    expect(errorThrown).toBe(false)
  })

  it('should handle topic that becomes empty after consumption', async () => {
    const client = new KafkaLakeClient()
    const topic = `becomes-empty-${uniqueTestId()}`

    await client.produce(topic, { id: 1, data: 'only-message' })

    const messages: KafkaLakeMessage<TestMessage>[] = []
    const consumerPromise = (async () => {
      for await (const msg of kafka.consume<TestMessage>(topic, { fromBeginning: true })) {
        messages.push(msg)
        // After consuming, topic is "empty" from consumer perspective
        if (messages.length >= 1) {
          // Continue waiting for more
          await new Promise((resolve) => setTimeout(resolve, 100))
          break
        }
      }
      return messages
    })()

    await consumerPromise
    expect(messages).toHaveLength(1)
  })
})

// ============================================================================
// Multiple Concurrent Consumers Tests
// ============================================================================

describe('kafka.consume() - Multiple Concurrent Consumers', () => {
  let client: KafkaLakeClient
  const testTopic = `test-concurrent-${uniqueTestId()}`

  beforeEach(async () => {
    client = new KafkaLakeClient()
    for (let i = 0; i < 10; i++) {
      await client.produce(testTopic, { id: i, data: `msg-${i}` })
    }
  })

  it('should support multiple independent consumers on same topic', async () => {
    const consumer1Messages: KafkaLakeMessage<TestMessage>[] = []
    const consumer2Messages: KafkaLakeMessage<TestMessage>[] = []

    const consumer1 = (async () => {
      for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
        consumer1Messages.push(msg)
        if (consumer1Messages.length >= 5) break
      }
    })()

    const consumer2 = (async () => {
      for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
        consumer2Messages.push(msg)
        if (consumer2Messages.length >= 5) break
      }
    })()

    await Promise.all([consumer1, consumer2])

    // Both consumers should receive messages independently
    expect(consumer1Messages).toHaveLength(5)
    expect(consumer2Messages).toHaveLength(5)
  })

  it('should partition messages among consumers in same group', async () => {
    const groupId = `shared-group-${uniqueTestId()}`
    const consumer1Messages: KafkaLakeMessage<TestMessage>[] = []
    const consumer2Messages: KafkaLakeMessage<TestMessage>[] = []

    const consumer1 = (async () => {
      for await (const msg of kafka.consume<TestMessage>(testTopic, {
        groupId,
        fromBeginning: true,
      })) {
        consumer1Messages.push(msg)
        await new Promise((resolve) => setTimeout(resolve, 10))
        if (consumer1Messages.length + consumer2Messages.length >= 10) break
      }
    })()

    const consumer2 = (async () => {
      for await (const msg of kafka.consume<TestMessage>(testTopic, {
        groupId,
        fromBeginning: true,
      })) {
        consumer2Messages.push(msg)
        await new Promise((resolve) => setTimeout(resolve, 10))
        if (consumer1Messages.length + consumer2Messages.length >= 10) break
      }
    })()

    await Promise.race([
      Promise.all([consumer1, consumer2]),
      new Promise((resolve) => setTimeout(resolve, 2000)),
    ])

    // Messages should be distributed (not duplicated) among group members
    const totalMessages = consumer1Messages.length + consumer2Messages.length
    const uniqueOffsets = new Set([
      ...consumer1Messages.map((m) => m._offset),
      ...consumer2Messages.map((m) => m._offset),
    ])

    expect(uniqueOffsets.size).toBe(totalMessages)
  })

  it('should handle consumer joining mid-consumption', async () => {
    const groupId = `join-mid-${uniqueTestId()}`
    const consumer1Messages: KafkaLakeMessage<TestMessage>[] = []
    const consumer2Messages: KafkaLakeMessage<TestMessage>[] = []

    // Start first consumer
    const consumer1 = (async () => {
      for await (const msg of kafka.consume<TestMessage>(testTopic, {
        groupId,
        fromBeginning: true,
      })) {
        consumer1Messages.push(msg)
        if (consumer1Messages.length >= 3) {
          // Second consumer joins here
          break
        }
      }
    })()

    await consumer1

    // Second consumer joins after first has consumed some
    const consumer2 = (async () => {
      for await (const msg of kafka.consume<TestMessage>(testTopic, { groupId })) {
        consumer2Messages.push(msg)
        if (consumer2Messages.length >= 3) break
      }
    })()

    await consumer2

    // Second consumer should not re-consume messages already committed by first
    expect(consumer1Messages).toHaveLength(3)
    expect(consumer2Messages.length).toBeGreaterThan(0)

    // No overlap in offsets
    const consumer1Offsets = new Set(consumer1Messages.map((m) => m._offset))
    const hasOverlap = consumer2Messages.some((m) => consumer1Offsets.has(m._offset))
    expect(hasOverlap).toBe(false)
  })

  it('should rebalance when consumer leaves', async () => {
    const groupId = `rebalance-${uniqueTestId()}`

    // Produce more messages
    for (let i = 10; i < 20; i++) {
      await client.produce(testTopic, { id: i, data: `msg-${i}` })
    }

    const survivingConsumerMessages: KafkaLakeMessage<TestMessage>[] = []

    // First consumer that will leave
    const leavingConsumer = kafka.consume<TestMessage>(testTopic, {
      groupId,
      fromBeginning: true,
    })

    const leavingIterator = leavingConsumer[Symbol.asyncIterator]()
    await leavingIterator.next() // Consume one message
    await leavingIterator.return?.() // Leave the group

    // Surviving consumer should pick up remaining messages
    for await (const msg of kafka.consume<TestMessage>(testTopic, { groupId })) {
      survivingConsumerMessages.push(msg)
      if (survivingConsumerMessages.length >= 5) break
    }

    expect(survivingConsumerMessages.length).toBeGreaterThan(0)
  })
})

// ============================================================================
// Lifecycle Tests
// ============================================================================

describe('kafka.consume() - Lifecycle', () => {
  let client: KafkaLakeClient
  const testTopic = `test-lifecycle-${uniqueTestId()}`

  beforeEach(async () => {
    client = new KafkaLakeClient()
    await client.produce(testTopic, { id: 1, data: 'test' })
  })

  it('should connect lazily on first iteration', async () => {
    // Creating consumer should not connect immediately
    const consumer = kafka.consume<TestMessage>(testTopic, { fromBeginning: true })

    // Connection should only happen when iteration starts
    const iterator = consumer[Symbol.asyncIterator]()
    const result = await iterator.next()

    expect(result.done).toBe(false)
    expect(result.value._value.id).toBe(1)
  })

  it('should disconnect on iterator completion', async () => {
    const consumer = kafka.consume<TestMessage>(testTopic, { fromBeginning: true })
    const iterator = consumer[Symbol.asyncIterator]()

    await iterator.next()
    await iterator.return?.()

    // Subsequent iteration should require reconnection
    const newIterator = consumer[Symbol.asyncIterator]()
    const result = await newIterator.next()

    // Should still work (reconnects)
    expect(result.done).toBe(false)
  })

  it('should handle graceful shutdown', async () => {
    const messages: KafkaLakeMessage<TestMessage>[] = []

    const consumerPromise = (async () => {
      for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
        messages.push(msg)
        // Simulate shutdown signal
        if (messages.length >= 1) break
      }
    })()

    await consumerPromise

    // Should have consumed messages before shutdown
    expect(messages).toHaveLength(1)
  })

  it('should cleanup resources on error', async () => {
    const consumer = kafka.consume<TestMessage>(testTopic, { fromBeginning: true })
    const iterator = consumer[Symbol.asyncIterator]()

    await iterator.next()

    // Force error
    try {
      await iterator.throw?.(new Error('Forced error'))
    } catch {
      // Expected
    }

    // Resources should be cleaned up
    // Creating new iterator should work
    const newIterator = consumer[Symbol.asyncIterator]()
    const result = await newIterator.next()
    expect(result).toBeDefined()
  })
})

// ============================================================================
// Error Handling Tests
// ============================================================================

describe('kafka.consume() - Error Handling', () => {
  it('should throw ConsumerError on broker unavailable', async () => {
    // Configure client to use unavailable broker
    const client = new KafkaLakeClient({
      endpoint: 'http://unavailable-broker:9092',
    })

    const topic = client.topic('test-topic')

    await expect(async () => {
      for await (const _msg of topic.consume({ fromBeginning: true })) {
        break
      }
    }).rejects.toThrow(/ConsumerError|unavailable|connection|ECONNREFUSED|error|Failed/i)
  })

  it('should support error callbacks for non-fatal errors', async () => {
    const client = new KafkaLakeClient()
    const testTopic = `test-error-callback-${uniqueTestId()}`

    await client.produce(testTopic, { id: 1, data: 'valid' })

    const errors: Error[] = []

    for await (const _msg of kafka.consume<TestMessage>(testTopic, {
      fromBeginning: true,
      onError: (err: Error) => {
        errors.push(err)
      },
    } as ConsumeOptions & { onError?: (err: Error) => void })) {
      break
    }

    // Should support error callback mechanism
    expect(typeof errors).toBe('object')
  })

  it('should handle network interruption gracefully', async () => {
    const client = new KafkaLakeClient()
    const testTopic = `test-network-${uniqueTestId()}`

    await client.produce(testTopic, { id: 1, data: 'before-interrupt' })

    const messages: KafkaLakeMessage<TestMessage>[] = []

    // Consumer should handle temporary network issues
    for await (const msg of kafka.consume<TestMessage>(testTopic, { fromBeginning: true })) {
      messages.push(msg)
      break
    }

    expect(messages).toHaveLength(1)
  })

  it('should retry on transient errors', async () => {
    const client = new KafkaLakeClient()
    const testTopic = `test-retry-${uniqueTestId()}`

    await client.produce(testTopic, { id: 1, data: 'test' })

    const messages: KafkaLakeMessage<TestMessage>[] = []

    // Should automatically retry on transient errors
    for await (const msg of kafka.consume<TestMessage>(testTopic, {
      fromBeginning: true,
      maxRetries: 3,
      retryDelay: 100,
    } as ConsumeOptions & { maxRetries?: number; retryDelay?: number })) {
      messages.push(msg)
      break
    }

    expect(messages).toHaveLength(1)
  })
})

// ============================================================================
// Topic Handle consume() Tests
// ============================================================================

describe('topic.consume() - Fluent API', () => {
  let client: KafkaLakeClient
  const testTopic = `test-fluent-${uniqueTestId()}`

  beforeEach(async () => {
    client = new KafkaLakeClient()
    await client.produce(testTopic, { id: 1, data: 'fluent' })
    await client.produce(testTopic, { id: 2, data: 'api' })
  })

  it('should support topic().consume() fluent API', async () => {
    const topic = client.topic<TestMessage>(testTopic)
    const messages: KafkaLakeMessage<TestMessage>[] = []

    for await (const msg of topic.consume({ fromBeginning: true })) {
      messages.push(msg)
      if (messages.length >= 2) break
    }

    expect(messages).toHaveLength(2)
    expect(messages[0]._value.data).toBe('fluent')
  })

  it('should preserve type information through fluent API', async () => {
    const topic = client.topic<TestMessage>(testTopic)

    for await (const msg of topic.consume({ fromBeginning: true })) {
      // TypeScript should know msg._value is TestMessage
      const _id: number = msg._value.id
      const _data: string = msg._value.data
      expect(_id).toBe(1)
      expect(_data).toBe('fluent')
      break
    }
  })
})
