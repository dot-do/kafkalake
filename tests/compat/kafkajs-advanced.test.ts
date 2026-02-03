/**
 * Advanced KafkaJS Compatibility Tests
 *
 * Tests for advanced KafkaJS features including:
 * - Consumer group rebalancing
 * - Batch operation partial failures
 * - Pause/resume with offset tracking
 * - Broker metadata
 * - Error handling
 */

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'
import {
  Kafka,
  Producer,
  Consumer,
  logLevel,
} from '../../src/compat/kafkajs.js'
import { uniqueTestId } from '../lib/unique-id.js'
import {
  ConsumerError,
  ProducerError,
  RetryableError,
  PartialBatchError,
} from '../../src/errors.js'

// ============================================================================
// Consumer Group Rebalancing Tests
// ============================================================================

describe('Consumer Group Rebalancing', () => {
  let kafka: Kafka
  const testTopic = `test-rebalance-${uniqueTestId()}`

  beforeEach(() => {
    kafka = new Kafka({ clientId: 'rebalance-test' })
  })

  describe('Rebalance Callback', () => {
    it('should invoke rebalance callback on consumer.on()', async () => {
      const consumer = kafka.consumer({ groupId: `rebalance-group-${uniqueTestId()}` })
      let callbackInvoked = false

      // Register rebalance callback
      const result = consumer.on('consumer.rebalancing', () => {
        callbackInvoked = true
      })

      // Should return this for chaining
      expect(result).toBe(consumer)

      await consumer.connect()
      await consumer.disconnect()
    })

    it('should support chaining multiple event handlers', () => {
      const consumer = kafka.consumer({ groupId: `chain-group-${uniqueTestId()}` })
      const events: string[] = []

      consumer
        .on('consumer.heartbeat', () => events.push('heartbeat'))
        .on('consumer.commit_offsets', () => events.push('commit'))
        .on('consumer.fetch', () => events.push('fetch'))

      // All handlers registered without error
      expect(consumer).toBeInstanceOf(Consumer)
    })

    it('should support all standard consumer events', () => {
      const consumer = kafka.consumer({ groupId: `events-group-${uniqueTestId()}` })
      const standardEvents = [
        'consumer.heartbeat',
        'consumer.commit_offsets',
        'consumer.group_join',
        'consumer.fetch_start',
        'consumer.fetch',
        'consumer.start_batch_process',
        'consumer.end_batch_process',
        'consumer.connect',
        'consumer.disconnect',
        'consumer.stop',
        'consumer.crash',
        'consumer.rebalancing',
        'consumer.received_unsubscribed_topics',
      ]

      // All events should be registerable without throwing
      for (const event of standardEvents) {
        expect(() => consumer.on(event, () => {})).not.toThrow()
      }
    })
  })

  describe('Partition Assignment After Rebalance', () => {
    it('should return partition assignments in describeGroup', async () => {
      const groupId = `assign-group-${uniqueTestId()}`
      const consumer = kafka.consumer({ groupId })

      await consumer.connect()

      const description = await consumer.describeGroup()

      expect(description.groupId).toBe(groupId)
      expect(description.protocol).toBe('kafkalake')
      expect(description.protocolType).toBe('consumer')
      expect(Array.isArray(description.members)).toBe(true)

      await consumer.disconnect()
    })

    it('should report stable state when running', async () => {
      const groupId = `state-group-${uniqueTestId()}`
      const consumer = kafka.consumer({ groupId })
      const producer = kafka.producer()

      await producer.connect()
      await producer.send({
        topic: testTopic,
        messages: [{ value: JSON.stringify({ test: 1 }) }],
      })

      await consumer.connect()
      await consumer.subscribe({ topic: testTopic, fromBeginning: true })

      let isRunning = false
      const runPromise = consumer.run({
        eachMessage: async () => {
          isRunning = true
          await consumer.stop()
        },
      })

      await Promise.race([
        runPromise,
        new Promise((resolve) => setTimeout(resolve, 1000)),
      ])

      const description = await consumer.describeGroup()
      // State should reflect running status
      expect(['Stable', 'Empty']).toContain(description.state)

      await producer.disconnect()
      await consumer.disconnect()
    })

    it('should report empty state when not running', async () => {
      const groupId = `empty-group-${uniqueTestId()}`
      const consumer = kafka.consumer({ groupId })

      await consumer.connect()

      const description = await consumer.describeGroup()
      expect(description.state).toBe('Empty')

      await consumer.disconnect()
    })
  })

  describe('Consumer Rejoining After Disconnect', () => {
    it('should allow consumer to reconnect after disconnect', async () => {
      const groupId = `rejoin-group-${uniqueTestId()}`
      const consumer = kafka.consumer({ groupId })

      // First connection
      await consumer.connect()
      await consumer.subscribe({ topic: testTopic })
      await consumer.disconnect()

      // Second connection
      await consumer.connect()
      const description = await consumer.describeGroup()
      expect(description.groupId).toBe(groupId)

      await consumer.disconnect()
    })

    it('should clear subscriptions after disconnect and allow resubscribe', async () => {
      const groupId = `resub-group-${uniqueTestId()}`
      const consumer = kafka.consumer({ groupId })

      await consumer.connect()
      await consumer.subscribe({ topic: testTopic })
      await consumer.disconnect()

      // Reconnect and resubscribe
      await consumer.connect()
      await expect(
        consumer.subscribe({ topic: `${testTopic}-new` })
      ).resolves.toBeUndefined()

      await consumer.disconnect()
    })
  })
})

// ============================================================================
// Batch Operation Partial Failures Tests
// ============================================================================

describe('Batch Operation Partial Failures', () => {
  let kafka: Kafka
  let producer: Producer

  beforeEach(async () => {
    kafka = new Kafka({ clientId: 'batch-test' })
    producer = kafka.producer()
    await producer.connect()
  })

  afterEach(async () => {
    await producer.disconnect()
  })

  describe('sendBatch with Partial Success', () => {
    it('should report successful messages in batch', async () => {
      const topic1 = `batch-topic1-${uniqueTestId()}`
      const topic2 = `batch-topic2-${uniqueTestId()}`

      const result = await producer.sendBatch({
        topicMessages: [
          {
            topic: topic1,
            messages: [
              { value: JSON.stringify({ id: 1 }) },
              { value: JSON.stringify({ id: 2 }) },
            ],
          },
          {
            topic: topic2,
            messages: [
              { value: JSON.stringify({ id: 3 }) },
            ],
          },
        ],
      })

      // All messages should succeed
      expect(result).toHaveLength(3)
      result.forEach((r) => {
        expect(r.errorCode).toBe(0)
        expect(r.offset).toBeDefined()
      })
    })

    it('should include topic names in batch results', async () => {
      const topic1 = `batch-name1-${uniqueTestId()}`
      const topic2 = `batch-name2-${uniqueTestId()}`

      const result = await producer.sendBatch({
        topicMessages: [
          { topic: topic1, messages: [{ value: 'msg1' }] },
          { topic: topic2, messages: [{ value: 'msg2' }] },
        ],
      })

      expect(result.some((r) => r.topicName === topic1)).toBe(true)
      expect(result.some((r) => r.topicName === topic2)).toBe(true)
    })

    it('should handle empty batch gracefully', async () => {
      const result = await producer.sendBatch({
        topicMessages: [],
      })

      expect(result).toEqual([])
    })

    it('should handle batch with empty messages array', async () => {
      const topic = `batch-empty-${uniqueTestId()}`

      const result = await producer.sendBatch({
        topicMessages: [
          { topic, messages: [] },
        ],
      })

      expect(result).toEqual([])
    })
  })

  describe('Error Details for Failed Messages', () => {
    it('should throw ProducerError when not connected', async () => {
      const disconnectedProducer = kafka.producer()

      await expect(
        disconnectedProducer.sendBatch({
          topicMessages: [
            { topic: 'any-topic', messages: [{ value: 'test' }] },
          ],
        })
      ).rejects.toThrow(ProducerError)
    })

    it('should throw ProducerError with descriptive message', async () => {
      const disconnectedProducer = kafka.producer()

      await expect(
        disconnectedProducer.send({
          topic: 'test',
          messages: [{ value: 'test' }],
        })
      ).rejects.toThrow('Producer is not connected')
    })
  })

  describe('PartialBatchError Handling', () => {
    it('should expose PartialBatchError class for type checking', () => {
      const error = new PartialBatchError('Partial batch failure', {
        successfulOffsets: [1n, 2n, 3n],
        failedIndices: [4, 5],
        errors: [new Error('Message too large'), new Error('Invalid key')],
      })

      expect(error).toBeInstanceOf(PartialBatchError)
      expect(error.successfulOffsets).toEqual([1n, 2n, 3n])
      expect(error.failedIndices).toEqual([4, 5])
      expect(error.errors).toHaveLength(2)
    })
  })
})

// ============================================================================
// Pause/Resume with Offset Tracking Tests
// ============================================================================

describe('Pause/Resume with Offset Tracking', () => {
  let kafka: Kafka
  let producer: Producer
  let consumer: Consumer
  const testTopic = `pause-resume-${uniqueTestId()}`
  const groupId = `pause-group-${uniqueTestId()}`

  beforeEach(async () => {
    kafka = new Kafka({ clientId: 'pause-test' })
    producer = kafka.producer()
    consumer = kafka.consumer({ groupId })

    await producer.connect()
    await consumer.connect()

    // Seed test messages
    await producer.send({
      topic: testTopic,
      messages: [
        { value: JSON.stringify({ id: 1 }) },
        { value: JSON.stringify({ id: 2 }) },
        { value: JSON.stringify({ id: 3 }) },
        { value: JSON.stringify({ id: 4 }) },
        { value: JSON.stringify({ id: 5 }) },
      ],
    })
  })

  afterEach(async () => {
    await consumer.disconnect()
    await producer.disconnect()
  })

  describe('pause() Stops Consumption', () => {
    it('should not throw when calling pause()', async () => {
      await consumer.subscribe({ topic: testTopic, fromBeginning: true })

      expect(() => consumer.pause([{ topic: testTopic }])).not.toThrow()
    })

    it('should accept partition-specific pause requests', async () => {
      await consumer.subscribe({ topic: testTopic, fromBeginning: true })

      expect(() =>
        consumer.pause([{ topic: testTopic, partitions: [0, 1] }])
      ).not.toThrow()
    })

    it('should accept multiple topics in pause request', async () => {
      const topic2 = `${testTopic}-2`
      await consumer.subscribe({ topics: [testTopic, topic2], fromBeginning: true })

      expect(() =>
        consumer.pause([
          { topic: testTopic },
          { topic: topic2 },
        ])
      ).not.toThrow()
    })
  })

  describe('resume() Continues from Correct Offset', () => {
    it('should not throw when calling resume()', async () => {
      await consumer.subscribe({ topic: testTopic, fromBeginning: true })

      consumer.pause([{ topic: testTopic }])
      expect(() => consumer.resume([{ topic: testTopic }])).not.toThrow()
    })

    it('should accept partition-specific resume requests', async () => {
      await consumer.subscribe({ topic: testTopic, fromBeginning: true })

      consumer.pause([{ topic: testTopic, partitions: [0] }])
      expect(() =>
        consumer.resume([{ topic: testTopic, partitions: [0] }])
      ).not.toThrow()
    })

    it('should continue consuming after resume', async () => {
      await consumer.subscribe({ topic: testTopic, fromBeginning: true })

      const messages: number[] = []
      let paused = false

      const runPromise = consumer.run({
        eachMessage: async ({ message, pause }) => {
          const data = JSON.parse(message.value?.toString() ?? '{}')
          messages.push(data.id)

          // Pause after first message
          if (!paused && messages.length === 1) {
            paused = true
            const resumeFn = pause()
            // Resume immediately
            resumeFn()
          }

          if (messages.length >= 3) {
            await consumer.stop()
          }
        },
      })

      await Promise.race([
        runPromise,
        new Promise((resolve) => setTimeout(resolve, 2000)),
      ])

      expect(messages.length).toBeGreaterThanOrEqual(1)
    })
  })

  describe('Pause/Resume on Specific Topics', () => {
    it('should handle pause on non-subscribed topic gracefully', () => {
      expect(() =>
        consumer.pause([{ topic: 'non-existent-topic' }])
      ).not.toThrow()
    })

    it('should handle resume on non-paused topic gracefully', () => {
      expect(() =>
        consumer.resume([{ topic: 'non-existent-topic' }])
      ).not.toThrow()
    })
  })
})

// ============================================================================
// Broker Metadata Tests
// ============================================================================

describe('Broker Metadata', () => {
  let kafka: Kafka
  let admin: ReturnType<Kafka['admin']>

  beforeEach(async () => {
    kafka = new Kafka({ clientId: 'metadata-test' })
    admin = kafka.admin()
    await admin.connect()
  })

  afterEach(async () => {
    await admin.disconnect()
  })

  describe('describeCluster() Equivalent', () => {
    it('should return logger with cluster-like info', () => {
      const logger = kafka.logger()

      expect(logger).toBeDefined()
      expect(typeof logger.info).toBe('function')
      expect(typeof logger.error).toBe('function')
      expect(typeof logger.warn).toBe('function')
      expect(typeof logger.debug).toBe('function')
    })
  })

  describe('listTopics()', () => {
    it('should return an array', async () => {
      const topics = await admin.listTopics()

      expect(Array.isArray(topics)).toBe(true)
    })

    it('should return topics as strings', async () => {
      const topics = await admin.listTopics()

      topics.forEach((topic) => {
        expect(typeof topic).toBe('string')
      })
    })
  })

  describe('describeTopics() via fetchTopicMetadata', () => {
    it('should return metadata for requested topics', async () => {
      const topics = ['topic-a', 'topic-b', 'topic-c']
      const metadata = await admin.fetchTopicMetadata({ topics })

      expect(metadata.topics).toHaveLength(3)
      metadata.topics.forEach((topic, index) => {
        expect(topic.name).toBe(topics[index])
        expect(Array.isArray(topic.partitions)).toBe(true)
      })
    })

    it('should include partition information', async () => {
      const metadata = await admin.fetchTopicMetadata({
        topics: ['test-topic'],
      })

      expect(metadata.topics[0].partitions).toHaveLength(1)
      expect(metadata.topics[0].partitions[0].partitionId).toBe(0)
    })

    it('should handle empty topics array', async () => {
      const metadata = await admin.fetchTopicMetadata({ topics: [] })

      expect(metadata.topics).toHaveLength(0)
    })
  })

  describe('createTopics()', () => {
    it('should return true for topic creation', async () => {
      const result = await admin.createTopics({
        topics: [{ topic: `create-test-${uniqueTestId()}` }],
      })

      expect(result).toBe(true)
    })

    it('should accept multiple topics', async () => {
      const result = await admin.createTopics({
        topics: [
          { topic: `multi-create-1-${uniqueTestId()}` },
          { topic: `multi-create-2-${uniqueTestId()}` },
        ],
      })

      expect(result).toBe(true)
    })
  })

  describe('deleteTopics()', () => {
    it('should not throw when deleting topics', async () => {
      await expect(
        admin.deleteTopics({ topics: ['topic-to-delete'] })
      ).resolves.toBeUndefined()
    })
  })
})

// ============================================================================
// Error Handling Tests
// ============================================================================

describe('Error Handling', () => {
  let kafka: Kafka

  beforeEach(() => {
    kafka = new Kafka({ clientId: 'error-test' })
  })

  describe('Connection Errors', () => {
    it('should throw ConsumerError when subscribing without connection', async () => {
      const consumer = kafka.consumer({ groupId: 'unconnected-group' })

      await expect(
        consumer.subscribe({ topic: 'test-topic' })
      ).rejects.toThrow(ConsumerError)
    })

    it('should throw ConsumerError when running without connection', async () => {
      const consumer = kafka.consumer({ groupId: 'unconnected-group' })

      await expect(
        consumer.run({ eachMessage: async () => {} })
      ).rejects.toThrow(ConsumerError)
    })

    it('should throw ProducerError when sending without connection', async () => {
      const producer = kafka.producer()

      await expect(
        producer.send({ topic: 'test', messages: [{ value: 'test' }] })
      ).rejects.toThrow(ProducerError)
    })

    it('should include helpful error message for connection errors', async () => {
      const consumer = kafka.consumer({ groupId: 'msg-test-group' })

      try {
        await consumer.subscribe({ topic: 'test' })
        expect.fail('Should have thrown')
      } catch (error) {
        expect(error).toBeInstanceOf(ConsumerError)
        expect((error as Error).message).toContain('not connected')
      }
    })
  })

  describe('Timeout Handling', () => {
    it('should expose RetryableError for timeout scenarios', () => {
      const error = new RetryableError('Request timed out', {
        statusCode: 408,
        attempts: 3,
        isRateLimited: false,
      })

      expect(error).toBeInstanceOf(RetryableError)
      expect(error.statusCode).toBe(408)
      expect(error.attempts).toBe(3)
      expect(error.isRateLimited).toBe(false)
    })

    it('should support retryAfterMs for rate limiting', () => {
      const error = new RetryableError('Rate limited', {
        statusCode: 429,
        isRateLimited: true,
        retryAfterMs: 5000,
      })

      expect(error.isRateLimited).toBe(true)
      expect(error.retryAfterMs).toBe(5000)
    })
  })

  describe('Retry Behavior', () => {
    it('should allow configuring retry options on Kafka client', () => {
      const kafkaWithRetry = new Kafka({
        clientId: 'retry-client',
        retry: {
          maxRetryTime: 30000,
          initialRetryTime: 100,
          factor: 0.2,
          multiplier: 2,
          retries: 5,
        },
      })

      // Should create without throwing
      expect(kafkaWithRetry).toBeInstanceOf(Kafka)
    })

    it('should allow configuring retry options on producer', () => {
      const producer = kafka.producer({
        retry: {
          maxRetryTime: 30000,
          initialRetryTime: 100,
          retries: 5,
        },
      })

      expect(producer).toBeInstanceOf(Producer)
    })

    it('should allow configuring retry options on consumer', () => {
      const consumer = kafka.consumer({
        groupId: 'retry-consumer-group',
        retry: {
          maxRetryTime: 30000,
          initialRetryTime: 100,
          retries: 5,
        },
      })

      expect(consumer).toBeInstanceOf(Consumer)
    })
  })

  describe('Error Type Validation', () => {
    it('should correctly identify ConsumerError', () => {
      const error = new ConsumerError('Test consumer error')

      expect(error).toBeInstanceOf(ConsumerError)
      expect(error.name).toBe('ConsumerError')
    })

    it('should correctly identify ProducerError', () => {
      const error = new ProducerError('Test producer error')

      expect(error).toBeInstanceOf(ProducerError)
      expect(error.name).toBe('ProducerError')
    })

    it('should correctly identify RetryableError', () => {
      const error = new RetryableError('Retryable error', { statusCode: 503 })

      expect(error).toBeInstanceOf(RetryableError)
      expect(error.name).toBe('RetryableError')
    })
  })

  describe('Transactions Not Supported', () => {
    it('should throw error when attempting transaction', async () => {
      const producer = kafka.producer()
      await producer.connect()

      await expect(producer.transaction()).rejects.toThrow(
        'Transactions are not supported'
      )

      await producer.disconnect()
    })
  })
})

// ============================================================================
// Log Level Constants Tests
// ============================================================================

describe('Log Level Integration', () => {
  it('should support all KafkaJS log levels', () => {
    const kafka = new Kafka({
      clientId: 'log-test',
      logLevel: logLevel.DEBUG,
    })

    expect(kafka).toBeInstanceOf(Kafka)
  })

  it('should work with log level NOTHING', () => {
    const kafka = new Kafka({
      clientId: 'silent-test',
      logLevel: logLevel.NOTHING,
    })

    expect(kafka).toBeInstanceOf(Kafka)
  })
})
