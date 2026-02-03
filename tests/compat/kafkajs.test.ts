/**
 * Tests for KafkaJS-compatible API wrapper
 *
 * These tests verify that the KafkaJS compatibility layer correctly maps
 * KafkaJS method signatures to KafkaLake internals.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { uniqueTestId } from '../lib/unique-id.js'
import {
  Kafka,
  Producer,
  Consumer,
  logLevel,
  CompressionTypes,
  Partitioners,
} from '../../src/compat/kafkajs.js'

// ============================================================================
// Kafka Class Tests
// ============================================================================

describe('Kafka class', () => {
  it('should create a Kafka instance with default config', () => {
    const kafka = new Kafka()
    expect(kafka).toBeInstanceOf(Kafka)
  })

  it('should create a Kafka instance with clientId', () => {
    const kafka = new Kafka({ clientId: 'test-app' })
    expect(kafka).toBeInstanceOf(Kafka)
  })

  it('should create a producer instance', () => {
    const kafka = new Kafka({ clientId: 'test-app' })
    const producer = kafka.producer()
    expect(producer).toBeInstanceOf(Producer)
  })

  it('should create a consumer instance with groupId', () => {
    const kafka = new Kafka({ clientId: 'test-app' })
    const consumer = kafka.consumer({ groupId: 'test-group' })
    expect(consumer).toBeInstanceOf(Consumer)
  })

  it('should create an admin instance', () => {
    const kafka = new Kafka({ clientId: 'test-app' })
    const admin = kafka.admin()
    expect(admin).toBeDefined()
    expect(typeof admin.connect).toBe('function')
    expect(typeof admin.disconnect).toBe('function')
    expect(typeof admin.listTopics).toBe('function')
    expect(typeof admin.createTopics).toBe('function')
    expect(typeof admin.deleteTopics).toBe('function')
    expect(typeof admin.fetchTopicMetadata).toBe('function')
  })

  it('should return a logger', () => {
    const kafka = new Kafka({ clientId: 'test-app' })
    const logger = kafka.logger()
    expect(logger).toBeDefined()
    expect(typeof logger.info).toBe('function')
    expect(typeof logger.error).toBe('function')
    expect(typeof logger.warn).toBe('function')
    expect(typeof logger.debug).toBe('function')
  })

  it('should accept KafkaLake-specific config options', () => {
    const kafka = new Kafka({
      clientId: 'test-app',
      endpoint: 'https://api.kafkalake.dev',
      apiKey: 'test-key',
      localPath: '.kafkalake-test',
    })
    expect(kafka).toBeInstanceOf(Kafka)
  })
})

// ============================================================================
// Producer Tests
// ============================================================================

describe('Producer class', () => {
  let kafka: Kafka
  let producer: Producer
  const testTopic = `test-kafkajs-producer-${uniqueTestId()}`

  beforeEach(async () => {
    kafka = new Kafka({ clientId: 'test-producer' })
    producer = kafka.producer()
  })

  afterEach(async () => {
    if (producer) {
      await producer.disconnect()
    }
  })

  it('should connect successfully', async () => {
    await expect(producer.connect()).resolves.toBeUndefined()
  })

  it('should disconnect successfully', async () => {
    await producer.connect()
    await expect(producer.disconnect()).resolves.toBeUndefined()
  })

  it('should throw error when sending without connecting', async () => {
    await expect(
      producer.send({
        topic: testTopic,
        messages: [{ value: 'test' }],
      })
    ).rejects.toThrow('Producer is not connected')
  })

  it('should send a single message', async () => {
    await producer.connect()

    const result = await producer.send({
      topic: testTopic,
      messages: [{ value: JSON.stringify({ action: 'click' }) }],
    })

    expect(result).toHaveLength(1)
    expect(result[0].topicName).toBe(testTopic)
    expect(result[0].errorCode).toBe(0)
    expect(result[0].offset).toBeDefined()
  })

  it('should send a message with key', async () => {
    await producer.connect()

    const result = await producer.send({
      topic: testTopic,
      messages: [
        {
          key: 'user-1',
          value: JSON.stringify({ action: 'click' }),
        },
      ],
    })

    expect(result).toHaveLength(1)
    expect(result[0].errorCode).toBe(0)
  })

  it('should send multiple messages', async () => {
    await producer.connect()

    const result = await producer.send({
      topic: testTopic,
      messages: [
        { value: JSON.stringify({ id: 1 }) },
        { value: JSON.stringify({ id: 2 }) },
        { value: JSON.stringify({ id: 3 }) },
      ],
    })

    expect(result).toHaveLength(3)
    result.forEach((r) => {
      expect(r.errorCode).toBe(0)
      expect(r.offset).toBeDefined()
    })
  })

  it('should send messages with headers', async () => {
    await producer.connect()

    const result = await producer.send({
      topic: testTopic,
      messages: [
        {
          value: JSON.stringify({ data: 'test' }),
          headers: {
            'correlation-id': 'abc123',
            'content-type': 'application/json',
          },
        },
      ],
    })

    expect(result).toHaveLength(1)
    expect(result[0].errorCode).toBe(0)
  })

  it('should send messages with Buffer values', async () => {
    await producer.connect()

    const result = await producer.send({
      topic: testTopic,
      messages: [
        {
          key: Buffer.from('key-1'),
          value: Buffer.from(JSON.stringify({ data: 'buffer-test' })),
        },
      ],
    })

    expect(result).toHaveLength(1)
    expect(result[0].errorCode).toBe(0)
  })

  it('should support sendBatch for multiple topics', async () => {
    await producer.connect()

    const topic2 = `${testTopic}-2`
    const result = await producer.sendBatch({
      topicMessages: [
        {
          topic: testTopic,
          messages: [{ value: JSON.stringify({ topic: 1 }) }],
        },
        {
          topic: topic2,
          messages: [{ value: JSON.stringify({ topic: 2 }) }],
        },
      ],
    })

    expect(result).toHaveLength(2)
  })

  it('should return this from on() for chaining', () => {
    const result = producer.on('producer.connect', () => {})
    expect(result).toBe(producer)
  })

  it('should throw error for transactions', async () => {
    await producer.connect()
    await expect(producer.transaction()).rejects.toThrow('Transactions are not supported')
  })

  it('should report isIdempotent correctly', () => {
    const regularProducer = kafka.producer()
    expect(regularProducer.isIdempotent()).toBe(false)

    const idempotentProducer = kafka.producer({ idempotent: true })
    expect(idempotentProducer.isIdempotent()).toBe(true)
  })
})

// ============================================================================
// Consumer Tests
// ============================================================================

describe('Consumer class', () => {
  let kafka: Kafka
  let producer: Producer
  let consumer: Consumer
  const testTopic = `test-kafkajs-consumer-${uniqueTestId()}`
  const testGroupId = `test-group-${uniqueTestId()}`

  beforeEach(async () => {
    kafka = new Kafka({ clientId: 'test-consumer' })
    producer = kafka.producer()
    consumer = kafka.consumer({ groupId: testGroupId })

    // Seed some test messages
    await producer.connect()
    await producer.send({
      topic: testTopic,
      messages: [
        { key: 'key-1', value: JSON.stringify({ id: 1, data: 'first' }) },
        { key: 'key-2', value: JSON.stringify({ id: 2, data: 'second' }) },
        { key: 'key-3', value: JSON.stringify({ id: 3, data: 'third' }) },
      ],
    })
  })

  afterEach(async () => {
    if (consumer) {
      await consumer.disconnect()
    }
    if (producer) {
      await producer.disconnect()
    }
  })

  it('should connect successfully', async () => {
    await expect(consumer.connect()).resolves.toBeUndefined()
  })

  it('should disconnect successfully', async () => {
    await consumer.connect()
    await expect(consumer.disconnect()).resolves.toBeUndefined()
  })

  it('should throw error when subscribing without connecting', async () => {
    await expect(
      consumer.subscribe({ topic: testTopic })
    ).rejects.toThrow('Consumer is not connected')
  })

  it('should subscribe to a single topic', async () => {
    await consumer.connect()
    await expect(
      consumer.subscribe({ topic: testTopic })
    ).resolves.toBeUndefined()
  })

  it('should subscribe to multiple topics', async () => {
    await consumer.connect()
    await expect(
      consumer.subscribe({ topics: [testTopic, `${testTopic}-2`] })
    ).resolves.toBeUndefined()
  })

  it('should subscribe with fromBeginning option', async () => {
    await consumer.connect()
    await expect(
      consumer.subscribe({ topic: testTopic, fromBeginning: true })
    ).resolves.toBeUndefined()
  })

  it('should throw error when running without subscribing', async () => {
    await consumer.connect()
    await expect(
      consumer.run({
        eachMessage: async () => {},
      })
    ).rejects.toThrow('No topics subscribed')
  })

  it('should throw error when running without handler', async () => {
    await consumer.connect()
    await consumer.subscribe({ topic: testTopic })
    await expect(
      consumer.run({})
    ).rejects.toThrow('Either eachMessage or eachBatch handler is required')
  })

  it('should consume messages with eachMessage handler', async () => {
    await consumer.connect()
    await consumer.subscribe({ topic: testTopic, fromBeginning: true })

    const messages: Array<{ topic: string; partition: number; value: string }> = []

    // Run in background and stop after collecting messages
    const runPromise = consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        messages.push({
          topic,
          partition,
          value: message.value?.toString() ?? '',
        })
        if (messages.length >= 3) {
          await consumer.stop()
        }
      },
    })

    // Wait for consumer to process messages
    await Promise.race([
      runPromise,
      new Promise((resolve) => setTimeout(resolve, 2000)),
    ])

    expect(messages.length).toBeGreaterThanOrEqual(1)
    expect(messages[0].topic).toBe(testTopic)
  })

  it('should provide message with correct structure', async () => {
    await consumer.connect()
    await consumer.subscribe({ topic: testTopic, fromBeginning: true })

    let receivedMessage: {
      key: Buffer | null
      value: Buffer | null
      headers: Record<string, Buffer | undefined>
      timestamp: string
      offset: string
      size: number
      attributes: number
    } | null = null

    const runPromise = consumer.run({
      eachMessage: async ({ message }) => {
        receivedMessage = message
        await consumer.stop()
      },
    })

    await Promise.race([
      runPromise,
      new Promise((resolve) => setTimeout(resolve, 2000)),
    ])

    expect(receivedMessage).not.toBeNull()
    if (receivedMessage) {
      expect(receivedMessage.key).toBeInstanceOf(Buffer)
      expect(receivedMessage.value).toBeInstanceOf(Buffer)
      expect(typeof receivedMessage.timestamp).toBe('string')
      expect(typeof receivedMessage.offset).toBe('string')
      expect(typeof receivedMessage.size).toBe('number')
      expect(typeof receivedMessage.attributes).toBe('number')
    }
  })

  it('should support pause and resume', async () => {
    await consumer.connect()
    await consumer.subscribe({ topic: testTopic, fromBeginning: true })

    // These should not throw
    expect(() => consumer.pause([{ topic: testTopic }])).not.toThrow()
    expect(() => consumer.resume([{ topic: testTopic }])).not.toThrow()
  })

  it('should support describeGroup', async () => {
    await consumer.connect()
    const description = await consumer.describeGroup()

    expect(description.groupId).toBe(testGroupId)
    expect(description.protocol).toBe('kafkalake')
    expect(description.protocolType).toBe('consumer')
  })

  it('should return this from on() for chaining', () => {
    const result = consumer.on('consumer.heartbeat', () => {})
    expect(result).toBe(consumer)
  })

  it('should support committed() method', async () => {
    await consumer.connect()
    const committed = await consumer.committed()
    expect(Array.isArray(committed)).toBe(true)
  })
})

// ============================================================================
// Admin Tests
// ============================================================================

describe('Admin class', () => {
  let kafka: Kafka
  let admin: ReturnType<Kafka['admin']>

  beforeEach(() => {
    kafka = new Kafka({ clientId: 'test-admin' })
    admin = kafka.admin()
  })

  afterEach(async () => {
    await admin.disconnect()
  })

  it('should connect and disconnect', async () => {
    await expect(admin.connect()).resolves.toBeUndefined()
    await expect(admin.disconnect()).resolves.toBeUndefined()
  })

  it('should return empty array for listTopics', async () => {
    await admin.connect()
    const topics = await admin.listTopics()
    expect(Array.isArray(topics)).toBe(true)
  })

  it('should return true for createTopics', async () => {
    await admin.connect()
    const result = await admin.createTopics({
      topics: [{ topic: 'new-topic' }],
    })
    expect(result).toBe(true)
  })

  it('should not throw for deleteTopics', async () => {
    await admin.connect()
    await expect(
      admin.deleteTopics({ topics: ['some-topic'] })
    ).resolves.toBeUndefined()
  })

  it('should return metadata for fetchTopicMetadata', async () => {
    await admin.connect()
    const metadata = await admin.fetchTopicMetadata({
      topics: ['topic-1', 'topic-2'],
    })

    expect(metadata.topics).toHaveLength(2)
    expect(metadata.topics[0].name).toBe('topic-1')
    expect(metadata.topics[0].partitions).toHaveLength(1)
    expect(metadata.topics[0].partitions[0].partitionId).toBe(0)
  })
})

// ============================================================================
// Constants Tests
// ============================================================================

describe('KafkaJS Constants', () => {
  it('should export logLevel constants', () => {
    expect(logLevel.NOTHING).toBe(0)
    expect(logLevel.ERROR).toBe(1)
    expect(logLevel.WARN).toBe(2)
    expect(logLevel.INFO).toBe(4)
    expect(logLevel.DEBUG).toBe(5)
  })

  it('should export CompressionTypes constants', () => {
    expect(CompressionTypes.None).toBe(0)
    expect(CompressionTypes.GZIP).toBe(1)
    expect(CompressionTypes.Snappy).toBe(2)
    expect(CompressionTypes.LZ4).toBe(3)
    expect(CompressionTypes.ZSTD).toBe(4)
  })

  it('should export Partitioners', () => {
    expect(typeof Partitioners.DefaultPartitioner).toBe('function')
    expect(typeof Partitioners.LegacyPartitioner).toBe('function')
    expect(typeof Partitioners.JavaCompatiblePartitioner).toBe('function')
  })
})

// ============================================================================
// Integration Tests
// ============================================================================

describe('KafkaJS Integration', () => {
  it('should support full produce-consume workflow', async () => {
    const kafka = new Kafka({ clientId: 'integration-test' })
    const testTopic = `integration-test-${uniqueTestId()}`
    const groupId = `integration-group-${uniqueTestId()}`

    // Producer
    const producer = kafka.producer()
    await producer.connect()

    await producer.send({
      topic: testTopic,
      messages: [
        { key: 'user-1', value: JSON.stringify({ action: 'click', ts: Date.now() }) },
        { key: 'user-2', value: JSON.stringify({ action: 'view', ts: Date.now() }) },
      ],
    })

    // Consumer
    const consumer = kafka.consumer({ groupId })
    await consumer.connect()
    await consumer.subscribe({ topic: testTopic, fromBeginning: true })

    const received: string[] = []

    const runPromise = consumer.run({
      eachMessage: async ({ message }) => {
        if (message.value) {
          received.push(message.value.toString())
        }
        if (received.length >= 2) {
          await consumer.stop()
        }
      },
    })

    await Promise.race([
      runPromise,
      new Promise((resolve) => setTimeout(resolve, 3000)),
    ])

    await producer.disconnect()
    await consumer.disconnect()

    expect(received.length).toBeGreaterThanOrEqual(1)
    const parsed = JSON.parse(received[0])
    expect(parsed.action).toBeDefined()
  })

  it('should handle message values as strings', async () => {
    const kafka = new Kafka({ clientId: 'string-test' })
    const testTopic = `string-test-${uniqueTestId()}`

    const producer = kafka.producer()
    await producer.connect()

    // Send plain string (not JSON)
    await producer.send({
      topic: testTopic,
      messages: [
        { value: 'plain text message' },
      ],
    })

    await producer.disconnect()

    // Verify it was stored
    const consumer = kafka.consumer({ groupId: `string-group-${uniqueTestId()}` })
    await consumer.connect()
    await consumer.subscribe({ topic: testTopic, fromBeginning: true })

    let receivedValue = ''

    const runPromise = consumer.run({
      eachMessage: async ({ message }) => {
        receivedValue = message.value?.toString() ?? ''
        await consumer.stop()
      },
    })

    await Promise.race([
      runPromise,
      new Promise((resolve) => setTimeout(resolve, 2000)),
    ])

    await consumer.disconnect()

    expect(receivedValue).toBe('plain text message')
  })

  it('should handle null values', async () => {
    const kafka = new Kafka({ clientId: 'null-test' })
    const testTopic = `null-test-${uniqueTestId()}`

    const producer = kafka.producer()
    await producer.connect()

    await producer.send({
      topic: testTopic,
      messages: [
        { key: 'tombstone', value: null },
      ],
    })

    await producer.disconnect()

    // Verify it was stored
    const consumer = kafka.consumer({ groupId: `null-group-${uniqueTestId()}` })
    await consumer.connect()
    await consumer.subscribe({ topic: testTopic, fromBeginning: true })

    let receivedValue: Buffer | null = Buffer.from('not-null')

    const runPromise = consumer.run({
      eachMessage: async ({ message }) => {
        receivedValue = message.value
        await consumer.stop()
      },
    })

    await Promise.race([
      runPromise,
      new Promise((resolve) => setTimeout(resolve, 2000)),
    ])

    await consumer.disconnect()

    expect(receivedValue).toBeNull()
  })
})
