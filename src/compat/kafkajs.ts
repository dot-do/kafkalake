/**
 * KafkaJS-compatible API wrapper for KafkaLake
 *
 * This module provides a KafkaJS-compatible interface that maps to KafkaLake internals,
 * enabling easy migration for existing KafkaJS users.
 *
 * @example
 * ```typescript
 * import { Kafka } from '@dotdo/kafkalake/kafkajs'
 *
 * const kafka = new Kafka({ clientId: 'my-app' })
 *
 * // Producer
 * const producer = kafka.producer()
 * await producer.connect()
 * await producer.send({
 *   topic: 'events',
 *   messages: [{ key: 'user-1', value: JSON.stringify({ action: 'click' }) }]
 * })
 * await producer.disconnect()
 *
 * // Consumer
 * const consumer = kafka.consumer({ groupId: 'my-group' })
 * await consumer.connect()
 * await consumer.subscribe({ topic: 'events', fromBeginning: true })
 * await consumer.run({
 *   eachMessage: async ({ topic, partition, message }) => {
 *     console.log(message.value.toString())
 *   }
 * })
 * ```
 *
 * ## Unsupported Features
 *
 * The following KafkaJS features are not supported by KafkaLake:
 * - **Transactions**: KafkaLake does not support transactional producers/consumers
 * - **Compression**: Messages are stored in Parquet format with built-in compression
 * - **Custom Partitioners**: KafkaLake uses a simpler partitioning model
 * - **SASL/SSL Authentication**: Use KafkaLake's API key authentication instead
 * - **Admin Operations**: Topic management is handled differently
 * - **Idempotent Producer**: Not yet implemented
 * - **Consumer Seek**: Limited seek support
 */

import {
  KafkaLakeClient,
  type KafkaLakeClientOptions,
} from '../client/index.js'
import type {
  KafkaLakeMessage,
  ProduceMessage,
  ConsumerConfig as KafkaLakeConsumerConfig,
  Logger,
} from '../types.js'
import { consoleLogger } from '../logging/index.js'
import { Consumer as KafkaLakeConsumer } from '../consumer/index.js'
import { ProducerError, ConsumerError } from '../errors.js'

// ============================================================================
// KafkaJS-compatible Types
// ============================================================================

/**
 * KafkaJS-compatible message format
 */
export interface KafkaJSMessage {
  /** Message key (optional) */
  key?: string | Buffer | null
  /** Message value */
  value: string | Buffer | null
  /** Optional headers */
  headers?: Record<string, string | Buffer | (string | Buffer)[]>
  /** Optional partition to send to */
  partition?: number
  /** Optional timestamp */
  timestamp?: string
}

/**
 * KafkaJS-compatible record metadata
 */
export interface RecordMetadata {
  topicName: string
  partition: number
  errorCode: number
  offset?: string
  timestamp?: string
  baseOffset?: string
  logAppendTime?: string
  logStartOffset?: string
}

/**
 * KafkaJS-compatible producer record
 */
export interface ProducerRecord {
  topic: string
  messages: KafkaJSMessage[]
  acks?: number
  timeout?: number
  compression?: number
}

/**
 * KafkaJS-compatible batch result
 */
export interface ProducerBatch {
  topicMessages: ProducerRecord[]
  acks?: number
  timeout?: number
  compression?: number
}

/**
 * KafkaJS-compatible consumer subscribe options
 */
export interface ConsumerSubscribeTopics {
  topics: (string | RegExp)[]
  fromBeginning?: boolean
}

/**
 * KafkaJS-compatible consumer subscribe topic (single topic)
 */
export interface ConsumerSubscribeTopic {
  topic: string | RegExp
  fromBeginning?: boolean
}

/**
 * KafkaJS-compatible consumed message
 */
export interface EachMessagePayload {
  topic: string
  partition: number
  message: {
    key: Buffer | null
    value: Buffer | null
    headers: Record<string, Buffer | undefined>
    timestamp: string
    offset: string
    size: number
    attributes: number
  }
  heartbeat: () => Promise<void>
  pause: () => () => void
}

/**
 * KafkaJS-compatible batch payload
 */
export interface EachBatchPayload {
  batch: {
    topic: string
    partition: number
    highWatermark: string
    messages: Array<{
      key: Buffer | null
      value: Buffer | null
      headers: Record<string, Buffer | undefined>
      timestamp: string
      offset: string
      size: number
      attributes: number
    }>
  }
  resolveOffset: (offset: string) => void
  heartbeat: () => Promise<void>
  commitOffsetsIfNecessary: () => Promise<void>
  uncommittedOffsets: () => { topics: Array<{ topic: string; partitions: Array<{ partition: number; offset: string }> }> }
  isRunning: () => boolean
  isStale: () => boolean
  pause: () => () => void
}

/**
 * KafkaJS-compatible run config
 */
export interface ConsumerRunConfig {
  eachMessage?: (payload: EachMessagePayload) => Promise<void>
  eachBatch?: (payload: EachBatchPayload) => Promise<void>
  autoCommit?: boolean
  autoCommitInterval?: number
  autoCommitThreshold?: number
  eachBatchAutoResolve?: boolean
  partitionsConsumedConcurrently?: number
}

/**
 * KafkaJS-compatible Kafka configuration
 */
export interface KafkaConfig {
  clientId?: string
  brokers?: string[] | (() => string[] | Promise<string[]>)
  /** KafkaLake-specific: API endpoint */
  endpoint?: string
  /** KafkaLake-specific: API key */
  apiKey?: string
  /** KafkaLake-specific: local storage path */
  localPath?: string
  /** Connection timeout (not used - for compatibility only) */
  connectionTimeout?: number
  /** Request timeout (not used - for compatibility only) */
  requestTimeout?: number
  /** Enforce request timeout (not used - for compatibility only) */
  enforceRequestTimeout?: boolean
  /** Retry configuration (not used - for compatibility only) */
  retry?: {
    maxRetryTime?: number
    initialRetryTime?: number
    factor?: number
    multiplier?: number
    retries?: number
  }
  /** SSL configuration (not used - for compatibility only) */
  ssl?: boolean | object
  /** SASL configuration (not used - for compatibility only) */
  sasl?: object
  /** Log level (not used - for compatibility only) */
  logLevel?: number
  /** Log creator (not used - for compatibility only) */
  logCreator?: unknown
}

/**
 * KafkaJS-compatible producer configuration
 */
export interface ProducerConfig {
  createPartitioner?: unknown
  retry?: {
    maxRetryTime?: number
    initialRetryTime?: number
    factor?: number
    multiplier?: number
    retries?: number
  }
  metadataMaxAge?: number
  allowAutoTopicCreation?: boolean
  idempotent?: boolean
  transactionalId?: string
  transactionTimeout?: number
  maxInFlightRequests?: number
}

/**
 * KafkaJS-compatible consumer configuration
 */
export interface ConsumerConfig {
  groupId: string
  partitionAssigners?: unknown[]
  metadataMaxAge?: number
  sessionTimeout?: number
  rebalanceTimeout?: number
  heartbeatInterval?: number
  maxBytesPerPartition?: number
  minBytes?: number
  maxBytes?: number
  maxWaitTimeInMs?: number
  retry?: {
    maxRetryTime?: number
    initialRetryTime?: number
    factor?: number
    multiplier?: number
    retries?: number
  }
  allowAutoTopicCreation?: boolean
  maxInFlightRequests?: number
  readUncommitted?: boolean
  rackId?: string
}

// ============================================================================
// KafkaJS-compatible Producer
// ============================================================================

/**
 * KafkaJS-compatible Producer
 *
 * Maps KafkaJS producer methods to KafkaLake client internals.
 */
export class Producer {
  private client: KafkaLakeClient
  private connected = false
  private readonly config: ProducerConfig
  private logger: Logger

  constructor(client: KafkaLakeClient, config: ProducerConfig = {}, logger: Logger = consoleLogger) {
    this.client = client
    this.config = config
    this.logger = logger

    // Warn about unsupported features
    if (config.transactionalId) {
      this.logger.warn('Transactions are not supported. transactionalId will be ignored.')
    }
    if (config.idempotent) {
      this.logger.warn('Idempotent producer is not yet implemented. idempotent will be ignored.')
    }
    if (config.createPartitioner) {
      this.logger.warn('Custom partitioners are not supported. createPartitioner will be ignored.')
    }
  }

  /**
   * Connect the producer
   *
   * Note: KafkaLake doesn't require explicit connection, but this method
   * is provided for API compatibility.
   */
  async connect(): Promise<void> {
    this.connected = true
  }

  /**
   * Disconnect the producer
   */
  async disconnect(): Promise<void> {
    this.connected = false
  }

  /**
   * Check if producer is connected
   */
  isIdempotent(): boolean {
    return this.config.idempotent ?? false
  }

  /**
   * Send messages to a topic
   */
  async send(record: ProducerRecord): Promise<RecordMetadata[]> {
    if (!this.connected) {
      throw new ProducerError('Producer is not connected. Call connect() first.')
    }

    if (record.compression) {
      this.logger.warn('Compression is handled internally via Parquet. compression option will be ignored.')
    }

    const { topic, messages } = record
    const results: RecordMetadata[] = []

    // Convert KafkaJS messages to KafkaLake format
    const kafkaLakeMessages: ProduceMessage<unknown>[] = messages.map((msg) => ({
      key: bufferToString(msg.key),
      value: parseMessageValue(msg.value),
      headers: convertHeaders(msg.headers),
    }))

    try {
      const produceResults = await this.client.produceMany(topic, kafkaLakeMessages)

      for (const result of produceResults) {
        for (let i = 0; i < result.offsets.length; i++) {
          const offset = result.offsets[i]
          if (offset === undefined) continue
          results.push({
            topicName: topic,
            partition: result.partition,
            errorCode: 0,
            offset: offset.toString(),
            timestamp: Date.now().toString(),
          })
        }
      }
    } catch (error) {
      if (error instanceof ProducerError) {
        throw error
      }
      throw new ProducerError(
        `Failed to send messages to topic "${topic}": ${error instanceof Error ? error.message : String(error)}`
      )
    }

    return results
  }

  /**
   * Send a batch of messages to multiple topics
   */
  async sendBatch(batch: ProducerBatch): Promise<RecordMetadata[]> {
    if (!this.connected) {
      throw new ProducerError('Producer is not connected. Call connect() first.')
    }

    const allResults: RecordMetadata[] = []

    for (const record of batch.topicMessages) {
      const results = await this.send(record)
      allResults.push(...results)
    }

    return allResults
  }

  /**
   * Get producer events (no-op for compatibility)
   */
  on(_event: string, _listener: (...args: unknown[]) => void): this {
    // Events not implemented - return this for chaining
    return this
  }

  /**
   * Begin a transaction (not supported)
   */
  async transaction(): Promise<never> {
    throw new ProducerError('Transactions are not supported by KafkaLake')
  }
}

// ============================================================================
// KafkaJS-compatible Consumer
// ============================================================================

/**
 * KafkaJS-compatible Consumer
 *
 * Maps KafkaJS consumer methods to KafkaLake consumer internals.
 */
export class Consumer {
  private client: KafkaLakeClient
  private kafkaLakeConsumer: KafkaLakeConsumer | null = null
  private readonly config: ConsumerConfig
  private connected = false
  private subscriptions: Array<{ topic: string; fromBeginning: boolean }> = []
  private running = false
  private paused = false
  private stopRequested = false
  private logger: Logger

  constructor(client: KafkaLakeClient, config: ConsumerConfig, logger: Logger = consoleLogger) {
    this.client = client
    this.config = config
    this.logger = logger

    // Warn about unsupported features
    if (config.partitionAssigners) {
      this.logger.warn('Custom partition assigners are not supported. partitionAssigners will be ignored.')
    }
    if (config.readUncommitted) {
      this.logger.warn('Read uncommitted is not supported. readUncommitted will be ignored.')
    }
  }

  /**
   * Connect the consumer
   */
  async connect(): Promise<void> {
    this.connected = true
  }

  /**
   * Disconnect the consumer
   */
  async disconnect(): Promise<void> {
    await this.stop()
    this.connected = false
    this.kafkaLakeConsumer = null
  }

  /**
   * Subscribe to topics
   */
  async subscribe(subscription: ConsumerSubscribeTopics | ConsumerSubscribeTopic): Promise<void> {
    if (!this.connected) {
      throw new ConsumerError('Consumer is not connected. Call connect() first.')
    }

    const topics = 'topics' in subscription ? subscription.topics : [subscription.topic]
    const fromBeginning = subscription.fromBeginning ?? false

    for (const topic of topics) {
      if (topic instanceof RegExp) {
        this.logger.warn('RegExp topic patterns are not supported. Skipping pattern.')
        continue
      }
      this.subscriptions.push({ topic, fromBeginning })
    }
  }

  /**
   * Run the consumer
   */
  async run(config: ConsumerRunConfig): Promise<void> {
    if (!this.connected) {
      throw new ConsumerError('Consumer is not connected. Call connect() first.')
    }

    if (this.subscriptions.length === 0) {
      throw new ConsumerError('No topics subscribed. Call subscribe() before run().')
    }

    if (!config.eachMessage && !config.eachBatch) {
      throw new ConsumerError('Either eachMessage or eachBatch handler is required.')
    }

    this.running = true
    this.stopRequested = false

    // Use consumeStream for each subscribed topic
    // This provides better local mode support than using the Consumer class directly
    if (config.eachMessage) {
      await this.runWithEachMessage(config.eachMessage, config)
    } else if (config.eachBatch) {
      await this.runWithEachBatch(config.eachBatch, config)
    }
  }

  /**
   * Run consumer with eachMessage handler using consumeStream
   */
  private async runWithEachMessage(
    handler: (payload: EachMessagePayload) => Promise<void>,
    config: ConsumerRunConfig
  ): Promise<void> {
    const promises: Promise<void>[] = []

    for (const sub of this.subscriptions) {
      const promise = this.consumeTopicWithEachMessage(sub.topic, sub.fromBeginning, handler, config)
      promises.push(promise)
    }

    await Promise.all(promises)
  }

  /**
   * Consume a single topic with eachMessage handler
   */
  private async consumeTopicWithEachMessage(
    topic: string,
    fromBeginning: boolean,
    handler: (payload: EachMessagePayload) => Promise<void>,
    config: ConsumerRunConfig
  ): Promise<void> {
    const stream = this.client.consumeStream<unknown>(topic, {
      groupId: this.config.groupId,
      fromBeginning,
      autoCommit: config.autoCommit ?? true,
      autoCommitInterval: config.autoCommitInterval ?? 5000,
      streaming: true, // Keep polling for new messages
    })

    for await (const message of stream) {
      if (this.stopRequested || !this.running) {
        break
      }

      if (this.paused) {
        // Wait while paused
        while (this.paused && this.running && !this.stopRequested) {
          await new Promise((resolve) => setTimeout(resolve, 100))
        }
        if (this.stopRequested || !this.running) {
          break
        }
      }

      const kafkaJSMessage = convertToKafkaJSMessage(message)

      await handler({
        topic,
        partition: message._partition,
        message: kafkaJSMessage,
        heartbeat: async () => {
          // Heartbeat is handled internally by KafkaLake
        },
        pause: () => {
          this.paused = true
          return () => {
            this.paused = false
          }
        },
      })
    }
  }

  /**
   * Run consumer with eachBatch handler using consumeStream
   */
  private async runWithEachBatch(
    handler: (payload: EachBatchPayload) => Promise<void>,
    config: ConsumerRunConfig
  ): Promise<void> {
    const promises: Promise<void>[] = []

    for (const sub of this.subscriptions) {
      const promise = this.consumeTopicWithEachBatch(sub.topic, sub.fromBeginning, handler, config)
      promises.push(promise)
    }

    await Promise.all(promises)
  }

  /**
   * Consume a single topic with eachBatch handler
   */
  private async consumeTopicWithEachBatch(
    topic: string,
    fromBeginning: boolean,
    handler: (payload: EachBatchPayload) => Promise<void>,
    config: ConsumerRunConfig
  ): Promise<void> {
    const batchSize = config.autoCommitThreshold ?? 100
    let batch: KafkaLakeMessage<unknown>[] = []

    const stream = this.client.consumeStream<unknown>(topic, {
      groupId: this.config.groupId,
      fromBeginning,
      autoCommit: config.autoCommit ?? true,
      autoCommitInterval: config.autoCommitInterval ?? 5000,
      maxBatchSize: batchSize,
      streaming: true,
    })

    for await (const message of stream) {
      if (this.stopRequested || !this.running) {
        break
      }

      if (this.paused) {
        while (this.paused && this.running && !this.stopRequested) {
          await new Promise((resolve) => setTimeout(resolve, 100))
        }
        if (this.stopRequested || !this.running) {
          break
        }
      }

      batch.push(message)

      // Process batch when full or on timeout
      if (batch.length >= batchSize) {
        await this.processBatch(topic, batch, handler, config)
        batch = []
      }
    }

    // Process remaining messages
    if (batch.length > 0) {
      await this.processBatch(topic, batch, handler, config)
    }
  }

  /**
   * Process a batch of messages
   */
  private async processBatch(
    topic: string,
    messages: KafkaLakeMessage<unknown>[],
    handler: (payload: EachBatchPayload) => Promise<void>,
    config: ConsumerRunConfig
  ): Promise<void> {
    if (messages.length === 0) return

    const firstMsg = messages[0]
    const lastMsg = messages[messages.length - 1]
    if (!firstMsg || !lastMsg) return

    const partition = firstMsg._partition
    const kafkaJSMessages = messages.map(convertToKafkaJSMessage)
    let resolvedOffset = ''

    await handler({
      batch: {
        topic,
        partition,
        highWatermark: (lastMsg._offset + 1n).toString(),
        messages: kafkaJSMessages,
      },
      resolveOffset: (offset: string) => {
        resolvedOffset = offset
      },
      heartbeat: async () => {
        // Heartbeat is handled internally
      },
      commitOffsetsIfNecessary: async () => {
        // Commit handled by stream
      },
      uncommittedOffsets: () => ({
        topics: [{
          topic,
          partitions: [{
            partition,
            offset: resolvedOffset || firstMsg._offset.toString(),
          }],
        }],
      }),
      isRunning: () => this.running,
      isStale: () => false,
      pause: () => {
        this.paused = true
        return () => {
          this.paused = false
        }
      },
    })
  }

  /**
   * Stop the consumer
   */
  async stop(): Promise<void> {
    this.stopRequested = true
    this.running = false
  }

  /**
   * Pause consumption from specific topic-partitions
   */
  pause(topicPartitions: Array<{ topic: string; partitions?: number[] }>): void {
    this.paused = true
    // Note: KafkaLake doesn't support per-partition pause, so we pause all
    this.logger.warn('Per-partition pause is not supported. Pausing all consumption.')
  }

  /**
   * Resume consumption
   */
  resume(topicPartitions: Array<{ topic: string; partitions?: number[] }>): void {
    this.paused = false
  }

  /**
   * Seek to a specific offset (limited support)
   */
  async seek(options: { topic: string; partition: number; offset: string }): Promise<void> {
    this.logger.warn('Seek is not fully supported. Starting a new consumer with the specified offset.')
    // Note: This would require stopping and restarting the consumer with the new offset
    // For now, just log a warning
  }

  /**
   * Get committed offsets
   */
  async committed(): Promise<Array<{ topic: string; partition: number; offset: string }>> {
    // Not fully implemented - return empty array
    return []
  }

  /**
   * Describe the consumer group
   */
  async describeGroup(): Promise<{
    groupId: string
    members: Array<{ memberId: string; clientId: string }>
    protocol: string
    protocolType: string
    state: string
  }> {
    return {
      groupId: this.config.groupId,
      members: [],
      protocol: 'kafkalake',
      protocolType: 'consumer',
      state: this.running ? 'Stable' : 'Empty',
    }
  }

  /**
   * Get consumer events (no-op for compatibility)
   */
  on(_event: string, _listener: (...args: unknown[]) => void): this {
    // Events not implemented - return this for chaining
    return this
  }
}

// ============================================================================
// KafkaJS-compatible Kafka Class
// ============================================================================

/**
 * KafkaJS-compatible Kafka client
 *
 * This class provides the main entry point for KafkaJS-compatible API.
 * It wraps KafkaLake internals to provide familiar KafkaJS methods.
 *
 * @example
 * ```typescript
 * const kafka = new Kafka({ clientId: 'my-app' })
 * const producer = kafka.producer()
 * const consumer = kafka.consumer({ groupId: 'my-group' })
 * ```
 */
export class Kafka {
  private readonly config: KafkaConfig
  private readonly client: KafkaLakeClient
  private readonly compatLogger: Logger

  constructor(config: KafkaConfig = {}) {
    this.config = config
    // KafkaJS compat uses consoleLogger by default since users expect warnings to be visible
    this.compatLogger = consoleLogger

    // Map KafkaJS config to KafkaLake options
    const clientOptions: KafkaLakeClientOptions = {}

    if (config.endpoint) {
      clientOptions.endpoint = config.endpoint
    }
    if (config.apiKey) {
      clientOptions.apiKey = config.apiKey
    }
    if (config.localPath) {
      clientOptions.localPath = config.localPath
    }

    // Warn about unsupported features
    if (config.ssl) {
      this.compatLogger.warn('SSL configuration is not supported. Use apiKey for authentication.')
    }
    if (config.sasl) {
      this.compatLogger.warn('SASL configuration is not supported. Use apiKey for authentication.')
    }
    if (config.brokers && config.brokers.length > 0) {
      this.compatLogger.warn('Broker configuration is ignored. Use endpoint for remote access.')
    }

    this.client = new KafkaLakeClient(clientOptions)
  }

  /**
   * Create a producer instance
   */
  producer(config: ProducerConfig = {}): Producer {
    return new Producer(this.client, config, this.compatLogger)
  }

  /**
   * Create a consumer instance
   */
  consumer(config: ConsumerConfig): Consumer {
    return new Consumer(this.client, config, this.compatLogger)
  }

  /**
   * Create an admin instance (limited support)
   */
  admin(): {
    connect: () => Promise<void>
    disconnect: () => Promise<void>
    listTopics: () => Promise<string[]>
    createTopics: (options: { topics: Array<{ topic: string }> }) => Promise<boolean>
    deleteTopics: (options: { topics: string[] }) => Promise<void>
    fetchTopicMetadata: (options: { topics: string[] }) => Promise<{ topics: Array<{ name: string; partitions: Array<{ partitionId: number }> }> }>
  } {
    const logger = this.compatLogger
    logger.warn('Admin operations have limited support.')

    return {
      connect: async () => {},
      disconnect: async () => {},
      listTopics: async () => {
        logger.warn('listTopics is not fully supported.')
        return []
      },
      createTopics: async () => {
        logger.warn('createTopics is not supported. Topics are created automatically.')
        return true
      },
      deleteTopics: async () => {
        logger.warn('deleteTopics is not supported.')
      },
      fetchTopicMetadata: async (options) => ({
        topics: options.topics.map((topic) => ({
          name: topic,
          partitions: [{ partitionId: 0 }], // KafkaLake uses single partition by default
        })),
      }),
    }
  }

  /**
   * Get the logger instance
   */
  logger() {
    const l = this.compatLogger
    return {
      info: (msg: string, ...args: unknown[]) => l.info(msg, args.length > 0 ? { args } : undefined),
      error: (msg: string, ...args: unknown[]) => l.error(msg, args.length > 0 ? args[0] : undefined),
      warn: (msg: string, ...args: unknown[]) => l.warn(msg, args.length > 0 ? { args } : undefined),
      debug: (msg: string, ...args: unknown[]) => l.debug(msg, args.length > 0 ? { args } : undefined),
    }
  }
}

// ============================================================================
// Helper Functions
// ============================================================================

/**
 * Convert Buffer or string to string
 */
function bufferToString(value: string | Buffer | null | undefined): string | undefined {
  if (value === null || value === undefined) {
    return undefined
  }
  if (typeof value === 'string') {
    return value
  }
  if (Buffer.isBuffer(value)) {
    return value.toString('utf-8')
  }
  return String(value)
}

/**
 * Convert string to Buffer
 */
function stringToBuffer(value: string | null | undefined): Buffer | null {
  if (value === null || value === undefined) {
    return null
  }
  return Buffer.from(value, 'utf-8')
}

/**
 * Parse message value from KafkaJS format
 */
function parseMessageValue(value: string | Buffer | null): unknown {
  if (value === null) {
    return null
  }

  const strValue = bufferToString(value) ?? ''

  // Try to parse as JSON
  try {
    return JSON.parse(strValue)
  } catch {
    // Return as string if not valid JSON
    return strValue
  }
}

/**
 * Convert KafkaJS headers to KafkaLake format
 */
function convertHeaders(
  headers: Record<string, string | Buffer | (string | Buffer)[]> | undefined
): Record<string, string> | undefined {
  if (!headers) {
    return undefined
  }

  const result: Record<string, string> = {}
  for (const [key, value] of Object.entries(headers)) {
    if (Array.isArray(value)) {
      // Take the first value if array
      result[key] = bufferToString(value[0]) ?? ''
    } else {
      result[key] = bufferToString(value) ?? ''
    }
  }
  return result
}

/**
 * Convert KafkaLake message to KafkaJS format
 */
function convertToKafkaJSMessage(message: KafkaLakeMessage<unknown>): {
  key: Buffer | null
  value: Buffer | null
  headers: Record<string, Buffer | undefined>
  timestamp: string
  offset: string
  size: number
  attributes: number
} {
  // Serialize value to string for Buffer conversion
  let valueStr: string | null = null
  if (message._value !== null && message._value !== undefined) {
    if (typeof message._value === 'string') {
      valueStr = message._value
    } else {
      valueStr = JSON.stringify(message._value)
    }
  }

  // Convert headers to Buffer format
  const headers: Record<string, Buffer | undefined> = {}
  if (message._headers) {
    for (const [key, value] of Object.entries(message._headers)) {
      headers[key] = value ? Buffer.from(value, 'utf-8') : undefined
    }
  }

  // Convert key to Buffer
  let keyBuffer: Buffer | null = null
  if (message._key !== undefined && message._key !== null) {
    if (message._key instanceof Uint8Array) {
      keyBuffer = Buffer.from(message._key)
    } else if (typeof message._key === 'string') {
      keyBuffer = Buffer.from(message._key, 'utf-8')
    } else {
      keyBuffer = Buffer.from(String(message._key), 'utf-8')
    }
  }

  return {
    key: keyBuffer,
    value: valueStr ? Buffer.from(valueStr, 'utf-8') : null,
    headers,
    timestamp: (message._ts / 1_000_000n).toString(), // Convert nanoseconds to milliseconds
    offset: message._offset.toString(),
    size: valueStr ? Buffer.byteLength(valueStr, 'utf-8') : 0,
    attributes: 0,
  }
}

// ============================================================================
// Log Levels (for compatibility)
// ============================================================================

export const logLevel = {
  NOTHING: 0,
  ERROR: 1,
  WARN: 2,
  INFO: 4,
  DEBUG: 5,
}

// ============================================================================
// Compression Types (for compatibility - not actually used)
// ============================================================================

export const CompressionTypes = {
  None: 0,
  GZIP: 1,
  Snappy: 2,
  LZ4: 3,
  ZSTD: 4,
}

// ============================================================================
// Partitioners (for compatibility - not actually used)
// ============================================================================

export const Partitioners = {
  /** Default partitioner - not implemented, uses KafkaLake's partitioning */
  DefaultPartitioner: () => {
    consoleLogger.warn('Custom partitioners are not supported.')
    return () => 0
  },
  /** Legacy partitioner - not implemented */
  LegacyPartitioner: () => {
    consoleLogger.warn('Custom partitioners are not supported.')
    return () => 0
  },
  /** JavaCompatiblePartitioner - not implemented */
  JavaCompatiblePartitioner: () => {
    consoleLogger.warn('Custom partitioners are not supported.')
    return () => 0
  },
}

// Default export
export default Kafka
