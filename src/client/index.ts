/**
 * KafkaLake Client SDK
 *
 * Main entry point for the KafkaLake API.
 * Provides produce(), consume(), find(), sql() methods.
 *
 * This module composes functionality from:
 * - produce-client.ts: Message production
 * - query-client.ts: Queries and aggregation
 * - consume-client.ts: Message consumption
 * - streaming-client.ts: Real-time streaming
 */

import type {
  KafkaLakeMessage,
  KafkaLakeOptions,
  TimeoutConfig,
  QueryFilter,
  FindOptions,
  ConsumerConfig,
  ShareGroupConfig,
  Topic,
  ProduceMessage,
  PartitionConfig,
  TopicMetadata,
  StreamOptions,
  AggregatePipelineStage,
  AggregateResult,
  ServiceFetcher,
  PatternSubscription,
  PatternMessage,
  Logger,
  Partitioner,
} from '../types.js'
import {
  createPipeline,
  extractInitialMatch,
  type PipelineStage,
} from '../aggregation/index.js'
import { LocalKafkaLake } from '../local/index.js'
import { Consumer, ShareGroup, type ConsumerEnv } from '../consumer/index.js'
import { type ConsumeIterator, type ConsumeOptions } from './consume-iterator.js'
import {
  ConsumerError,
  PermanentError,
  ValidationError,
} from '../errors.js'
import { encodeTopicForUrl } from '../validation.js'
import { validateQueryFilter } from '../validation/filter-validator.js'
import { validatePipeline } from '../validation/pipeline-validator.js'
import {
  fetchWithRetry,
  extractErrorMessage,
  getRemoteCircuitBreaker,
  type RetryConfig,
} from '../utils/retry.js'
import {
  VERSION_HEADER,
  API_VERSION,
} from '../api/index.js'
import {
  matchTopicPattern,
  topicMatchesPattern,
} from '../utils/topic-patterns.js'
import { resolveTimeouts } from '../config.js'
import { noopLogger } from '../logging/index.js'
import type { InterceptorChain, ProduceContext, ConsumeContext } from '../interceptor/index.js'

// Import from split modules
import {
  getPartitionForKey,
  produceToCloud,
  produceManyToCloudPartitioned,
  produceToRemote,
  produceManyToRemotePartitioned,
} from './produce-client.js'
import {
  findFromCloud,
  findFromRemote,
  sqlFromCloud,
  sqlFromRemote,
  executeAggregate,
} from './query-client.js'
import {
  createRemoteConsumeIterator,
} from './consume-client.js'
import {
  MAX_SSE_MESSAGE_SIZE as _MAX_SSE_MESSAGE_SIZE,
  parseSSEMessage,
  streamFromSSE,
  streamLocal,
} from './streaming-client.js'

// Re-export for backward compatibility
export { MAX_SSE_MESSAGE_SIZE } from './streaming-client.js'
export type { ConsumeOptions, ConsumeIterator } from './consume-iterator.js'

/**
 * Extended options for KafkaLake client with retry configuration
 */
export interface KafkaLakeClientOptions extends KafkaLakeOptions {
  /** Retry configuration for remote operations */
  retry?: Partial<RetryConfig>
}

/**
 * KafkaLake client class
 *
 * Provides a unified API for both local and cloud modes.
 */
export class KafkaLakeClient {
  private readonly options: Readonly<KafkaLakeClientOptions>
  private local?: LocalKafkaLake
  private readonly retryConfig: Readonly<Partial<RetryConfig>>

  /** Resolved per-operation timeouts (frozen after construction) */
  private readonly timeouts: Readonly<Required<import('../types.js').TimeoutConfig>>

  /** Structured logger (defaults to noopLogger) */
  private readonly logger: Logger

  /** Topic partition counts (cached) */
  private topicPartitionCounts: Map<string, number> = new Map()

  /** Round-robin counter for partitioning without keys */
  private roundRobinCounter: number = 0

  /** Interceptor chain for cross-cutting concerns */
  private readonly interceptors?: InterceptorChain | undefined

  constructor(options: KafkaLakeClientOptions = {}, shouldClearInTests = true) {
    this.options = options
    this.retryConfig = options.retry ?? {}
    this.timeouts = resolveTimeouts(options.timeouts)
    this.logger = options.logger ?? noopLogger
    this.interceptors = options.interceptors

    // Initialize local mode if no cloud bindings or endpoint
    if (!options.bindings && !options.endpoint) {
      // In test mode, clear storage for new clients (unless it's the default singleton)
      this.local = new LocalKafkaLake({
        basePath: options.localPath,
        clearStorageOnInit: shouldClearInTests,
      })
    }
  }

  /**
   * Validate that a topic name is a non-empty string.
   *
   * @param topic - Topic name to validate
   * @throws {ValidationError} If topic name is empty or not a string
   * @private
   */
  private validateTopic(topic: string): void {
    if (!topic || typeof topic !== 'string') {
      throw new ValidationError('Topic name must be a non-empty string')
    }

    if (topic.trim().length === 0) {
      throw new ValidationError('Topic name must not be blank')
    }
  }

  /**
   * Create a retry config with the appropriate timeout for the given operation type.
   *
   * Merges the user-provided base retry config with the per-operation timeout.
   */
  private retryConfigForOperation(operation: keyof import('../types.js').TimeoutConfig): Partial<RetryConfig> {
    return {
      ...this.retryConfig,
      timeoutMs: this.timeouts[operation],
    }
  }

  /**
   * Get the custom fetch function (service binding fetcher) if available
   */
  private get customFetch(): ((input: RequestInfo | URL, init?: RequestInit) => Promise<Response>) | undefined {
    return this.options.serviceFetcher?.fetch.bind(this.options.serviceFetcher)
  }

  /**
   * Create a topic with the specified configuration
   */
  async createTopic(name: string, config: PartitionConfig): Promise<void> {
    this.validateTopic(name)
    const partitions = config.partitions ?? 1

    if (!Number.isInteger(partitions) || partitions < 1) {
      throw new ValidationError('Partition count must be a positive integer (>= 1)')
    }

    // Store partition count locally
    this.topicPartitionCounts.set(name, partitions)

    if (this.local) {
      // Local mode: store topic metadata
      // For now, local mode stores partition count in memory
      // Future: persist to metadata file
      return
    }

    if (this.options.bindings) {
      // Cloud mode: Initialize all partition DOs
      for (let i = 0; i < partitions; i++) {
        const partitionKey = `${name}-${i}`
        const partitionId = this.options.bindings.PARTITION.idFromName(partitionKey)
        const partitionStub = this.options.bindings.PARTITION.get(partitionId)

        // Initialize the partition
        await partitionStub.fetch(
          new Request('http://partition/produce', {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              [VERSION_HEADER]: API_VERSION,
            },
            body: JSON.stringify({
              topic: name,
              partition: i,
              messages: [], // Empty batch to initialize
            }),
          })
        )
      }
      return
    }

    if (this.options.endpoint) {
      const endpoint = this.options.endpoint
      const circuitBreaker = getRemoteCircuitBreaker(endpoint)
      const url = `${endpoint}/topics`

      await circuitBreaker.execute(async () => {
        const response = await fetchWithRetry(
          url,
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              [VERSION_HEADER]: API_VERSION,
              ...(this.options.apiKey && { Authorization: `Bearer ${this.options.apiKey}` }),
            },
            body: JSON.stringify({ name, partitions }),
          },
          this.retryConfigForOperation('connect'),
          this.customFetch
        )

        if (!response.ok) {
          const errorMessage = await extractErrorMessage(response)
          throw new PermanentError(`Failed to create topic: ${errorMessage}`, { statusCode: response.status })
        }
      })
      return
    }

    throw new PermanentError('No backend configured for createTopic operation')
  }

  /**
   * Get the partition count for a topic
   */
  async getPartitionCount(topic: string): Promise<number> {
    this.validateTopic(topic)

    // Check local cache first
    const cached = this.topicPartitionCounts.get(topic)
    if (cached !== undefined) {
      return cached
    }

    if (this.local) {
      // Local mode defaults to 1 partition if not explicitly configured
      return 1
    }

    if (this.options.bindings) {
      // Cloud mode: check if partition 0 exists and query metadata
      // For now, return 1 as default; topics should be created with createTopic
      return 1
    }

    if (this.options.endpoint) {
      const endpoint = this.options.endpoint
      const circuitBreaker = getRemoteCircuitBreaker(endpoint)
      const encodedTopic = encodeTopicForUrl(topic)
      const url = `${endpoint}/topics/${encodedTopic}/metadata`

      try {
        return await circuitBreaker.execute(async () => {
          const response = await fetchWithRetry(
            url,
            {
              headers: {
                [VERSION_HEADER]: API_VERSION,
                ...(this.options.apiKey && { Authorization: `Bearer ${this.options.apiKey}` }),
              },
            },
            this.retryConfigForOperation('connect'),
            this.customFetch
          )

          const metadata = await response.json() as TopicMetadata
          this.topicPartitionCounts.set(topic, metadata.partitionCount)
          return metadata.partitionCount
        })
      } catch {
        // Topic doesn't exist yet, assume 1 partition
        return 1
      }
    }

    return 1
  }

  /**
   * Scale the partition count for a topic.
   *
   * **IMPORTANT:** Partitions can only be increased, never decreased.
   * Reducing partition count would orphan data in the removed partitions.
   *
   * @param topic - Topic name to scale
   * @param newPartitionCount - New partition count (must be greater than current)
   * @throws {Error} If newPartitionCount is less than or equal to current partition count
   *
   * @example
   * ```typescript
   * // Current topic has 4 partitions
   * await client.scalePartitions('events', 8) // OK - scaling up
   * await client.scalePartitions('events', 4) // Error - cannot reduce
   * await client.scalePartitions('events', 2) // Error - cannot reduce
   * ```
   */
  async scalePartitions(topic: string, newPartitionCount: number): Promise<void> {
    this.validateTopic(topic)

    if (!Number.isInteger(newPartitionCount) || newPartitionCount < 1) {
      throw new ValidationError('Partition count must be a positive integer (>= 1)')
    }

    const currentPartitionCount = await this.getPartitionCount(topic)

    if (newPartitionCount <= currentPartitionCount) {
      throw new ValidationError(
        `Cannot reduce partition count from ${currentPartitionCount} to ${newPartitionCount}. ` +
        `Reducing partitions would orphan data. Only increasing partition count is allowed.`
      )
    }

    // Update local cache
    this.topicPartitionCounts.set(topic, newPartitionCount)

    if (this.local) {
      // Local mode: only update in-memory partition count
      // Future: persist to metadata file
      return
    }

    if (this.options.bindings) {
      // Cloud mode: Initialize new partition DOs
      for (let i = currentPartitionCount; i < newPartitionCount; i++) {
        const partitionKey = `${topic}-${i}`
        const partitionId = this.options.bindings.PARTITION.idFromName(partitionKey)
        const partitionStub = this.options.bindings.PARTITION.get(partitionId)

        // Initialize the new partition
        await partitionStub.fetch(
          new Request('http://partition/produce', {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              [VERSION_HEADER]: API_VERSION,
            },
            body: JSON.stringify({
              topic,
              partition: i,
              messages: [], // Empty batch to initialize
            }),
          })
        )
      }
      return
    }

    if (this.options.endpoint) {
      const endpoint = this.options.endpoint
      const circuitBreaker = getRemoteCircuitBreaker(endpoint)
      const encodedTopic = encodeTopicForUrl(topic)
      const url = `${endpoint}/topics/${encodedTopic}/partitions`

      await circuitBreaker.execute(async () => {
        const response = await fetchWithRetry(
          url,
          {
            method: 'PUT',
            headers: {
              'Content-Type': 'application/json',
              [VERSION_HEADER]: API_VERSION,
              ...(this.options.apiKey && { Authorization: `Bearer ${this.options.apiKey}` }),
            },
            body: JSON.stringify({ partitions: newPartitionCount }),
          },
          this.retryConfigForOperation('connect'),
          this.customFetch
        )

        if (!response.ok) {
          const errorMessage = await extractErrorMessage(response)
          throw new PermanentError(`Failed to scale partitions: ${errorMessage}`, { statusCode: response.status })
        }
      })
      return
    }

    throw new PermanentError('No backend configured for scalePartitions operation')
  }

  /**
   * Get partition for a message based on key.
   *
   * Uses the configured partitioner if provided, otherwise falls back
   * to default hash-based partitioning with round-robin for keyless messages.
   */
  private async getPartition(topic: string, key: string | undefined): Promise<number> {
    const partitionCount = await this.getPartitionCount(topic)

    // Use custom partitioner if configured
    if (this.options.partitioner) {
      const partition = this.options.partitioner.partition(key, partitionCount)
      // -1 means fall back to round-robin
      if (partition === -1) {
        const rrPartition = this.roundRobinCounter % Math.max(partitionCount, 1)
        this.roundRobinCounter++
        return rrPartition
      }
      return partition
    }

    // Default partitioning: hash for keyed, round-robin for keyless
    const partition = getPartitionForKey(key, partitionCount, this.roundRobinCounter)

    // Increment round-robin counter for next keyless message
    if (!key) {
      this.roundRobinCounter++
    }

    return partition
  }

  /**
   * Get a typed topic handle for fluent API
   */
  topic<T = unknown>(name: string): Topic<T> {
    this.validateTopic(name)
    const client = this

    return {
      name,

      async produce(value: T, key?: string) {
        return client.produce(name, value, key)
      },

      async produceMany(messages: ProduceMessage<T>[]) {
        return client.produceMany(name, messages)
      },

      async *find(filter?: QueryFilter, options?: FindOptions) {
        yield* client.find<T>(name, filter, options)
      },

      async findOne(filter?: QueryFilter) {
        return client.findOne<T>(name, filter)
      },

      async count(filter?: QueryFilter) {
        return client.count(name, filter)
      },

      consume(config?: ConsumeOptions) {
        return client.consumeStream<T>(name, config)
      },

      async *tail(options?: { follow?: boolean }) {
        yield* client.tail<T>(name, options)
      },

      async *stream(options?: StreamOptions) {
        yield* client.stream<T>(name, options)
      },
    }
  }

  // ==========================================================================
  // PRODUCE METHODS
  // ==========================================================================

  /**
   * Produce a single message to a topic.
   *
   * Sends a message to the specified topic with optional key-based partitioning.
   * The message is automatically serialized and assigned an offset and timestamp.
   *
   * **Partitioning Behavior:**
   * - With key: Routes to a consistent partition based on key hash (same key = same partition)
   * - Without key: Uses round-robin distribution across partitions for load balancing
   *
   * **Deployment Modes:**
   * - Local mode: Writes to parquet file in `.kafkalake/` directory
   * - Cloud mode: Routes to Cloudflare Durable Object partition
   * - Remote mode: Sends HTTP POST to KafkaLake API endpoint
   *
   * @typeParam T - The type of the message payload
   * @param topic - Target topic name (will be auto-created if it doesn't exist)
   * @param value - Message payload (any serializable value)
   * @param key - Optional message key for consistent partition routing
   * @returns Promise resolving to the offset and partition of the produced message
   * @throws {ValidationError} If topic name is invalid
   * @throws {ProducerError} If the produce operation fails
   *
   * @example Basic produce
   * ```typescript
   * const { offset, partition } = await client.produce('events', { action: 'click' })
   * console.log(`Message produced at offset ${offset} in partition ${partition}`)
   * ```
   *
   * @example Produce with key for consistent routing
   * ```typescript
   * // All messages for user-123 go to the same partition
   * await client.produce('user-events', { action: 'login' }, 'user-123')
   * await client.produce('user-events', { action: 'view' }, 'user-123')
   * ```
   */
  async produce<T>(
    topic: string,
    value: T,
    key?: string
  ): Promise<{ offset: bigint; partition: number }> {
    this.validateTopic(topic)

    if (value === undefined) {
      throw new ValidationError('Message value must not be undefined')
    }

    // Run produce interceptors (beforeProduce)
    let produceCtx: ProduceContext<T> | undefined
    if (this.interceptors?.hasProduceInterceptors) {
      produceCtx = {
        topic,
        value,
        key,
        metadata: {},
      }
      produceCtx = await this.interceptors.executeBeforeProduce(produceCtx)
      // Use possibly-modified values from interceptor chain
      topic = produceCtx.topic
      value = produceCtx.value
      key = produceCtx.key
    }

    // Determine partition based on key
    const partition = await this.getPartition(topic, key)

    let result: { offset: bigint; partition: number }

    try {
      // Route to appropriate backend
      if (this.local) {
        result = await this.local.produce(topic, value, key)
      } else if (this.options.bindings) {
        result = await produceToCloud(this.options.bindings, topic, value, key, partition)
      } else if (this.options.endpoint) {
        result = await produceToRemote(
          this.options.endpoint,
          this.options.apiKey,
          this.retryConfigForOperation('produce'),
          topic,
          value,
          key,
          partition,
          this.customFetch
        )
      } else {
        throw new PermanentError('No backend configured for produce operation')
      }
    } catch (error) {
      // Run error interceptors
      if (produceCtx && this.interceptors?.hasProduceInterceptors) {
        await this.interceptors.executeOnProduceError(produceCtx, error)
      }
      throw error
    }

    // Run produce interceptors (afterProduce)
    if (produceCtx && this.interceptors?.hasProduceInterceptors) {
      await this.interceptors.executeAfterProduce(produceCtx, result)
    }

    return result
  }

  /**
   * Produce multiple messages to a topic in a single batch.
   *
   * Efficiently sends multiple messages, grouping them by partition and
   * executing partition batches in parallel. This is more efficient than
   * calling `produce()` multiple times for high-throughput scenarios.
   *
   * **Partitioning Behavior:**
   * - Messages with keys are routed to consistent partitions
   * - Messages without keys use round-robin distribution
   * - Messages are grouped by partition and sent in parallel batches
   *
   * **Header Validation:**
   * - All header values must be strings
   * - Non-string header values will throw a ValidationError
   *
   * @typeParam T - The type of the message payloads
   * @param topic - Target topic name
   * @param messages - Array of messages to produce
   * @returns Promise resolving to array of batch results (one per partition)
   * @throws {ValidationError} If topic name is invalid or headers contain non-string values
   * @throws {ProducerError} If any batch produce operation fails
   *
   * @example Basic batch produce
   * ```typescript
   * const messages = [
   *   { value: { event: 'click', target: 'button-1' } },
   *   { value: { event: 'view', target: 'page-home' } },
   *   { value: { event: 'click', target: 'button-2' } },
   * ]
   * const results = await client.produceMany('analytics', messages)
   * // results[0].offsets contains offsets for partition 0, etc.
   * ```
   *
   * @example Batch produce with keys and headers
   * ```typescript
   * const messages = [
   *   { key: 'user-1', value: { action: 'login' }, headers: { 'x-trace-id': 'abc' } },
   *   { key: 'user-2', value: { action: 'signup' }, headers: { 'x-trace-id': 'def' } },
   *   { key: 'user-1', value: { action: 'view' }, headers: { 'x-trace-id': 'ghi' } },
   * ]
   * const results = await client.produceMany('user-events', messages)
   * ```
   */
  async produceMany<T>(
    topic: string,
    messages: ProduceMessage<T>[]
  ): Promise<{ offsets: bigint[]; partition: number }[]> {
    this.validateTopic(topic)

    if (!Array.isArray(messages)) {
      throw new ValidationError('Messages must be an array')
    }

    for (let i = 0; i < messages.length; i++) {
      const msg = messages[i]
      if (msg === null || msg === undefined) {
        throw new ValidationError(`Message at index ${i} must not be null or undefined`)
      }
      if (msg.value === undefined) {
        throw new ValidationError(`Message value at index ${i} must not be undefined`)
      }
    }

    // Validate headers - all values must be strings
    this.validateMessageHeaders(messages)

    // Group messages by partition for efficient batching
    const partitionedMessages = await this.groupMessagesByPartition(topic, messages)

    // Route to appropriate backend
    if (this.local) {
      const result = await this.local.produceManyWithKeys(topic, messages)
      return [result]
    }

    if (this.options.bindings) {
      return produceManyToCloudPartitioned(this.options.bindings, topic, partitionedMessages)
    }

    if (this.options.endpoint) {
      return produceManyToRemotePartitioned(
        this.options.endpoint,
        this.options.apiKey,
        this.retryConfigForOperation('produce'),
        topic,
        partitionedMessages,
        this.customFetch
      )
    }

    throw new PermanentError('No backend configured for produce operation')
  }

  /**
   * Validate that all message headers contain only string values.
   *
   * @param messages - Messages to validate
   * @throws {ValidationError} If any header value is not a string
   * @private
   */
  private validateMessageHeaders<T>(messages: ProduceMessage<T>[]): void {
    for (const msg of messages) {
      if (msg.headers) {
        for (const [headerKey, headerValue] of Object.entries(msg.headers)) {
          if (typeof headerValue !== 'string') {
            throw new PermanentError(
              `Header "${headerKey}" must be a string, got ${typeof headerValue}`
            )
          }
        }
      }
    }
  }

  /**
   * Group messages by their target partition.
   *
   * Uses key-based hashing for messages with keys, and round-robin
   * for messages without keys.
   *
   * @param topic - Topic to get partition count for
   * @param messages - Messages to group
   * @returns Map of partition number to indexed messages
   * @private
   */
  private async groupMessagesByPartition<T>(
    topic: string,
    messages: ProduceMessage<T>[]
  ): Promise<Map<number, { index: number; msg: ProduceMessage<T> }[]>> {
    const partitionCount = await this.getPartitionCount(topic)
    const partitionedMessages = new Map<number, { index: number; msg: ProduceMessage<T> }[]>()

    for (let i = 0; i < messages.length; i++) {
      const msg = messages[i]!
      let partition: number

      if (this.options.partitioner) {
        // Use custom partitioner
        partition = this.options.partitioner.partition(msg.key, partitionCount)
        // -1 means fall back to round-robin
        if (partition === -1) {
          partition = this.roundRobinCounter % Math.max(partitionCount, 1)
          this.roundRobinCounter++
        }
      } else {
        // Default: hash for keyed, round-robin for keyless
        const keyStr = this.normalizeKeyToString(msg.key)
        partition = getPartitionForKey(keyStr, partitionCount, this.roundRobinCounter)

        // Increment round-robin counter for keyless messages
        if (!keyStr) {
          this.roundRobinCounter++
        }
      }

      // Add to partition group
      if (!partitionedMessages.has(partition)) {
        partitionedMessages.set(partition, [])
      }
      const partitionGroup = partitionedMessages.get(partition)
      if (partitionGroup) {
        partitionGroup.push({ index: i, msg })
      }
    }

    return partitionedMessages
  }

  /**
   * Normalize a message key to a string for partition calculation.
   *
   * @param key - Key in various formats (string, number, Uint8Array, or undefined)
   * @returns String representation of the key, or undefined if no key
   * @private
   */
  private normalizeKeyToString(key: string | number | Uint8Array | undefined): string | undefined {
    if (key === undefined) {
      return undefined
    }
    if (typeof key === 'string') {
      return key
    }
    if (key instanceof Uint8Array) {
      return new TextDecoder().decode(key)
    }
    return String(key)
  }

  // ==========================================================================
  // QUERY METHODS
  // ==========================================================================

  /**
   * Find messages matching a filter (MongoDB-style query)
   */
  async *find<T>(
    topic: string,
    filter?: QueryFilter,
    options?: FindOptions
  ): AsyncIterable<KafkaLakeMessage<T>> {
    this.validateTopic(topic)

    // Validate filter semantics before executing
    if (filter) {
      validateQueryFilter(filter)
    }

    if (this.local) {
      yield* this.local.find<T>(topic, filter, options)
      return
    }

    if (this.options.bindings) {
      yield* findFromCloud<T>(
        this.options.bindings,
        topic,
        () => this.getPartitionCount(topic),
        filter,
        options
      )
      return
    }

    if (this.options.endpoint) {
      yield* findFromRemote<T>(
        this.options.endpoint,
        this.options.apiKey,
        this.retryConfigForOperation('query'),
        topic,
        filter,
        options,
        this.customFetch
      )
      return
    }

    throw new PermanentError('No backend configured for find operation')
  }

  /**
   * Find a single message
   */
  async findOne<T>(
    topic: string,
    filter?: QueryFilter
  ): Promise<KafkaLakeMessage<T> | null> {
    this.validateTopic(topic)

    if (this.local) {
      return await this.local.findOne<T>(topic, filter)
    }

    for await (const msg of this.find<T>(topic, filter, { limit: 1 })) {
      return msg
    }
    return null
  }

  /**
   * Count messages matching filter.
   *
   * Note: This method counts messages by iterating through them in a memory-efficient
   * streaming fashion. For very large datasets, consider using sql() with COUNT(*)
   * aggregation for better performance.
   *
   * Unlike find(), count() explicitly requests a high limit since it needs to
   * iterate through all matching messages. Memory usage is still bounded by
   * page size (100 messages) since find() uses streaming pagination.
   */
  async count(topic: string, filter?: QueryFilter): Promise<number> {
    this.validateTopic(topic)

    if (this.local) {
      return await this.local.count(topic, filter)
    }

    // For cloud/remote, iterate through messages in a streaming fashion
    // We use find() with an explicit high limit since count() needs all messages
    // Memory usage is bounded by page size (100), not total count
    let count = 0
    for await (const _msg of this.find(topic, filter, { limit: Number.MAX_SAFE_INTEGER })) {
      count++
    }
    return count
  }

  /**
   * Compact a topic by keeping only the latest value per key.
   *
   * This implements Kafka-style log compaction:
   * - Messages with null keys are kept as-is (cannot be compacted)
   * - For messages with keys, only the latest value for each key is retained
   * - Tombstones (null values) can optionally be removed after a retention period
   *
   * @param topic - Topic name to compact
   * @param options - Optional compaction options
   * @returns Compaction statistics
   *
   * @example Basic compaction
   * ```typescript
   * const result = await kafka.compact('user-profiles')
   * console.log(`Removed ${result.messagesRemoved} duplicate messages`)
   * console.log(`Space reclaimed: ${result.spaceReclaimed} bytes`)
   * ```
   *
   * @example With tombstone cleanup
   * ```typescript
   * // Remove tombstones older than 24 hours
   * const result = await kafka.compact('user-profiles', {
   *   deleteRetentionMs: 24 * 60 * 60 * 1000
   * })
   * ```
   */
  async compact(topic: string, options?: {
    /** Remove tombstones (null values) older than this time in ms */
    deleteRetentionMs?: number
  }): Promise<import('../types.js').CompactionResult> {
    this.validateTopic(topic)

    if (this.local) {
      return await this.local.compact(topic, options)
    }

    // Cloud mode with DO bindings
    if (this.options.bindings) {
      // Get partition 0 for single-partition compaction
      // Multi-partition compaction would need to compact each partition
      const partitionKey = `${topic}-0`
      const partitionId = this.options.bindings.PARTITION.idFromName(partitionKey)
      const partitionStub = this.options.bindings.PARTITION.get(partitionId)

      const response = await partitionStub.fetch(
        new Request('http://partition/compact', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: options ? JSON.stringify(options) : '{}',
        })
      )

      if (!response.ok) {
        const errorMessage = await extractErrorMessage(response)
        throw new PermanentError(`Failed to compact topic: ${errorMessage}`, { statusCode: response.status })
      }

      return await response.json() as import('../types.js').CompactionResult
    }

    // Remote mode with HTTP endpoint
    if (this.options.endpoint) {
      const endpoint = this.options.endpoint
      const circuitBreaker = getRemoteCircuitBreaker(endpoint)
      const encodedTopic = encodeTopicForUrl(topic)
      const url = `${endpoint}/topics/${encodedTopic}/compact`

      return await circuitBreaker.execute(async () => {
        const response = await fetchWithRetry(
          url,
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              [VERSION_HEADER]: API_VERSION,
              ...(this.options.apiKey && { Authorization: `Bearer ${this.options.apiKey}` }),
            },
            body: options ? JSON.stringify(options) : '{}',
          },
          this.retryConfigForOperation('flush'),
          this.customFetch
        )

        if (!response.ok) {
          const errorMessage = await extractErrorMessage(response)
          throw new PermanentError(`Failed to compact topic: ${errorMessage}`, { statusCode: response.status })
        }

        return await response.json() as import('../types.js').CompactionResult
      })
    }

    throw new PermanentError('No backend configured for compact operation')
  }

  /**
   * Execute SQL query against topics
   */
  async sql<T = unknown>(query: string): Promise<T[]> {
    if (!query || typeof query !== 'string') {
      throw new ValidationError('SQL query must be a non-empty string')
    }

    if (this.local) {
      return await this.local.sql<T>(query)
    }

    // Cloud mode with DO bindings
    if (this.options.bindings) {
      return await sqlFromCloud<T>(this.options.bindings, query)
    }

    // Remote mode with HTTP endpoint with circuit breaker
    if (this.options.endpoint) {
      return await sqlFromRemote<T>(
        this.options.endpoint,
        this.options.apiKey,
        this.retryConfigForOperation('query'),
        query,
        this.customFetch
      )
    }

    throw new PermanentError('No backend configured for SQL queries')
  }

  /**
   * Execute an aggregation pipeline on a topic
   *
   * Supports MongoDB-style aggregation stages:
   * - $match: Filter documents
   * - $group: Group by field(s) with accumulators ($sum, $avg, $min, $max, $count, $first, $last, $push)
   * - $sort: Sort results
   * - $limit: Limit results
   * - $skip: Skip results
   * - $project: Include/exclude/transform fields
   * - $unwind: Deconstruct array field
   * - $count: Count documents
   *
   * @example
   * ```typescript
   * const results = await kafka.aggregate('events', [
   *   { $match: { type: 'purchase' } },
   *   { $group: { _id: '$userId', total: { $sum: '$amount' }, count: { $count: {} } } },
   *   { $sort: { total: -1 } },
   *   { $limit: 10 }
   * ])
   * ```
   */
  async aggregate<T = AggregateResult>(
    topic: string,
    pipeline: AggregatePipelineStage[]
  ): Promise<T[]> {
    this.validateTopic(topic)

    if (!Array.isArray(pipeline)) {
      throw new ValidationError('Aggregation pipeline must be an array')
    }

    if (pipeline.length === 0) {
      throw new ValidationError('Aggregation pipeline must not be empty')
    }

    // Validate pipeline semantics before executing
    validatePipeline(pipeline)

    return executeAggregate<T>(
      topic,
      pipeline,
      (t, f) => this.find(t, f)
    )
  }

  // ==========================================================================
  // CONSUME METHODS
  // ==========================================================================

  /**
   * Create a consumer for the given configuration
   *
   * In cloud mode (with bindings), the consumer will coordinate with
   * ConsumerGroupDO for group management and PartitionDO for message fetching.
   */
  consumer(config: ConsumerConfig): Consumer {
    // Pass cloud bindings if available
    const env: ConsumerEnv | undefined = this.options.bindings
      ? {
          PARTITION: this.options.bindings.PARTITION,
          CONSUMER_GROUP: this.options.bindings.CONSUMER_GROUP,
        }
      : undefined

    const consumer = new Consumer(config, env)

    // Set topic list resolver for pattern-based subscriptions
    consumer.setTopicListResolver(() => this.listTopics())

    return consumer
  }

  /**
   * Create a share group consumer
   */
  shareGroup<T = unknown>(config: ShareGroupConfig): ShareGroup<T> {
    return new ShareGroup<T>(config)
  }

  /**
   * Consume messages as an async stream
   */
  consumeStream<T>(
    topic: string,
    config?: ConsumeOptions
  ): ConsumeIterator<T> {
    this.validateTopic(topic)

    if (this.local) {
      return this.local.consumeIterator<T>(topic, config ?? {})
    }

    // For remote/cloud mode, create an iterator that fetches from the endpoint
    if (this.options.endpoint) {
      return createRemoteConsumeIterator<T>(
        topic,
        config ?? {},
        this.options.endpoint,
        this.options.apiKey,
        this.retryConfigForOperation('consume'),
        this.logger,
      )
    }

    throw new ConsumerError('No backend configured for consumption')
  }

  // ==========================================================================
  // STREAMING METHODS
  // ==========================================================================

  /**
   * Tail a topic (like tail -f)
   *
   * When follow mode is enabled and a remote endpoint is available,
   * this will use SSE streaming for efficient real-time delivery.
   */
  async *tail<T>(
    topic: string,
    options?: { follow?: boolean }
  ): AsyncIterable<KafkaLakeMessage<T>> {
    this.validateTopic(topic)

    const follow = options?.follow ?? false

    // First, yield existing messages
    let lastOffset = 0n
    for await (const msg of this.find<T>(topic)) {
      yield msg
      lastOffset = msg._offset
    }

    // If follow mode, use SSE streaming when available
    if (follow) {
      // For remote endpoints, use SSE for real-time streaming
      if (this.options.endpoint) {
        // Stream new messages via SSE starting from the last seen offset
        yield* streamFromSSE<T>(
          this.options.endpoint,
          this.options.apiKey,
          topic,
          lastOffset + 1n
        )
        return
      }

      // For local/cloud mode, fall back to polling
      while (true) {
        const filter: QueryFilter = { _offset: { $gt: lastOffset } }
        for await (const msg of this.find<T>(topic, filter)) {
          yield msg
          lastOffset = msg._offset
        }
        await new Promise((resolve) => setTimeout(resolve, 100))
      }
    }
  }

  /**
   * Stream messages in real-time using SSE (Server-Sent Events)
   *
   * This provides efficient real-time message delivery when connected
   * to a remote KafkaLake server that supports SSE streaming.
   * Falls back to polling for local/cloud modes without SSE support.
   */
  async *stream<T>(
    topic: string,
    options?: StreamOptions
  ): AsyncIterable<KafkaLakeMessage<T>> {
    this.validateTopic(topic)

    if (options?.offset !== undefined && options.offset < 0n) {
      throw new ValidationError('Stream offset must be a non-negative bigint')
    }

    const offset = options?.offset ?? 0n
    const filter = options?.filter
    const follow = options?.follow ?? false

    // For remote endpoints, use SSE
    if (this.options.endpoint) {
      // If follow is true and no explicit offset, start from latest
      let startOffset = offset
      if (follow && options?.offset === undefined) {
        // Get high watermark
        const encodedTopic = encodeTopicForUrl(topic)
        const url = `${this.options.endpoint}/topics/${encodedTopic}/metadata`
        try {
          const response = await fetchWithRetry(
            url,
            {
              headers: {
                [VERSION_HEADER]: API_VERSION,
                ...(this.options.apiKey && { Authorization: `Bearer ${this.options.apiKey}` }),
              },
            },
            this.retryConfigForOperation('connect'),
            this.customFetch
          )
          const metadata = (await response.json()) as { highWatermark?: string }
          if (metadata.highWatermark) {
            startOffset = BigInt(metadata.highWatermark)
          }
        } catch {
          // Failed to get metadata, start from 0
        }
      }

      yield* streamFromSSE<T>(
        this.options.endpoint,
        this.options.apiKey,
        topic,
        startOffset,
        filter,
        options
      )
      return
    }

    // For local mode, use polling-based streaming
    if (this.local) {
      yield* streamLocal<T>(
        (t, f, o) => this.find<T>(t, f, o),
        topic,
        offset,
        filter,
        follow
      )
      return
    }

    // For cloud mode with bindings, use polling for now
    // Future: Implement WebSocket connection directly to partition DO
    let currentOffset = offset
    while (true) {
      const combinedFilter: QueryFilter = {
        ...filter,
        _offset: { $gte: currentOffset },
      }
      let hasMessages = false
      for await (const msg of this.find<T>(topic, combinedFilter, { limit: 100 })) {
        yield msg
        currentOffset = msg._offset + 1n
        hasMessages = true
      }
      if (!hasMessages) {
        if (!follow) return // If not following, exit when no messages
        await new Promise((resolve) => setTimeout(resolve, 50))
      }
    }
  }

  // ==========================================================================
  // TOPIC PATTERN METHODS
  // ==========================================================================

  /**
   * List all available topics
   */
  async listTopics(): Promise<string[]> {
    if (this.local) {
      return await this.local.listTopics()
    }

    if (this.options.endpoint) {
      const circuitBreaker = getRemoteCircuitBreaker(this.options.endpoint)
      const url = `${this.options.endpoint}/topics`

      return await circuitBreaker.execute(async () => {
        const response = await fetchWithRetry(
          url,
          {
            headers: {
              [VERSION_HEADER]: API_VERSION,
              ...(this.options.apiKey && { Authorization: `Bearer ${this.options.apiKey}` }),
            },
          },
          this.retryConfigForOperation('connect'),
          this.customFetch
        )

        const data = await response.json() as { topics: string[] }
        return data.topics ?? []
      })
    }

    // Cloud mode with bindings - topics are not directly listable
    // Return from local cache of known topics
    return Array.from(this.topicPartitionCounts.keys())
  }

  /**
   * List topics matching a pattern
   *
   * @param pattern - Topic pattern (e.g., 'events.*', 'logs.**')
   * @returns Array of topic names matching the pattern
   *
   * @example
   * ```typescript
   * const topics = await client.listTopicsByPattern('events.*')
   * // => ['events.click', 'events.purchase', 'events.view']
   * ```
   */
  async listTopicsByPattern(pattern: string): Promise<string[]> {
    const allTopics = await this.listTopics()
    return matchTopicPattern(allTopics, pattern)
  }

  /**
   * Find messages across multiple topics matching a pattern
   *
   * @param pattern - Topic pattern (e.g., 'events.*', 'logs.**')
   * @param filter - Optional MongoDB-style query filter
   * @param options - Optional find options (limit, skip, sort)
   *
   * @example
   * ```typescript
   * for await (const msg of client.findByPattern<EventType>('events.*')) {
   *   console.log(`${msg._topic}: ${msg._value}`)
   * }
   * ```
   */
  async *findByPattern<T>(
    pattern: string,
    filter?: QueryFilter,
    options?: FindOptions
  ): AsyncIterable<PatternMessage<T>> {
    const topics = await this.listTopicsByPattern(pattern)

    // Yield messages from each matching topic
    for (const topic of topics) {
      for await (const msg of this.find<T>(topic, filter, options)) {
        yield {
          ...msg,
          _topic: topic,
        }
      }
    }
  }

  /**
   * Subscribe to topics matching a pattern
   *
   * Returns a subscription handle that allows consuming messages from
   * all topics matching the pattern.
   *
   * @param pattern - Topic pattern (e.g., 'events.*', 'logs.**')
   * @returns Pattern subscription handle
   *
   * @example
   * ```typescript
   * const subscription = await client.subscribePattern('workflow.*')
   *
   * for await (const msg of subscription.consume()) {
   *   console.log(`${msg._topic}: ${msg._value}`)
   * }
   * ```
   */
  async subscribePattern<T = unknown>(pattern: string): Promise<PatternSubscription<T>> {
    const client = this
    let matchedTopics = await this.listTopicsByPattern(pattern)

    return {
      pattern,
      topics: matchedTopics,

      async *consume<U = T>(): AsyncIterable<PatternMessage<U>> {
        for (const topic of matchedTopics) {
          for await (const msg of client.find<U>(topic)) {
            yield {
              ...msg,
              _topic: topic,
            }
          }
        }
      },

      async *find<U = T>(filter?: QueryFilter): AsyncIterable<PatternMessage<U>> {
        for (const topic of matchedTopics) {
          for await (const msg of client.find<U>(topic, filter)) {
            yield {
              ...msg,
              _topic: topic,
            }
          }
        }
      },

      async refresh(): Promise<string[]> {
        matchedTopics = await client.listTopicsByPattern(pattern)
        return matchedTopics
      },
    }
  }
}

/**
 * Create a new KafkaLake client
 */
export function createClient(options?: KafkaLakeOptions): KafkaLakeClient {
  return new KafkaLakeClient(options)
}

/**
 * Default client instance for zero-config usage
 */
let defaultClient: KafkaLakeClient | null = null

function getDefaultClient(): KafkaLakeClient {
  if (!defaultClient) {
    defaultClient = new KafkaLakeClient({}, false) // false = don't clear storage for default client
  }
  return defaultClient
}

/**
 * Zero-config exports for simple usage
 */
export const kafka = {
  /**
   * Get a typed topic handle
   */
  topic<T = unknown>(name: string): Topic<T> {
    return getDefaultClient().topic<T>(name)
  },

  /**
   * Produce a message to a topic
   */
  produce<T>(topic: string, value: T, key?: string) {
    return getDefaultClient().produce(topic, value, key)
  },

  /**
   * Find messages in a topic
   */
  find<T>(topic: string, filter?: QueryFilter, options?: FindOptions) {
    return getDefaultClient().find<T>(topic, filter, options)
  },

  /**
   * Find a single message
   */
  findOne<T>(topic: string, filter?: QueryFilter) {
    return getDefaultClient().findOne<T>(topic, filter)
  },

  /**
   * Count messages
   */
  count(topic: string, filter?: QueryFilter) {
    return getDefaultClient().count(topic, filter)
  },

  /**
   * Execute SQL query
   */
  sql<T = unknown>(query: string) {
    return getDefaultClient().sql<T>(query)
  },

  /**
   * Consume messages
   */
  consume<T>(topic: string, config?: ConsumeOptions) {
    return getDefaultClient().consumeStream<T>(topic, config)
  },

  /**
   * Create a consumer
   */
  consumer(config: ConsumerConfig) {
    return getDefaultClient().consumer(config)
  },

  /**
   * Create a share group
   */
  shareGroup<T = unknown>(config: ShareGroupConfig) {
    return getDefaultClient().shareGroup<T>(config)
  },

  /**
   * Create a topic with the specified configuration
   */
  createTopic(name: string, config: PartitionConfig) {
    return getDefaultClient().createTopic(name, config)
  },

  /**
   * Get the partition count for a topic
   */
  getPartitionCount(topic: string) {
    return getDefaultClient().getPartitionCount(topic)
  },

  /**
   * Scale the partition count for a topic
   */
  scalePartitions(topic: string, newPartitionCount: number) {
    return getDefaultClient().scalePartitions(topic, newPartitionCount)
  },

  /**
   * Execute an aggregation pipeline on a topic
   */
  aggregate<T = AggregateResult>(topic: string, pipeline: AggregatePipelineStage[]) {
    return getDefaultClient().aggregate<T>(topic, pipeline)
  },

  /**
   * Stream messages in real-time using SSE (when available)
   */
  stream<T>(topic: string, options?: StreamOptions) {
    return getDefaultClient().stream<T>(topic, options)
  },

  /**
   * List all available topics
   */
  listTopics() {
    return getDefaultClient().listTopics()
  },

  /**
   * List topics matching a pattern
   */
  listTopicsByPattern(pattern: string) {
    return getDefaultClient().listTopicsByPattern(pattern)
  },

  /**
   * Find messages across topics matching a pattern
   */
  findByPattern<T>(pattern: string, filter?: QueryFilter, options?: FindOptions) {
    return getDefaultClient().findByPattern<T>(pattern, filter, options)
  },

  /**
   * Subscribe to topics matching a pattern
   */
  subscribePattern<T = unknown>(pattern: string) {
    return getDefaultClient().subscribePattern<T>(pattern)
  },
}

export default KafkaLakeClient
