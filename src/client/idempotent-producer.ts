/**
 * Idempotent Producer Client for KafkaLake
 *
 * Provides exactly-once semantics for message production through:
 * - Producer ID assignment via initProducerId
 * - Sequence number tracking per partition
 * - Server-side deduplication
 *
 * @module client/idempotent-producer
 */

import type {
  KafkaLakeOptions,
  ProduceMessage,
  IdempotentProducerOptions,
  InitProducerIdResponse,
} from '../types.js'
import { ProducerError, ValidationError } from '../errors.js'
import { encodeTopicForUrl } from '../validation.js'
import {
  fetchWithRetry,
  extractErrorMessage,
  getPartitionCircuitBreaker,
  getRemoteCircuitBreaker,
  type RetryConfig,
  type FetchFunction,
} from '../utils/retry.js'
import {
  VERSION_HEADER,
  API_VERSION,
} from '../api/index.js'
import { getPartitionForKey } from './produce-client.js'

/**
 * Idempotent producer client that tracks sequence numbers per partition
 * and provides exactly-once delivery semantics.
 *
 * @example Basic usage
 * ```typescript
 * const producer = new IdempotentProducer({
 *   endpoint: 'https://api.kafkalake.dev',
 *   apiKey: 'sk_live_xxx',
 * })
 *
 * // Initialize the producer (gets producer ID)
 * await producer.init()
 *
 * // Produce messages with automatic deduplication
 * const { offset } = await producer.produce('events', { action: 'click' }, 'user-123')
 *
 * // Retries automatically use the same sequence number
 * // so duplicates are deduplicated server-side
 * ```
 *
 * @example With explicit producer ID
 * ```typescript
 * const producer = new IdempotentProducer({
 *   endpoint: 'https://api.kafkalake.dev',
 *   producerId: 'my-service-instance-1',
 * })
 *
 * await producer.init()
 * await producer.produce('events', { data: 'value' })
 * ```
 */
export class IdempotentProducer {
  private readonly options: KafkaLakeOptions
  private readonly idempotentOptions: IdempotentProducerOptions
  private readonly retryConfig: Partial<RetryConfig>
  private readonly customFetch?: FetchFunction

  /** Producer ID assigned by server or provided in options */
  private producerId: string | null = null

  /** Current epoch for this producer */
  private epoch: number = 0

  /** Sequence counters per partition */
  private readonly sequenceCounters: Map<string, number> = new Map()

  /** Partition counts per topic (cached) */
  private readonly topicPartitionCounts: Map<string, number> = new Map()

  /** Round-robin counter for keyless messages */
  private roundRobinCounter: number = 0

  /** Whether the producer has been initialized */
  private initialized: boolean = false

  constructor(
    options: KafkaLakeOptions,
    idempotentOptions: IdempotentProducerOptions = {},
    retryConfig: Partial<RetryConfig> = {}
  ) {
    this.options = options
    this.idempotentOptions = idempotentOptions
    this.retryConfig = retryConfig

    // Extract custom fetch if using service bindings
    const serviceFetcher = options.serviceFetcher
    if (serviceFetcher) {
      this.customFetch = serviceFetcher.fetch.bind(serviceFetcher)
    }
  }

  /**
   * Initialize the producer by obtaining a producer ID from the server.
   *
   * Must be called before producing messages. Can be called again to
   * bump the epoch (useful for recovery after failures).
   *
   * @returns The assigned producer ID and epoch
   */
  async init(): Promise<InitProducerIdResponse> {
    if (this.options.bindings) {
      return this.initCloud()
    }

    if (this.options.endpoint) {
      return this.initRemote()
    }

    throw new ProducerError('No backend configured for idempotent producer')
  }

  /**
   * Initialize producer with cloud bindings (Durable Objects).
   */
  private async initCloud(): Promise<InitProducerIdResponse> {
    const bindings = this.options.bindings
    if (!bindings) {
      throw new ProducerError('Cloud bindings not available')
    }

    // We need to pick a partition to initialize the producer ID
    // Use partition 0 as the coordinator partition
    const partitionKey = `_producer_registry-0`
    const partitionId = bindings.PARTITION.idFromName(partitionKey)
    const partitionStub = bindings.PARTITION.get(partitionId)

    const response = await partitionStub.fetch(
      new Request('http://partition/init-producer-id', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          [VERSION_HEADER]: API_VERSION,
        },
        body: JSON.stringify({
          producerId: this.idempotentOptions.producerId,
          expectedEpoch: this.idempotentOptions.epoch,
        }),
      })
    )

    if (!response.ok) {
      const errorMessage = await extractErrorMessage(response)
      throw new ProducerError(`Failed to initialize producer ID: ${errorMessage}`)
    }

    const result = await response.json() as InitProducerIdResponse
    this.producerId = result.producerId
    this.epoch = result.epoch
    this.initialized = true

    // Initialize sequence counters from server state if recovering
    if (result.lastSequences) {
      for (const [partition, sequence] of Object.entries(result.lastSequences)) {
        this.sequenceCounters.set(partition, sequence as number)
      }
    }

    return result
  }

  /**
   * Initialize producer with remote HTTP endpoint.
   */
  private async initRemote(): Promise<InitProducerIdResponse> {
    const endpoint = this.options.endpoint
    if (!endpoint) {
      throw new ProducerError('Remote endpoint not configured')
    }

    const circuitBreaker = getRemoteCircuitBreaker(endpoint)
    const url = `${endpoint}/init-producer-id`

    return circuitBreaker.execute(async () => {
      const response = await fetchWithRetry(
        url,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
            ...(this.options.apiKey && { Authorization: `Bearer ${this.options.apiKey}` }),
          },
          body: JSON.stringify({
            producerId: this.idempotentOptions.producerId,
            expectedEpoch: this.idempotentOptions.epoch,
          }),
        },
        this.retryConfig,
        this.customFetch
      )

      if (!response.ok) {
        const errorMessage = await extractErrorMessage(response)
        throw new ProducerError(`Failed to initialize producer ID: ${errorMessage}`)
      }

      const result = await response.json() as InitProducerIdResponse
      this.producerId = result.producerId
      this.epoch = result.epoch
      this.initialized = true

      // Initialize sequence counters from server state if recovering
      if (result.lastSequences) {
        for (const [partition, sequence] of Object.entries(result.lastSequences)) {
          this.sequenceCounters.set(partition, sequence as number)
        }
      }

      return result
    })
  }

  /**
   * Get or increment the sequence number for a partition.
   */
  private getNextSequence(topic: string, partition: number): number {
    const key = `${topic}:${partition}`
    const current = this.sequenceCounters.get(key) ?? -1
    const next = current + 1
    this.sequenceCounters.set(key, next)
    return next
  }

  /**
   * Get partition count for a topic (cached).
   */
  private async getPartitionCount(topic: string): Promise<number> {
    const cached = this.topicPartitionCounts.get(topic)
    if (cached !== undefined) {
      return cached
    }

    // Default to 1 partition if we can't determine
    // In production, this should query the server
    return 1
  }

  /**
   * Produce a single message with idempotency guarantees.
   *
   * @param topic - Target topic name
   * @param value - Message payload
   * @param key - Optional message key for consistent partitioning
   * @returns The offset and partition of the produced message
   */
  async produce<T>(
    topic: string,
    value: T,
    key?: string
  ): Promise<{ offset: bigint; partition: number }> {
    if (!this.initialized || !this.producerId) {
      throw new ProducerError('Producer not initialized. Call init() first.')
    }

    // Determine partition
    const partitionCount = await this.getPartitionCount(topic)
    let partition: number

    if (key) {
      partition = getPartitionForKey(key, partitionCount, this.roundRobinCounter)
    } else {
      partition = this.roundRobinCounter % Math.max(partitionCount, 1)
      this.roundRobinCounter++
    }

    // Get next sequence number
    const sequence = this.getNextSequence(topic, partition)

    // Route to appropriate backend
    if (this.options.bindings) {
      return this.produceToCloud(topic, partition, sequence, [{ key, value }])
    }

    if (this.options.endpoint) {
      return this.produceToRemote(topic, partition, sequence, [{ key, value }])
    }

    throw new ProducerError('No backend configured for idempotent produce')
  }

  /**
   * Produce multiple messages with idempotency guarantees.
   *
   * All messages are sent to the same partition (determined by the first message's key).
   *
   * @param topic - Target topic name
   * @param messages - Array of messages to produce
   * @returns Array of offsets and partition info
   */
  async produceMany<T>(
    topic: string,
    messages: ProduceMessage<T>[]
  ): Promise<{ offsets: bigint[]; partition: number; duplicateCount: number }> {
    if (!this.initialized || !this.producerId) {
      throw new ProducerError('Producer not initialized. Call init() first.')
    }

    if (messages.length === 0) {
      return { offsets: [], partition: 0, duplicateCount: 0 }
    }

    // Determine partition (use first message's key)
    const partitionCount = await this.getPartitionCount(topic)
    const firstKey = messages[0]?.key
    const keyStr = typeof firstKey === 'string' ? firstKey : undefined
    let partition: number

    if (keyStr) {
      partition = getPartitionForKey(keyStr, partitionCount, this.roundRobinCounter)
    } else {
      partition = this.roundRobinCounter % Math.max(partitionCount, 1)
      this.roundRobinCounter++
    }

    // Get first sequence number for this batch
    const firstSequence = this.getNextSequence(topic, partition)

    // Update sequence counter for all messages in batch
    for (let i = 1; i < messages.length; i++) {
      this.getNextSequence(topic, partition)
    }

    // Route to appropriate backend
    if (this.options.bindings) {
      const result = await this.produceToCloudBatch(topic, partition, firstSequence, messages)
      return { ...result, partition }
    }

    if (this.options.endpoint) {
      const result = await this.produceToRemoteBatch(topic, partition, firstSequence, messages)
      return { ...result, partition }
    }

    throw new ProducerError('No backend configured for idempotent produce')
  }

  /**
   * Produce to cloud (Durable Objects) with idempotency.
   */
  private async produceToCloud<T>(
    topic: string,
    partition: number,
    sequence: number,
    messages: ProduceMessage<T>[]
  ): Promise<{ offset: bigint; partition: number }> {
    const bindings = this.options.bindings
    if (!bindings) {
      throw new ProducerError('Cloud bindings not available')
    }

    const partitionKey = `${topic}-${partition}`
    const circuitBreaker = getPartitionCircuitBreaker(partitionKey)

    return circuitBreaker.execute(async () => {
      const partitionId = bindings.PARTITION.idFromName(partitionKey)
      const partitionStub = bindings.PARTITION.get(partitionId)

      const response = await partitionStub.fetch(
        new Request('http://partition/produce-idempotent', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            topic,
            partition,
            producerId: this.producerId,
            epoch: this.epoch,
            firstSequence: sequence,
            messages,
          }),
        })
      )

      if (!response.ok) {
        const errorMessage = await extractErrorMessage(response)
        throw new ProducerError(`Idempotent produce failed: ${errorMessage}`)
      }

      const result = await response.json() as { offsets: string[]; duplicateCount: number }
      const offset = result.offsets[0]
      if (!offset) {
        throw new ProducerError('No offset returned from idempotent produce')
      }

      return {
        offset: BigInt(offset),
        partition,
      }
    })
  }

  /**
   * Produce batch to cloud (Durable Objects) with idempotency.
   */
  private async produceToCloudBatch<T>(
    topic: string,
    partition: number,
    firstSequence: number,
    messages: ProduceMessage<T>[]
  ): Promise<{ offsets: bigint[]; duplicateCount: number }> {
    const bindings = this.options.bindings
    if (!bindings) {
      throw new ProducerError('Cloud bindings not available')
    }

    const partitionKey = `${topic}-${partition}`
    const circuitBreaker = getPartitionCircuitBreaker(partitionKey)

    return circuitBreaker.execute(async () => {
      const partitionId = bindings.PARTITION.idFromName(partitionKey)
      const partitionStub = bindings.PARTITION.get(partitionId)

      const response = await partitionStub.fetch(
        new Request('http://partition/produce-idempotent', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            topic,
            partition,
            producerId: this.producerId,
            epoch: this.epoch,
            firstSequence,
            messages,
          }),
        })
      )

      if (!response.ok) {
        const errorMessage = await extractErrorMessage(response)
        throw new ProducerError(`Idempotent batch produce failed: ${errorMessage}`)
      }

      const result = await response.json() as { offsets: string[]; duplicateCount: number }
      return {
        offsets: result.offsets.map(o => BigInt(o)),
        duplicateCount: result.duplicateCount,
      }
    })
  }

  /**
   * Produce to remote HTTP endpoint with idempotency.
   */
  private async produceToRemote<T>(
    topic: string,
    partition: number,
    sequence: number,
    messages: ProduceMessage<T>[]
  ): Promise<{ offset: bigint; partition: number }> {
    const endpoint = this.options.endpoint
    if (!endpoint) {
      throw new ProducerError('Remote endpoint not configured')
    }

    const circuitBreaker = getRemoteCircuitBreaker(endpoint)
    const encodedTopic = encodeTopicForUrl(topic)
    const url = `${endpoint}/topics/${encodedTopic}/produce-idempotent`

    return circuitBreaker.execute(async () => {
      const response = await fetchWithRetry(
        url,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
            ...(this.options.apiKey && { Authorization: `Bearer ${this.options.apiKey}` }),
          },
          body: JSON.stringify({
            producerId: this.producerId,
            epoch: this.epoch,
            firstSequence: sequence,
            partition,
            messages,
          }),
        },
        this.retryConfig,
        this.customFetch
      )

      if (!response.ok) {
        const errorMessage = await extractErrorMessage(response)
        throw new ProducerError(`Idempotent produce failed: ${errorMessage}`)
      }

      const result = await response.json() as { offsets: string[]; duplicateCount: number }
      const offset = result.offsets[0]
      if (!offset) {
        throw new ProducerError('No offset returned from idempotent produce')
      }

      return {
        offset: BigInt(offset),
        partition,
      }
    })
  }

  /**
   * Produce batch to remote HTTP endpoint with idempotency.
   */
  private async produceToRemoteBatch<T>(
    topic: string,
    partition: number,
    firstSequence: number,
    messages: ProduceMessage<T>[]
  ): Promise<{ offsets: bigint[]; duplicateCount: number }> {
    const endpoint = this.options.endpoint
    if (!endpoint) {
      throw new ProducerError('Remote endpoint not configured')
    }

    const circuitBreaker = getRemoteCircuitBreaker(endpoint)
    const encodedTopic = encodeTopicForUrl(topic)
    const url = `${endpoint}/topics/${encodedTopic}/produce-idempotent`

    return circuitBreaker.execute(async () => {
      const response = await fetchWithRetry(
        url,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
            ...(this.options.apiKey && { Authorization: `Bearer ${this.options.apiKey}` }),
          },
          body: JSON.stringify({
            producerId: this.producerId,
            epoch: this.epoch,
            firstSequence,
            partition,
            messages,
          }),
        },
        this.retryConfig,
        this.customFetch
      )

      if (!response.ok) {
        const errorMessage = await extractErrorMessage(response)
        throw new ProducerError(`Idempotent batch produce failed: ${errorMessage}`)
      }

      const result = await response.json() as { offsets: string[]; duplicateCount: number }
      return {
        offsets: result.offsets.map(o => BigInt(o)),
        duplicateCount: result.duplicateCount,
      }
    })
  }

  /**
   * Get the current producer ID (null if not initialized).
   */
  getProducerId(): string | null {
    return this.producerId
  }

  /**
   * Get the current epoch.
   */
  getEpoch(): number {
    return this.epoch
  }

  /**
   * Check if the producer has been initialized.
   */
  isInitialized(): boolean {
    return this.initialized
  }

  /**
   * Reset the producer state (requires re-initialization).
   */
  reset(): void {
    this.producerId = null
    this.epoch = 0
    this.sequenceCounters.clear()
    this.initialized = false
  }
}

/**
 * Create a new idempotent producer client.
 *
 * @param options - KafkaLake connection options
 * @param idempotentOptions - Idempotent producer configuration
 * @param retryConfig - Retry configuration
 * @returns A new IdempotentProducer instance
 */
export function createIdempotentProducer(
  options: KafkaLakeOptions,
  idempotentOptions?: IdempotentProducerOptions,
  retryConfig?: Partial<RetryConfig>
): IdempotentProducer {
  return new IdempotentProducer(options, idempotentOptions, retryConfig)
}
