/**
 * Idempotent Producer Types for KafkaLake
 *
 * Provides types for Kafka-style idempotent producer with deduplication:
 * - Producer ID (PID) - unique identifier for producer instance
 * - Sequence numbers - monotonically increasing per partition
 * - Server-side deduplication based on PID + sequence
 *
 * @module types/producer-types
 */

/**
 * Options for configuring an idempotent producer.
 *
 * When idempotence is enabled, the producer will:
 * - Generate or use a provided producerId
 * - Track sequence numbers per partition
 * - Include producerId and sequence in produce requests
 * - Handle retries by reusing the same sequence number
 *
 * @example Basic idempotent producer
 * ```typescript
 * const producer = kafka.createIdempotentProducer({
 *   enableIdempotence: true,
 * })
 *
 * // Retries automatically use same sequence
 * await producer.produce('events', { action: 'click' })
 * ```
 *
 * @example With explicit producer ID
 * ```typescript
 * const producer = kafka.createIdempotentProducer({
 *   producerId: 'my-app-instance-1',
 *   enableIdempotence: true,
 * })
 * ```
 */
export interface IdempotentProducerOptions {
  /**
   * Unique identifier for this producer instance.
   *
   * If not provided, will be auto-generated using crypto.randomUUID()
   * when the producer is initialized via initProducerId().
   */
  producerId?: string

  /**
   * Enable idempotent production with exactly-once semantics.
   *
   * When true:
   * - Producer tracks sequence numbers per partition
   * - Server deduplicates based on producerId + partition + sequence
   * - Retries are safe and won't create duplicates
   *
   * @default false
   */
  enableIdempotence?: boolean

  /**
   * Maximum number of in-flight requests per partition.
   *
   * For idempotent producers, this should typically be 1 to maintain
   * strict ordering. Higher values allow better throughput but may
   * result in out-of-order delivery on retry.
   *
   * @default 1
   */
  maxInFlightRequestsPerPartition?: number

  /**
   * Epoch for this producer session.
   *
   * Used to fence out zombie producers. When a producer reconnects
   * with the same producerId but higher epoch, the old producer's
   * in-flight requests are rejected.
   *
   * @default 0
   */
  epoch?: number
}

/**
 * A produce record that includes sequence information for idempotency.
 *
 * Extends the standard ProduceMessage with producerId and sequence number
 * for server-side deduplication.
 *
 * @typeParam T - The type of the message payload
 */
export interface ProduceRecordWithSequence<T = unknown> {
  /** Optional key for partition routing */
  key?: string | number | Uint8Array | undefined
  /** Message payload */
  value: T
  /** Optional headers */
  headers?: Record<string, string> | undefined
  /** Producer ID for deduplication */
  producerId: string
  /** Sequence number within this producer's partition stream */
  sequenceNumber: number
  /** Producer epoch to fence zombies */
  epoch?: number
}

/**
 * Response from initializing a producer ID.
 *
 * Returned by the initProducerId endpoint when a new producer
 * registers with the server or recovers an existing session.
 */
export interface InitProducerIdResponse {
  /** The assigned or recovered producer ID */
  producerId: string
  /** The current epoch for this producer */
  epoch: number
  /** Last known sequence per partition (for recovery) */
  lastSequences?: Record<number, number>
}

/**
 * Sequence tracking state stored in PartitionDO.
 *
 * Maps producerId to the last seen sequence number for deduplication.
 * Stored per-partition since sequences are partition-scoped.
 */
export interface ProducerSequenceState {
  /** The producer's unique ID */
  producerId: string
  /** The producer's current epoch */
  epoch: number
  /** Last acknowledged sequence number */
  lastSequence: number
  /** Timestamp of last activity (for cleanup) */
  lastActivityMs: number
}

/**
 * Error codes for idempotent producer operations.
 */
export enum IdempotentProducerErrorCode {
  /** Sequence number is lower than expected (duplicate) */
  DUPLICATE_SEQUENCE = 'DUPLICATE_SEQUENCE',
  /** Sequence number is higher than expected + 1 (gap/out of order) */
  OUT_OF_ORDER_SEQUENCE = 'OUT_OF_ORDER_SEQUENCE',
  /** Producer epoch is lower than current (zombie producer) */
  FENCED_PRODUCER = 'FENCED_PRODUCER',
  /** Producer ID not found (needs initialization) */
  UNKNOWN_PRODUCER_ID = 'UNKNOWN_PRODUCER_ID',
}

/**
 * Result of a deduplication check.
 */
export interface DeduplicationResult {
  /** Whether the message should be accepted */
  accepted: boolean
  /** If not accepted, the reason why */
  errorCode?: IdempotentProducerErrorCode
  /** If duplicate, the offset of the original message */
  existingOffset?: bigint
}

/**
 * Batch produce request with idempotency information.
 *
 * Used when producing multiple messages with sequence tracking.
 */
export interface IdempotentBatchProduceRequest<T = unknown> {
  /** Target topic */
  topic: string
  /** Target partition */
  partition: number
  /** Producer ID for deduplication */
  producerId: string
  /** Producer epoch */
  epoch: number
  /** First sequence number in this batch */
  firstSequence: number
  /** Messages to produce (sequences are firstSequence, firstSequence+1, etc.) */
  messages: Array<{
    key?: string | number | Uint8Array | undefined
    value: T
    headers?: Record<string, string> | undefined
  }>
}

/**
 * Configuration for producer sequence cleanup.
 *
 * Old producer states are cleaned up to prevent unbounded memory growth.
 */
export interface ProducerSequenceCleanupConfig {
  /**
   * Maximum age of producer state before cleanup.
   * Producers inactive longer than this are eligible for removal.
   *
   * @default 604800000 (7 days in milliseconds)
   */
  maxIdleMs?: number

  /**
   * Maximum number of producer states to retain per partition.
   * Oldest inactive producers are removed when limit is exceeded.
   *
   * @default 10000
   */
  maxProducersPerPartition?: number
}
