/**
 * Offset Tracking in Parquet Metadata
 *
 * Manages Kafka-style offsets stored in parquet file key-value metadata.
 * This module provides:
 * - High water mark storage and retrieval per topic-partition
 * - Consumer group offset tracking and commits
 * - Offset validation (monotonic increase, non-negative)
 * - Persistence to disk with recovery on restart
 * - Thread-safe operations via locking
 *
 * @module offset-tracker
 * @see https://parquet.apache.org/docs/file-format/metadata/
 */

import type { ParquetMetadata } from '@dotdo/deltalake'
import * as fs from 'node:fs/promises'
import * as fsSync from 'node:fs'
import * as path from 'node:path'
import { LockManager } from '../utils/lock-manager.js'
import {
  bigintReplacer,
  bigintReviver,
  offsetToString,
  stringToOffset,
} from '../utils/offset-utils.js'

// ============================================================================
// Types and Interfaces
// ============================================================================

/**
 * Offset metadata stored in parquet file key-value metadata.
 * These values are persisted alongside the parquet data.
 */
export interface OffsetMetadata {
  /** Topic name */
  topic: string
  /** Partition number (0-indexed) */
  partition: number
  /** Highest committed offset (exclusive - next offset to write) */
  highWaterMark: bigint
  /** Lowest available offset (for log compaction) */
  lowWaterMark: bigint
  /** Metadata format version for compatibility */
  version: number
  /** Last update timestamp in milliseconds since epoch */
  updatedAt: number
}

/**
 * Consumer group offset metadata for tracking consumption progress.
 * Stored separately from topic metadata for isolation between groups.
 */
export interface ConsumerOffsetMetadata {
  /** Consumer group identifier */
  groupId: string
  /** Nested map: topic -> partition -> committed offset */
  offsets: Record<string, Record<number, bigint>>
  /** Last update timestamp in milliseconds since epoch */
  updatedAt: number
}

/**
 * Options for storing high water marks with validation control.
 */
export interface StoreOffsetOptions {
  /**
   * Enable strict validation mode.
   * When true, rejects offset gaps (must increment by exactly 1 or batch size).
   * @default false
   */
  strict?: boolean
}

// ============================================================================
// Error Classes
// ============================================================================

/**
 * Error thrown when an offset validation fails.
 */
export class OffsetValidationError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'OffsetValidationError'
  }
}

/**
 * Error thrown when a topic or partition is not found.
 */
export class TopicNotFoundError extends Error {
  constructor(topic: string, partition?: number) {
    const msg = partition !== undefined
      ? `Partition ${partition} not found for topic "${topic}"`
      : `Topic "${topic}" not found`
    super(msg)
    this.name = 'TopicNotFoundError'
  }
}

/**
 * Error thrown when persistence operations fail.
 */
export class PersistenceError extends Error {
  constructor(message: string, cause?: Error) {
    super(message)
    this.name = 'PersistenceError'
    this.cause = cause
  }
}

// ============================================================================
// Constants
// ============================================================================

/** Current metadata format version */
const METADATA_VERSION = 1

/** Metadata key prefix for KafkaLake-specific values */
const METADATA_PREFIX = 'kafkalake'

/** Metadata keys */
const METADATA_KEYS = {
  VERSION: `${METADATA_PREFIX}.version`,
  TOPIC: `${METADATA_PREFIX}.topic`,
  PARTITION: `${METADATA_PREFIX}.partition`,
  HIGH_WATER_MARK: `${METADATA_PREFIX}.high_water_mark`,
  LOW_WATER_MARK: `${METADATA_PREFIX}.low_water_mark`,
  UPDATED_AT: `${METADATA_PREFIX}.updated_at`,
} as const


// ============================================================================
// OffsetTracker Class
// ============================================================================

/**
 * OffsetTracker - Manages Kafka-style offsets in parquet file metadata.
 *
 * This class provides a complete offset management solution for KafkaLake's
 * local mode, handling both producer-side high water marks and consumer-side
 * committed offsets.
 *
 * @example
 * ```typescript
 * const tracker = new OffsetTracker('.kafkalake')
 * await tracker.initialize()
 *
 * // Store high water mark after producing messages
 * await tracker.storeHighWaterMark('events', 0, 100n)
 *
 * // Read current offset
 * const offset = await tracker.readCurrentOffset('events', 0)
 *
 * // Commit consumer offset
 * await tracker.commitConsumerOffset('my-group', 'events', 0, 50n)
 * ```
 */
export class OffsetTracker {
  // -------------------------------------------------------------------------
  // Private Fields
  // -------------------------------------------------------------------------

  /** Base path for metadata storage */
  private readonly basePath: string

  /** In-memory cache of topic-partition metadata (topic -> partition -> metadata) */
  private readonly topicMetadata: Map<string, Map<number, ParquetMetadata>> = new Map()

  /** In-memory cache of consumer group offsets (groupId -> metadata) */
  private readonly consumerOffsets: Map<string, ConsumerOffsetMetadata> = new Map()

  /** Lock manager for thread-safe operations */
  private readonly lockManager = new LockManager()

  /** Flag indicating if there are unsaved changes (used for cleanup tracking) */
  private isDirty = false

  // -------------------------------------------------------------------------
  // Constructor and Initialization
  // -------------------------------------------------------------------------

  /**
   * Creates a new OffsetTracker instance.
   *
   * The tracker will attempt to load existing state from disk synchronously
   * during construction. For async initialization with better error handling,
   * call `initialize()` after construction.
   *
   * @param basePath - Base directory for metadata storage
   *
   * @example
   * ```typescript
   * const tracker = new OffsetTracker('.kafkalake')
   * await tracker.initialize() // Optional: ensures state is loaded
   * ```
   */
  constructor(basePath: string) {
    this.basePath = basePath
    // Load existing state synchronously for immediate availability
    this.loadStateSync()
  }

  /**
   * Initializes the tracker by loading persisted state from disk.
   *
   * This method is optional but recommended for production use as it provides
   * proper async error handling compared to the synchronous constructor load.
   *
   * @returns Promise that resolves when initialization is complete
   * @throws {PersistenceError} If state cannot be loaded from disk
   *
   * @example
   * ```typescript
   * const tracker = new OffsetTracker('.kafkalake')
   * await tracker.initialize()
   * ```
   */
  async initialize(): Promise<void> {
    await this.loadState()
  }

  // -------------------------------------------------------------------------
  // Public API: High Water Mark Operations
  // -------------------------------------------------------------------------

  /**
   * Stores the high water mark offset in parquet key-value metadata.
   *
   * The high water mark represents the next offset to be assigned to a new
   * message. This method validates that offsets are monotonically increasing
   * and optionally enforces strict sequential ordering.
   *
   * @param topic - Topic name (must be non-empty)
   * @param partition - Partition number (must be non-negative)
   * @param offset - New high water mark offset (must be non-negative)
   * @param options - Optional validation options
   *
   * @throws {OffsetValidationError} If topic name is empty
   * @throws {OffsetValidationError} If partition number is negative
   * @throws {OffsetValidationError} If offset is negative
   * @throws {OffsetValidationError} If offset is less than current high water mark
   * @throws {OffsetValidationError} If strict mode enabled and offset gap detected
   *
   * @example
   * ```typescript
   * // Store offset after producing messages
   * await tracker.storeHighWaterMark('events', 0, 100n)
   *
   * // Strict mode: reject gaps in offset sequence
   * await tracker.storeHighWaterMark('events', 0, 101n, { strict: true })
   * ```
   */
  async storeHighWaterMark(
    topic: string,
    partition: number,
    offset: bigint,
    options?: StoreOffsetOptions
  ): Promise<void> {
    // Validate inputs
    this.validateTopicName(topic)
    this.validatePartition(partition)
    this.validateOffsetNonNegative(offset)

    const current = this.readCurrentOffsetSync(topic, partition)

    // Validate monotonic increase
    if (current !== null && offset < current) {
      throw new OffsetValidationError('Offset must be monotonically increasing')
    }

    // Check for gaps if strict mode enabled
    if (options?.strict && current !== null && offset > current + 1n) {
      throw new OffsetValidationError('Offset gap detected')
    }

    // Get or create topic metadata map
    let partitionMap = this.topicMetadata.get(topic)
    if (!partitionMap) {
      partitionMap = new Map()
      this.topicMetadata.set(topic, partitionMap)
    }

    // Get current low water mark or default to 0
    const existing = partitionMap.get(partition)
    const lowWaterMark = this.extractLowWaterMark(existing)

    // Create updated metadata
    const metadata = this.createParquetMetadata(topic, partition, offset, lowWaterMark)
    partitionMap.set(partition, metadata)

    // Schedule persist
    await this.schedulePersist()
  }

  /**
   * Reads the current high water mark offset from parquet metadata.
   *
   * Returns the highest committed offset for the topic-partition, or null
   * if the topic-partition has not been initialized.
   *
   * @param topic - Topic name
   * @param partition - Partition number
   * @returns Current high water mark as bigint, or null if not found
   *
   * @example
   * ```typescript
   * const offset = await tracker.readCurrentOffset('events', 0)
   * if (offset !== null) {
   *   console.log(`Current offset: ${offset}`)
   * } else {
   *   console.log('Topic not initialized')
   * }
   * ```
   */
  async readCurrentOffset(topic: string, partition: number): Promise<bigint | null> {
    return this.readCurrentOffsetSync(topic, partition)
  }

  /**
   * Updates the offset after appending messages to a topic-partition.
   *
   * This method atomically reads the current offset, calculates the new offset
   * based on the number of messages, and stores the updated high water mark.
   * Empty batches are handled gracefully (returns current offset without update).
   *
   * @param topic - Topic name
   * @param partition - Partition number
   * @param messages - Array of messages being appended
   * @returns New high water mark after the append
   *
   * @example
   * ```typescript
   * const messages = [{ value: 'msg1' }, { value: 'msg2' }]
   * const newOffset = await tracker.updateOffsetOnAppend('events', 0, messages)
   * console.log(`Messages written, new HWM: ${newOffset}`)
   * ```
   */
  async updateOffsetOnAppend(
    topic: string,
    partition: number,
    messages: unknown[]
  ): Promise<bigint> {
    // Handle empty batch without acquiring lock
    if (messages.length === 0) {
      const current = this.readCurrentOffsetSync(topic, partition)
      return current ?? 0n
    }

    return await this.withLock(topic, partition, async () => {
      const current = this.readCurrentOffsetSync(topic, partition)
      const baseOffset = current ?? 0n
      const newOffset = baseOffset + BigInt(messages.length)

      await this.storeHighWaterMark(topic, partition, newOffset)

      return newOffset
    })
  }

  /**
   * Assigns sequential offsets to messages in a batch.
   *
   * Returns an array of offsets that will be assigned to each message,
   * starting from the current high water mark. This does NOT update
   * the stored offset - call `updateOffsetOnAppend` after writing.
   *
   * @param topic - Topic name
   * @param partition - Partition number
   * @param messages - Array of messages to assign offsets to
   * @returns Array of offsets, one per message
   *
   * @example
   * ```typescript
   * const messages = ['a', 'b', 'c']
   * const offsets = await tracker.assignOffsetsToMessages('events', 0, messages)
   * // offsets might be [100n, 101n, 102n]
   * ```
   */
  async assignOffsetsToMessages(
    topic: string,
    partition: number,
    messages: unknown[]
  ): Promise<bigint[]> {
    return await this.withLock(topic, partition, async () => {
      const current = this.readCurrentOffsetSync(topic, partition)
      const baseOffset = current ?? 0n

      const offsets: bigint[] = []
      for (let i = 0; i < messages.length; i++) {
        offsets.push(baseOffset + BigInt(i))
      }

      return offsets
    })
  }

  // -------------------------------------------------------------------------
  // Public API: Consumer Offset Operations
  // -------------------------------------------------------------------------

  /**
   * Commits a consumer offset for a consumer group.
   *
   * Consumer offsets track the progress of consumption for each group.
   * This method validates that offsets don't go backwards (at-least-once
   * delivery semantics).
   *
   * @param groupId - Consumer group identifier
   * @param topic - Topic name
   * @param partition - Partition number
   * @param offset - Offset to commit (next offset to consume)
   *
   * @throws {OffsetValidationError} If offset is negative
   * @throws {OffsetValidationError} If offset is less than currently committed
   *
   * @example
   * ```typescript
   * // Commit after processing message at offset 99
   * await tracker.commitConsumerOffset('my-group', 'events', 0, 100n)
   * ```
   */
  async commitConsumerOffset(
    groupId: string,
    topic: string,
    partition: number,
    offset: bigint
  ): Promise<void> {
    this.validateOffsetNonNegative(offset)

    // Get or create consumer group metadata
    let groupMetadata = this.consumerOffsets.get(groupId)
    if (!groupMetadata) {
      groupMetadata = {
        groupId,
        offsets: {},
        updatedAt: Date.now(),
      }
      this.consumerOffsets.set(groupId, groupMetadata)
    }

    // Check for backwards movement
    const currentOffset = groupMetadata.offsets[topic]?.[partition]
    if (currentOffset !== undefined && offset < currentOffset) {
      throw new OffsetValidationError('Consumer offset cannot go backwards')
    }

    // Update offset
    if (!groupMetadata.offsets[topic]) {
      groupMetadata.offsets[topic] = {}
    }
    groupMetadata.offsets[topic][partition] = offset
    groupMetadata.updatedAt = Date.now()

    // Schedule persist
    await this.schedulePersist()
  }

  /**
   * Gets the committed consumer offset for a group.
   *
   * @param groupId - Consumer group identifier
   * @param topic - Topic name
   * @param partition - Partition number
   * @returns Committed offset, or null if no offset committed
   *
   * @example
   * ```typescript
   * const offset = await tracker.getConsumerOffset('my-group', 'events', 0)
   * if (offset !== null) {
   *   console.log(`Resume from offset: ${offset}`)
   * }
   * ```
   */
  async getConsumerOffset(
    groupId: string,
    topic: string,
    partition: number
  ): Promise<bigint | null> {
    const groupMetadata = this.consumerOffsets.get(groupId)
    if (!groupMetadata) return null

    const offset = groupMetadata.offsets[topic]?.[partition]
    return offset ?? null
  }

  /**
   * Gets the full metadata for a consumer group.
   *
   * @param groupId - Consumer group identifier
   * @returns Consumer group metadata, or null if group doesn't exist
   *
   * @example
   * ```typescript
   * const metadata = await tracker.getConsumerGroupMetadata('my-group')
   * if (metadata) {
   *   console.log(`Group updated at: ${new Date(metadata.updatedAt)}`)
   * }
   * ```
   */
  async getConsumerGroupMetadata(groupId: string): Promise<ConsumerOffsetMetadata | null> {
    return this.consumerOffsets.get(groupId) ?? null
  }

  // -------------------------------------------------------------------------
  // Public API: Topic Management
  // -------------------------------------------------------------------------

  /**
   * Initializes a new topic-partition with offset 0.
   *
   * @param topic - Topic name
   * @param partition - Partition number
   * @returns Initial offset (0n)
   *
   * @example
   * ```typescript
   * const initialOffset = await tracker.initializeTopic('new-events', 0)
   * console.log(`Topic initialized at offset ${initialOffset}`)
   * ```
   */
  async initializeTopic(topic: string, partition: number): Promise<bigint> {
    await this.storeHighWaterMark(topic, partition, 0n)
    return 0n
  }

  /**
   * Checks if a topic-partition exists (has been initialized).
   *
   * @param topic - Topic name
   * @param partition - Partition number
   * @returns True if the topic-partition exists
   *
   * @example
   * ```typescript
   * if (await tracker.topicExists('events', 0)) {
   *   const offset = await tracker.readCurrentOffset('events', 0)
   * }
   * ```
   */
  async topicExists(topic: string, partition: number): Promise<boolean> {
    const partitionMap = this.topicMetadata.get(topic)
    if (!partitionMap) return false
    return partitionMap.has(partition)
  }

  /**
   * Gets the parquet metadata for a topic-partition.
   *
   * @param topic - Topic name
   * @param partition - Partition number
   * @returns Parquet metadata including key-value pairs
   *
   * @throws {TopicNotFoundError} If topic doesn't exist
   * @throws {TopicNotFoundError} If partition doesn't exist
   *
   * @example
   * ```typescript
   * const metadata = await tracker.getParquetMetadata('events', 0)
   * console.log(`HWM: ${metadata.keyValueMetadata['kafkalake.high_water_mark']}`)
   * ```
   */
  async getParquetMetadata(topic: string, partition: number): Promise<ParquetMetadata> {
    const partitionMap = this.topicMetadata.get(topic)
    if (!partitionMap) {
      throw new TopicNotFoundError(topic)
    }

    const metadata = partitionMap.get(partition)
    if (!metadata) {
      throw new TopicNotFoundError(topic, partition)
    }

    return metadata
  }

  /**
   * Compacts a topic-partition (placeholder for future implementation).
   *
   * In a full implementation, this would rewrite the parquet file to remove
   * deleted records and update the low water mark.
   *
   * @param topic - Topic name
   * @param partition - Partition number
   */
  async compactTopic(topic: string, partition: number): Promise<void> {
    // Placeholder: In a real implementation, this would rewrite the parquet file
    // For now, this is a no-op that preserves metadata
  }

  // -------------------------------------------------------------------------
  // Public API: Lifecycle
  // -------------------------------------------------------------------------

  /**
   * Cleans up all state and removes persisted files.
   *
   * This method is primarily intended for testing. It clears all in-memory
   * state and deletes the metadata directory from disk.
   *
   * @example
   * ```typescript
   * afterEach(async () => {
   *   await tracker.cleanup()
   * })
   * ```
   */
  async cleanup(): Promise<void> {
    // Clear in-memory state
    this.topicMetadata.clear()
    this.consumerOffsets.clear()
    this.lockManager.clear()
    this.isDirty = false

    // Delete persisted files
    try {
      const metadataDir = path.join(this.basePath, '_metadata')
      await fs.rm(metadataDir, { recursive: true, force: true })
    } catch {
      // Ignore cleanup errors (directory might not exist)
    }
  }

  // -------------------------------------------------------------------------
  // Private: State Persistence
  // -------------------------------------------------------------------------

  /**
   * Loads state from disk synchronously.
   * Used in constructor for immediate availability.
   */
  private loadStateSync(): void {
    try {
      const metadataDir = path.join(this.basePath, '_metadata')

      // Load topic metadata
      const topicMetadataPath = path.join(metadataDir, 'topics.json')
      if (fsSync.existsSync(topicMetadataPath)) {
        try {
          const data = fsSync.readFileSync(topicMetadataPath, 'utf-8')
          this.parseAndLoadTopicMetadata(data)
        } catch {
          // File corrupted or invalid - start fresh
        }
      }

      // Load consumer offsets
      const consumerOffsetsPath = path.join(metadataDir, 'consumer-offsets.json')
      if (fsSync.existsSync(consumerOffsetsPath)) {
        try {
          const data = fsSync.readFileSync(consumerOffsetsPath, 'utf-8')
          this.parseAndLoadConsumerOffsets(data)
        } catch {
          // File corrupted or invalid - start fresh
        }
      }
    } catch {
      // Ignore errors during sync load
    }
  }

  /**
   * Loads state from disk asynchronously.
   * Provides better error handling than sync version.
   */
  private async loadState(): Promise<void> {
    try {
      const metadataDir = path.join(this.basePath, '_metadata')

      // Load topic metadata
      const topicMetadataPath = path.join(metadataDir, 'topics.json')
      try {
        const data = await fs.readFile(topicMetadataPath, 'utf-8')
        this.parseAndLoadTopicMetadata(data)
      } catch {
        // File doesn't exist or is corrupted - start fresh
      }

      // Load consumer offsets
      const consumerOffsetsPath = path.join(metadataDir, 'consumer-offsets.json')
      try {
        const data = await fs.readFile(consumerOffsetsPath, 'utf-8')
        this.parseAndLoadConsumerOffsets(data)
      } catch {
        // File doesn't exist or is corrupted - start fresh
      }
    } catch {
      // Ignore load errors
    }
  }

  /**
   * Parses and loads topic metadata from JSON string.
   */
  private parseAndLoadTopicMetadata(data: string): void {
    const parsed = JSON.parse(data)
    for (const [topic, partitions] of Object.entries(parsed)) {
      const partitionMap = new Map<number, ParquetMetadata>()
      for (const [partition, metadata] of Object.entries(
        partitions as Record<string, ParquetMetadata>
      )) {
        partitionMap.set(Number(partition), metadata as ParquetMetadata)
      }
      this.topicMetadata.set(topic, partitionMap)
    }
  }

  /**
   * Parses and loads consumer offsets from JSON string.
   */
  private parseAndLoadConsumerOffsets(data: string): void {
    const parsed = JSON.parse(data, bigintReviver)
    for (const [groupId, metadata] of Object.entries(parsed)) {
      this.consumerOffsets.set(groupId, metadata as ConsumerOffsetMetadata)
    }
  }

  /**
   * Persists state immediately.
   * Each write operation persists synchronously to ensure durability.
   * This is important for recovery after restart scenarios.
   */
  private async schedulePersist(): Promise<void> {
    this.isDirty = true

    // Always persist immediately to ensure durability
    // This ensures that a new OffsetTracker instance can recover the state
    await this.persistState()
  }

  /**
   * Persists all state to disk.
   * This is a best-effort operation - failures are silently ignored
   * to support environments without filesystem access (e.g., Cloudflare Workers).
   */
  private async persistState(): Promise<void> {
    this.isDirty = false

    try {
      const metadataDir = path.join(this.basePath, '_metadata')
      await fs.mkdir(metadataDir, { recursive: true })

      // Persist topic metadata and consumer offsets in parallel
      await Promise.all([
        this.persistTopicMetadata(metadataDir),
        this.persistConsumerOffsets(metadataDir),
      ])
    } catch {
      // Silently ignore persistence errors
      // This supports environments without filesystem access (e.g., Workers)
      // In-memory state is still maintained correctly
    }
  }

  /**
   * Persists topic metadata to disk.
   */
  private async persistTopicMetadata(metadataDir: string): Promise<void> {
    const topicMetadataPath = path.join(metadataDir, 'topics.json')

    const topicObj: Record<string, Record<number, ParquetMetadata>> = {}
    for (const [topic, partitionMap] of this.topicMetadata.entries()) {
      topicObj[topic] = {}
      for (const [partition, metadata] of partitionMap.entries()) {
        topicObj[topic][partition] = metadata
      }
    }

    await fs.writeFile(topicMetadataPath, JSON.stringify(topicObj, null, 2), 'utf-8')
  }

  /**
   * Persists consumer offsets to disk.
   */
  private async persistConsumerOffsets(metadataDir: string): Promise<void> {
    const consumerOffsetsPath = path.join(metadataDir, 'consumer-offsets.json')

    const consumerObj: Record<string, ConsumerOffsetMetadata> = {}
    for (const [groupId, metadata] of this.consumerOffsets.entries()) {
      consumerObj[groupId] = metadata
    }

    const json = JSON.stringify(consumerObj, bigintReplacer, 2)
    await fs.writeFile(consumerOffsetsPath, json, 'utf-8')
  }

  // -------------------------------------------------------------------------
  // Private: Offset Helpers
  // -------------------------------------------------------------------------

  /**
   * Reads current offset synchronously from in-memory cache.
   */
  private readCurrentOffsetSync(topic: string, partition: number): bigint | null {
    const partitionMap = this.topicMetadata.get(topic)
    if (!partitionMap) return null

    const metadata = partitionMap.get(partition)
    if (!metadata) return null

    const hwm = metadata.keyValueMetadata[METADATA_KEYS.HIGH_WATER_MARK]
    if (!hwm) return null

    return stringToOffset(hwm)
  }

  /**
   * Extracts low water mark from existing metadata.
   */
  private extractLowWaterMark(existing: ParquetMetadata | undefined): bigint {
    if (!existing) return 0n

    const lwm = existing.keyValueMetadata[METADATA_KEYS.LOW_WATER_MARK]
    if (!lwm) return 0n

    return stringToOffset(lwm)
  }

  /**
   * Creates parquet metadata object with KafkaLake-specific key-value pairs.
   */
  private createParquetMetadata(
    topic: string,
    partition: number,
    highWaterMark: bigint,
    lowWaterMark: bigint
  ): ParquetMetadata {
    return {
      numRows: 0,
      numRowGroups: 0,
      schema: { fields: [] },
      keyValueMetadata: {
        [METADATA_KEYS.VERSION]: String(METADATA_VERSION),
        [METADATA_KEYS.TOPIC]: topic,
        [METADATA_KEYS.PARTITION]: String(partition),
        [METADATA_KEYS.HIGH_WATER_MARK]: offsetToString(highWaterMark),
        [METADATA_KEYS.LOW_WATER_MARK]: offsetToString(lowWaterMark),
        [METADATA_KEYS.UPDATED_AT]: String(Date.now()),
      },
    }
  }

  // -------------------------------------------------------------------------
  // Private: Validation Helpers
  // -------------------------------------------------------------------------

  /**
   * Validates that topic name is non-empty.
   */
  private validateTopicName(topic: string): void {
    if (topic === '') {
      throw new OffsetValidationError('Topic name cannot be empty')
    }
  }

  /**
   * Validates that partition number is non-negative.
   */
  private validatePartition(partition: number): void {
    if (partition < 0) {
      throw new OffsetValidationError('Invalid partition number')
    }
  }

  /**
   * Validates that offset is non-negative.
   */
  private validateOffsetNonNegative(offset: bigint): void {
    if (offset < 0n) {
      throw new OffsetValidationError('Offset must be non-negative')
    }
  }

  // -------------------------------------------------------------------------
  // Private: Locking Helpers
  // -------------------------------------------------------------------------

  /**
   * Executes a function with exclusive access to a topic-partition.
   */
  private async withLock<T>(
    topic: string,
    partition: number,
    fn: () => Promise<T>
  ): Promise<T> {
    const key = `${topic}:${partition}`
    return await this.lockManager.withLock(key, fn)
  }
}
