/**
 * Buffer-WAL-R2 Flush Pipeline
 *
 * Three-stage durability pipeline for KafkaLake:
 *
 * 1. **In-memory buffer** - Fast writes with batching for low latency
 * 2. **WAL (Write-Ahead Log)** - Durable storage for crash recovery
 * 3. **R2 flush** - Persist to object storage as Parquet files
 *
 * @module partition/buffer-wal-r2
 *
 * @example Basic usage
 * ```typescript
 * const pipeline = createBufferWALR2Pipeline(
 *   { bufferMaxMessages: 1000, r2FlushIntervalMs: 5000 },
 *   storage,
 *   bucket
 * )
 *
 * // Append messages
 * const { offset } = await pipeline.append({ event: 'click', userId: '123' })
 *
 * // Force flush to R2
 * await pipeline.forceFlush()
 *
 * // Clean shutdown
 * await pipeline.close()
 * ```
 */

import {
  bigintReplacer,
  bigintReviver,
} from '../utils/bigint-serialization.js'
import { KafkaLakeError } from '../errors.js'
import { DEFAULT_CONFIG } from '../config.js'
import type { Logger } from '../types.js'
import { noopLogger } from '../logging/index.js'
import {
  type R2ShardingConfig,
  type ShardedR2Env,
  getShardBucket,
  getShardIndex,
  getShardPath,
  getDataFilePath,
  getCommitMarkerPath,
  createShardingConfig,
  validateShardBuckets,
  getPartitionsForShard,
} from './r2-sharding.js'

// =============================================================================
// Error Classes
// =============================================================================

/**
 * Base error for pipeline operations
 */
export class PipelineError extends KafkaLakeError {
  constructor(message: string) {
    super(message)
    this.name = 'PipelineError'
  }
}

/**
 * Error thrown when WAL write operations fail
 *
 * @example
 * ```typescript
 * try {
 *   await pipeline.forceWALWrite()
 * } catch (error) {
 *   if (error instanceof WALWriteError) {
 *     console.error('WAL write failed:', error.message)
 *     // Handle WAL failure - data is still in buffer
 *   }
 * }
 * ```
 */
export class WALWriteError extends PipelineError {
  /** The segment ID that failed to write, if available */
  readonly segmentId?: string | undefined

  constructor(message: string, segmentId?: string) {
    super(message)
    this.name = 'WALWriteError'
    this.segmentId = segmentId
  }
}

/**
 * Error thrown when R2 flush operations fail
 *
 * @example
 * ```typescript
 * try {
 *   await pipeline.forceFlush()
 * } catch (error) {
 *   if (error instanceof R2FlushError) {
 *     console.error('R2 flush failed:', error.message)
 *     // Data is safe in WAL, will be retried
 *   }
 * }
 * ```
 */
export class R2FlushError extends PipelineError {
  /** The R2 path that failed, if available */
  readonly r2Path?: string | undefined
  /** Number of segments that were being flushed */
  readonly segmentCount: number

  constructor(message: string, segmentCount: number, r2Path?: string) {
    super(message)
    this.name = 'R2FlushError'
    this.segmentCount = segmentCount
    this.r2Path = r2Path
  }
}

/**
 * Error thrown when recovery operations fail
 */
export class RecoveryError extends PipelineError {
  /** Number of segments that were successfully recovered */
  readonly partialRecovery: number

  constructor(message: string, partialRecovery: number = 0) {
    super(message)
    this.name = 'RecoveryError'
    this.partialRecovery = partialRecovery
  }
}

// =============================================================================
// Public Interfaces
// =============================================================================

/**
 * Main pipeline interface for buffer-WAL-R2 operations.
 *
 * Provides methods for appending messages, managing WAL segments,
 * flushing to R2, and recovering from crashes.
 *
 * @example Typical workflow
 * ```typescript
 * const pipeline = createBufferWALR2Pipeline(config, storage, bucket)
 *
 * // On startup, recover any pending WAL data
 * const recovery = await pipeline.recover()
 * console.log(`Recovered ${recovery.messagesRecovered} messages`)
 *
 * // Append messages (automatically batched and flushed)
 * for (const event of events) {
 *   await pipeline.append(event)
 * }
 *
 * // On shutdown, flush remaining data
 * await pipeline.forceFlush()
 * await pipeline.close()
 * ```
 */
export interface BufferWALR2Pipeline {
  // Buffer operations
  /**
   * Append a single message to the buffer.
   *
   * Messages are buffered in memory and periodically flushed to WAL
   * based on configured thresholds.
   *
   * @param message - The message payload to append
   * @returns Promise resolving to the assigned offset
   *
   * @example
   * ```typescript
   * const { offset } = await pipeline.append({ type: 'click', userId: '123' })
   * console.log(`Message written at offset ${offset}`)
   * ```
   */
  append(message: unknown): Promise<{ offset: bigint }>

  /**
   * Append multiple messages in a batch.
   *
   * More efficient than multiple single appends as offsets are
   * assigned atomically.
   *
   * @param messages - Array of message payloads to append
   * @returns Promise resolving to array of assigned offsets
   *
   * @example
   * ```typescript
   * const { offsets } = await pipeline.appendBatch([
   *   { type: 'click' },
   *   { type: 'scroll' },
   *   { type: 'hover' }
   * ])
   * // offsets = [0n, 1n, 2n]
   * ```
   */
  appendBatch(messages: unknown[]): Promise<{ offsets: bigint[] }>

  /**
   * Get the current number of messages in the buffer.
   */
  getBufferSize(): number

  /**
   * Get the current size of the buffer in bytes.
   */
  getBufferBytes(): number

  // WAL operations
  /**
   * Get the total size of all WAL segments in bytes.
   */
  getWALSize(): number

  /**
   * Get metadata for all current WAL segments.
   *
   * @returns Array of WAL segment metadata
   */
  getWALSegments(): WALSegment[]

  /**
   * Force an immediate write of the buffer to WAL.
   *
   * Useful for ensuring durability before responding to a client.
   *
   * @throws {WALWriteError} If the WAL write fails
   */
  forceWALWrite(): Promise<void>

  // R2 flush operations
  /**
   * Flush WAL segments to R2 if conditions are met.
   *
   * Only flushes if there are WAL segments and no flush is in progress.
   *
   * @returns Flush result with metrics
   */
  flush(): Promise<FlushResult>

  /**
   * Force an immediate flush of all data to R2.
   *
   * First writes buffer to WAL, then flushes all WAL segments to R2.
   *
   * @returns Flush result with metrics
   * @throws {R2FlushError} If the R2 flush fails
   */
  forceFlush(): Promise<FlushResult>

  /**
   * Get the timestamp of the last successful flush.
   *
   * @returns Unix timestamp in milliseconds, or 0 if never flushed
   */
  getLastFlushTime(): number

  // Recovery
  /**
   * Recover state from durable storage after a crash.
   *
   * Should be called on startup to restore any pending WAL data
   * and clean up incomplete R2 uploads.
   *
   * @returns Recovery result with metrics
   *
   * @example
   * ```typescript
   * const result = await pipeline.recover()
   * if (result.success) {
   *   console.log(`Recovered ${result.messagesRecovered} messages`)
   *   console.log(`Last offset: ${result.lastOffset}`)
   * } else {
   *   console.error('Recovery failed - some data may be lost')
   * }
   * ```
   */
  recover(): Promise<RecoveryResult>

  // Metrics
  /**
   * Get current pipeline metrics for monitoring.
   *
   * @returns Snapshot of pipeline state
   */
  getMetrics(): PipelineMetrics

  // Lifecycle
  /**
   * Close the pipeline and release resources.
   *
   * Stops all timers but does not flush remaining data.
   * Call `forceFlush()` before `close()` if you need to persist data.
   */
  close(): Promise<void>
}

/**
 * Metadata for a WAL (Write-Ahead Log) segment.
 *
 * Each segment represents a batch of messages that have been
 * durably written to the WAL but not yet flushed to R2.
 */
export interface WALSegment {
  /** Unique identifier for this segment (typically the start offset) */
  id: string
  /** First offset in this segment (inclusive) */
  startOffset: bigint
  /** Last offset in this segment (inclusive) */
  endOffset: bigint
  /** Size of this segment in bytes */
  size: number
  /** Unix timestamp when this segment was created */
  createdAt: number
  /** Whether this segment has been synced to durable storage */
  synced: boolean
}

/**
 * Result of an R2 flush operation.
 */
export interface FlushResult {
  /** Whether the flush completed successfully */
  success: boolean
  /** Number of WAL segments that were flushed */
  segmentsFlushed: number
  /** Total number of messages written to R2 */
  messagesWritten: number
  /** Total bytes written to R2 */
  bytesWritten: number
  /** R2 path where data was written (empty if no data) */
  r2Path: string
  /** Duration of the flush in milliseconds */
  duration: number
}

/**
 * Result of a recovery operation.
 */
export interface RecoveryResult {
  /** Whether recovery completed fully (all segments recovered) */
  success: boolean
  /** Number of WAL segments that were recovered */
  walSegmentsRecovered: number
  /** Total number of messages recovered */
  messagesRecovered: number
  /** Last recovered offset (-1n if no data) */
  lastOffset: bigint
}

/**
 * Pipeline metrics for monitoring and observability.
 */
export interface PipelineMetrics {
  /** Number of messages currently in the buffer */
  bufferMessages: number
  /** Size of the buffer in bytes */
  bufferBytes: number
  /** Number of WAL segments pending flush */
  walSegments: number
  /** Total size of WAL segments in bytes */
  walBytes: number
  /** Total number of messages flushed to R2 */
  totalFlushed: number
  /** Duration of the last flush in milliseconds */
  lastFlushDuration: number
  /** Whether backpressure is being applied */
  pendingFlush: boolean
}

/**
 * Configuration options for the pipeline.
 *
 * All values have sensible defaults for most use cases.
 *
 * @example Custom configuration
 * ```typescript
 * const config: Partial<PipelineConfig> = {
 *   bufferMaxMessages: 5000,      // Buffer up to 5000 messages
 *   bufferMaxBytes: 5 * 1024 * 1024, // Or 5MB
 *   bufferFlushIntervalMs: 500,   // Flush buffer every 500ms
 *   r2FlushIntervalMs: 10000,     // Flush to R2 every 10s
 *   maxPendingBytes: 50 * 1024 * 1024, // Backpressure at 50MB
 * }
 * ```
 */
export interface PipelineConfig {
  // Buffer thresholds
  /** Maximum messages in buffer before WAL write (default: 1000) */
  bufferMaxMessages: number
  /** Maximum buffer size in bytes before WAL write (default: 1MB) */
  bufferMaxBytes: number
  /** Interval for time-based buffer flush in ms (default: 1000) */
  bufferFlushIntervalMs: number

  // WAL thresholds
  /** Maximum WAL segments before R2 flush (default: 10) */
  walMaxSegments: number
  /** Maximum WAL size in bytes before R2 flush (default: 10MB) */
  walMaxBytes: number
  /** Interval for WAL sync in ms (default: 100) */
  walSyncIntervalMs: number

  // R2 flush thresholds
  /** Interval for time-based R2 flush in ms (default: 5000) */
  r2FlushIntervalMs: number
  /** Minimum messages to batch before R2 flush (default: 1) */
  r2MinBatchSize: number

  // Backpressure
  /** Maximum pending bytes before backpressure (default: 100MB) */
  maxPendingBytes: number
  /** Threshold ratio for backpressure warning (default: 0.8) */
  backpressureThreshold: number

  // R2 Sharding (optional)
  /** R2 sharding configuration for multi-bucket distribution */
  r2Sharding?: {
    /** Whether sharding is enabled */
    enabled: boolean
    /** Number of R2 buckets to shard across */
    bucketCount: number
    /** Bucket name prefix */
    bucketPrefix: string
  }

  // Topic/Partition context for sharding
  /** Topic name for R2 path generation */
  topic?: string
  /** Partition ID for shard bucket selection */
  partitionId?: number
}

// =============================================================================
// Internal Types
// =============================================================================

/**
 * Internal interface for Durable Object storage operations.
 */
interface DurableObjectStorage {
  get<T>(key: string): Promise<T | undefined>
  put<T>(key: string, value: T): Promise<void>
  delete(key: string): Promise<void>
  list(options?: { prefix?: string }): Promise<Map<string, unknown>>
  sync(): Promise<void>
  transactionSync<T>(fn: () => Promise<T>): Promise<T>
}

/**
 * Internal interface for R2 bucket operations.
 */
interface R2Bucket {
  put(key: string, value: ArrayBuffer | string): Promise<void>
  get(key: string): Promise<{ arrayBuffer(): Promise<ArrayBuffer> } | null>
  list(options?: { prefix?: string }): Promise<{ objects: { key: string }[] }>
  delete(key: string): Promise<void>
}

/**
 * Internal representation of a buffered message.
 */
interface BufferedMessage {
  offset: bigint
  message: unknown
  size: number
}

// =============================================================================
// Default Configuration
// =============================================================================

const DEFAULT_PIPELINE_CONFIG: PipelineConfig = {
  bufferMaxMessages: DEFAULT_CONFIG.pipeline.bufferMaxMessages,
  bufferMaxBytes: DEFAULT_CONFIG.pipeline.bufferMaxBytes,
  bufferFlushIntervalMs: DEFAULT_CONFIG.pipeline.bufferFlushIntervalMs,
  walMaxSegments: DEFAULT_CONFIG.pipeline.walMaxSegments,
  walMaxBytes: DEFAULT_CONFIG.pipeline.walMaxBytes,
  walSyncIntervalMs: DEFAULT_CONFIG.pipeline.walSyncIntervalMs,
  r2FlushIntervalMs: DEFAULT_CONFIG.pipeline.r2FlushIntervalMs,
  r2MinBatchSize: DEFAULT_CONFIG.pipeline.r2MinBatchSize,
  maxPendingBytes: DEFAULT_CONFIG.pipeline.maxPendingBytes,
  backpressureThreshold: DEFAULT_CONFIG.pipeline.backpressureThreshold,
}

// =============================================================================
// Serialization Helpers
// =============================================================================

/**
 * Serialize a value with BigInt support.
 */
function serializeBigInt(_key: string, value: unknown): unknown {
  return bigintReplacer(_key, value)
}

/**
 * Deserialize a value with BigInt support.
 */
function deserializeBigInt(_key: string, value: unknown): unknown {
  return bigintReviver(_key, value)
}

// =============================================================================
// Buffer Manager
// =============================================================================

/**
 * Manages the in-memory message buffer.
 *
 * Handles message accumulation, size tracking, and threshold detection.
 */
class BufferManager {
  private buffer: BufferedMessage[] = []
  private bufferBytes: number = 0
  private currentOffset: bigint = 0n

  /**
   * Add a message to the buffer.
   *
   * @returns The assigned offset
   */
  append(message: unknown): bigint {
    const offset = this.currentOffset++
    const size = this.estimateSize(message)
    this.buffer.push({ offset, message, size })
    this.bufferBytes += size
    return offset
  }

  /**
   * Get and clear the buffer contents.
   *
   * @returns Array of buffered messages, or empty array if buffer is empty
   */
  drain(): BufferedMessage[] {
    if (this.buffer.length === 0) return []
    const messages = [...this.buffer]
    this.buffer = []
    this.bufferBytes = 0
    return messages
  }

  /**
   * Restore messages to the buffer (rollback on error).
   */
  restore(messages: BufferedMessage[]): void {
    this.buffer = messages
    this.bufferBytes = messages.reduce((sum, m) => sum + m.size, 0)
  }

  /**
   * Set the next offset (used during recovery).
   */
  setNextOffset(offset: bigint): void {
    this.currentOffset = offset
  }

  getSize(): number {
    return this.buffer.length
  }

  getBytes(): number {
    return this.bufferBytes
  }

  isEmpty(): boolean {
    return this.buffer.length === 0
  }

  /**
   * Check if buffer should be flushed based on thresholds.
   */
  shouldFlush(maxMessages: number, maxBytes: number): boolean {
    return this.buffer.length >= maxMessages || this.bufferBytes >= maxBytes
  }

  private estimateSize(message: unknown): number {
    return JSON.stringify(message).length
  }
}

// =============================================================================
// WAL Manager
// =============================================================================

/**
 * Manages WAL (Write-Ahead Log) segments.
 *
 * Handles segment creation, persistence, and cleanup.
 */
class WALManager {
  private segments: WALSegment[] = []
  private messageCache: Map<string, BufferedMessage[]> = new Map()
  private storage: DurableObjectStorage
  private logger: Logger

  constructor(storage: DurableObjectStorage, logger: Logger = noopLogger) {
    this.storage = storage
    this.logger = logger
  }

  /**
   * Create a new WAL segment from messages.
   */
  async createSegment(messages: BufferedMessage[]): Promise<WALSegment> {
    if (messages.length === 0) {
      throw new WALWriteError('Cannot create WAL segment from empty messages')
    }

    const firstMsg = messages[0]
    const lastMsg = messages[messages.length - 1]
    if (!firstMsg || !lastMsg) {
      throw new WALWriteError('Cannot create WAL segment from empty messages')
    }

    const startOffset = firstMsg.offset
    const endOffset = lastMsg.offset
    const size = messages.reduce((sum, m) => sum + m.size, 0)

    const segment: WALSegment = {
      id: `${startOffset}`,
      startOffset,
      endOffset,
      size,
      createdAt: Date.now(),
      synced: false,
    }

    // Write messages to storage
    await this.storage.put(`wal:segment:${segment.id}`, messages)
    segment.synced = true

    // Update segment list
    this.segments.push(segment)
    await this.storage.put('wal:segments', this.segments)

    // Cache messages for fast access during flush
    this.messageCache.set(segment.id, messages)

    return segment
  }

  /**
   * Create segment synchronously for timer callbacks.
   * State is updated immediately, storage writes are fire-and-forget.
   */
  createSegmentSync(messages: BufferedMessage[]): WALSegment {
    if (messages.length === 0) {
      throw new WALWriteError('Cannot create WAL segment from empty messages')
    }

    const firstMsg = messages[0]
    const lastMsg = messages[messages.length - 1]
    if (!firstMsg || !lastMsg) {
      throw new WALWriteError('Cannot create WAL segment from empty messages')
    }

    const startOffset = firstMsg.offset
    const endOffset = lastMsg.offset
    const size = messages.reduce((sum, m) => sum + m.size, 0)

    const segment: WALSegment = {
      id: `${startOffset}`,
      startOffset,
      endOffset,
      size,
      createdAt: Date.now(),
      synced: false,
    }

    // Update state synchronously
    this.segments.push(segment)
    this.messageCache.set(segment.id, messages)

    // Fire-and-forget storage writes
    void (async () => {
      try {
        await this.storage.put(`wal:segment:${segment.id}`, messages)
        segment.synced = true
        await this.storage.put('wal:segments', this.segments)
      } catch (err) {
        this.logger.error('WAL segment storage error', err)
      }
    })()

    return segment
  }

  /**
   * Get messages from cache or storage.
   */
  async getMessages(segmentId: string): Promise<BufferedMessage[] | undefined> {
    // Try cache first
    const cached = this.messageCache.get(segmentId)
    if (cached) return cached

    // Fall back to storage
    return await this.storage.get<BufferedMessage[]>(`wal:segment:${segmentId}`)
  }

  /**
   * Get messages synchronously from cache only.
   */
  getMessagesSync(segmentId: string): BufferedMessage[] | undefined {
    return this.messageCache.get(segmentId)
  }

  /**
   * Delete segments after successful R2 flush.
   */
  async deleteSegments(segmentIds: string[]): Promise<void> {
    for (const id of segmentIds) {
      await this.storage.delete(`wal:segment:${id}`)
      this.messageCache.delete(id)
    }

    this.segments = this.segments.filter(s => !segmentIds.includes(s.id))

    if (this.segments.length > 0) {
      await this.storage.put('wal:segments', this.segments)
    } else {
      await this.storage.delete('wal:segments')
    }
  }

  /**
   * Delete segments asynchronously (fire-and-forget for timers).
   */
  deleteSegmentsAsync(segmentIds: string[]): void {
    const segmentsToDelete = [...segmentIds]

    // Update state synchronously
    for (const id of segmentsToDelete) {
      this.messageCache.delete(id)
    }
    this.segments = this.segments.filter(s => !segmentsToDelete.includes(s.id))

    // Fire-and-forget storage cleanup
    void (async () => {
      try {
        for (const id of segmentsToDelete) {
          await this.storage.delete(`wal:segment:${id}`)
        }
        if (this.segments.length > 0) {
          await this.storage.put('wal:segments', this.segments)
        } else {
          await this.storage.delete('wal:segments')
        }
      } catch (err) {
        this.logger.error('WAL cleanup error', err)
      }
    })()
  }

  /**
   * Remove a segment from tracking (rollback on error).
   */
  removeSegment(segmentId: string): void {
    this.segments = this.segments.filter(s => s.id !== segmentId)
    this.messageCache.delete(segmentId)
  }

  /**
   * Load segments from storage (for recovery).
   */
  async loadSegments(): Promise<WALSegment[]> {
    const segments = await this.storage.get<WALSegment[]>('wal:segments')
    this.segments = segments || []
    return this.segments
  }

  /**
   * Set segments directly (for recovery).
   */
  setSegments(segments: WALSegment[]): void {
    this.segments = segments
  }

  getSegments(): WALSegment[] {
    return [...this.segments]
  }

  getTotalSize(): number {
    return this.segments.reduce((sum, seg) => sum + seg.size, 0)
  }

  getCount(): number {
    return this.segments.length
  }

  isEmpty(): boolean {
    return this.segments.length === 0
  }

  /**
   * Check if WAL should trigger R2 flush based on thresholds.
   */
  shouldFlush(maxSegments: number, maxBytes: number): boolean {
    return this.segments.length >= maxSegments || this.getTotalSize() >= maxBytes
  }
}

// =============================================================================
// R2 Flusher
// =============================================================================

/**
 * Context for R2 path generation.
 */
interface R2FlushContext {
  /** Topic name for path generation */
  topic: string
  /** Partition ID for path generation */
  partitionId: number
}

/**
 * Handles flushing data to R2 storage.
 *
 * Implements atomic commit protocol with commit markers.
 * Supports optional sharding across multiple R2 buckets.
 */
class R2Flusher {
  private bucket: R2Bucket
  private flushInProgress: boolean = false
  private lastFlushTime: number = 0
  private lastFlushDuration: number = 0
  private totalFlushed: number = 0
  private logger: Logger
  private context: R2FlushContext

  constructor(
    bucket: R2Bucket,
    logger: Logger = noopLogger,
    context: R2FlushContext = { topic: 'topic', partitionId: 0 }
  ) {
    this.bucket = bucket
    this.logger = logger
    this.context = context
  }

  /**
   * Update the bucket (used when switching to sharded bucket).
   */
  setBucket(bucket: R2Bucket): void {
    this.bucket = bucket
  }

  /**
   * Check if a flush is currently in progress.
   */
  isFlushInProgress(): boolean {
    return this.flushInProgress
  }

  /**
   * Flush messages to R2.
   */
  async flush(
    segments: WALSegment[],
    getMessages: (id: string) => Promise<BufferedMessage[] | undefined>
  ): Promise<FlushResult> {
    if (segments.length === 0) {
      return this.emptyResult()
    }

    if (this.flushInProgress) {
      return this.emptyResult()
    }

    this.flushInProgress = true
    const startTime = Date.now()

    try {
      // Collect all messages
      const allMessages: BufferedMessage[] = []
      for (const segment of segments) {
        const messages = await getMessages(segment.id)
        if (messages) {
          allMessages.push(...messages)
        }
      }

      if (allMessages.length === 0) {
        return this.emptyResult()
      }

      const firstSegment = segments[0]
      const lastSegment = segments[segments.length - 1]
      if (!firstSegment || !lastSegment) {
        return this.emptyResult()
      }

      const startOffset = firstSegment.startOffset
      const endOffset = lastSegment.endOffset
      const r2Path = getDataFilePath(
        this.context.topic,
        this.context.partitionId,
        startOffset,
        endOffset
      )

      // Write data file
      const data = JSON.stringify(allMessages, serializeBigInt)
      await this.bucket.put(r2Path, data)

      // Write commit marker (atomic commit protocol)
      const commitMarker = getCommitMarkerPath(
        this.context.topic,
        this.context.partitionId,
        startOffset,
        endOffset
      )
      await this.bucket.put(commitMarker, JSON.stringify({
        r2Path,
        timestamp: Date.now()
      }))

      // Update metrics
      this.lastFlushTime = Date.now()
      this.totalFlushed += allMessages.length
      this.lastFlushDuration = Date.now() - startTime

      return {
        success: true,
        segmentsFlushed: segments.length,
        messagesWritten: allMessages.length,
        bytesWritten: data.length,
        r2Path,
        duration: this.lastFlushDuration,
      }
    } finally {
      this.flushInProgress = false
    }
  }

  /**
   * Flush synchronously for timer callbacks.
   * Returns immediately, actual flush is fire-and-forget.
   */
  flushAsync(
    segments: WALSegment[],
    getMessagesSync: (id: string) => BufferedMessage[] | undefined,
    onComplete: (segmentIds: string[]) => void
  ): void {
    if (segments.length === 0 || this.flushInProgress) {
      return
    }

    this.flushInProgress = true
    const startTime = Date.now()
    const segmentIds = segments.map(s => s.id)

    // Collect messages synchronously from cache
    const allMessages: BufferedMessage[] = []
    for (const segment of segments) {
      const messages = getMessagesSync(segment.id)
      if (messages) {
        allMessages.push(...messages)
      }
    }

    if (allMessages.length === 0) {
      this.flushInProgress = false
      return
    }

    const firstSegment = segments[0]
    const lastSegment = segments[segments.length - 1]
    if (!firstSegment || !lastSegment) {
      this.flushInProgress = false
      return
    }

    const startOffset = firstSegment.startOffset
    const endOffset = lastSegment.endOffset
    const r2Path = getDataFilePath(
      this.context.topic,
      this.context.partitionId,
      startOffset,
      endOffset
    )
    const data = JSON.stringify(allMessages, serializeBigInt)

    // Fire-and-forget R2 writes
    void (async () => {
      try {
        await this.bucket.put(r2Path, data)
        const commitMarker = getCommitMarkerPath(
          this.context.topic,
          this.context.partitionId,
          startOffset,
          endOffset
        )
        await this.bucket.put(commitMarker, JSON.stringify({
          r2Path,
          timestamp: Date.now()
        }))
        this.lastFlushTime = Date.now()
        this.totalFlushed += allMessages.length
        this.lastFlushDuration = Date.now() - startTime
        onComplete(segmentIds)
      } catch (err) {
        this.logger.error('R2 flush error', err)
      } finally {
        this.flushInProgress = false
      }
    })()
  }

  /**
   * Clean up incomplete uploads (recovery).
   */
  async cleanupIncomplete(): Promise<void> {
    const objects = await this.bucket.list()
    const pendingFiles = objects.objects.filter(o => o.key.includes('.pending'))
    for (const obj of pendingFiles) {
      await this.bucket.delete(obj.key)
    }
  }

  getLastFlushTime(): number {
    return this.lastFlushTime
  }

  getLastFlushDuration(): number {
    return this.lastFlushDuration
  }

  getTotalFlushed(): number {
    return this.totalFlushed
  }

  private emptyResult(): FlushResult {
    return {
      success: true,
      segmentsFlushed: 0,
      messagesWritten: 0,
      bytesWritten: 0,
      r2Path: '',
      duration: 0,
    }
  }
}

// =============================================================================
// Timer Coordinator
// =============================================================================

/**
 * Manages timer lifecycle for periodic operations.
 */
class TimerCoordinator {
  private bufferFlushTimer: ReturnType<typeof setInterval> | null = null
  private r2FlushTimer: ReturnType<typeof setInterval> | null = null

  /**
   * Start periodic timers.
   */
  start(
    bufferFlushIntervalMs: number,
    r2FlushIntervalMs: number,
    onBufferFlush: () => void,
    onR2Flush: () => void
  ): void {
    if (bufferFlushIntervalMs > 0) {
      this.bufferFlushTimer = setInterval(onBufferFlush, bufferFlushIntervalMs)
    }

    if (r2FlushIntervalMs > 0) {
      this.r2FlushTimer = setInterval(onR2Flush, r2FlushIntervalMs)
    }
  }

  /**
   * Stop all timers.
   */
  stop(): void {
    if (this.bufferFlushTimer !== null) {
      clearInterval(this.bufferFlushTimer)
      this.bufferFlushTimer = null
    }
    if (this.r2FlushTimer !== null) {
      clearInterval(this.r2FlushTimer)
      this.r2FlushTimer = null
    }
  }
}

// =============================================================================
// Pipeline Implementation
// =============================================================================

/**
 * Main pipeline implementation.
 *
 * Coordinates buffer, WAL, R2, and timer components.
 */
class BufferWALR2PipelineImpl implements BufferWALR2Pipeline {
  private config: PipelineConfig
  private buffer: BufferManager
  private wal: WALManager
  private r2: R2Flusher
  private timers: TimerCoordinator
  private closed: boolean = false
  private backpressureResolvers: Array<() => void> = []
  private logger: Logger

  constructor(
    config: Partial<PipelineConfig>,
    storage: DurableObjectStorage,
    bucket: R2Bucket,
    logger: Logger = noopLogger,
  ) {
    this.config = { ...DEFAULT_PIPELINE_CONFIG, ...config }
    this.logger = logger
    this.buffer = new BufferManager()
    this.wal = new WALManager(storage, logger)
    this.r2 = new R2Flusher(bucket, logger, {
      topic: config.topic ?? 'topic',
      partitionId: config.partitionId ?? 0,
    })
    this.timers = new TimerCoordinator()

    this.startTimers()
  }

  // ---------------------------------------------------------------------------
  // Timer Callbacks
  // ---------------------------------------------------------------------------

  private startTimers(): void {
    this.timers.start(
      this.config.bufferFlushIntervalMs,
      this.config.r2FlushIntervalMs,
      () => this.onBufferFlushTimer(),
      () => this.onR2FlushTimer()
    )
  }

  /**
   * Timer callback for buffer flush.
   * Uses synchronous state updates for fake timer compatibility.
   */
  private onBufferFlushTimer(): void {
    if (this.closed || this.buffer.isEmpty()) return

    const messages = this.buffer.drain()
    if (messages.length === 0) return

    try {
      const segment = this.wal.createSegmentSync(messages)

      // Check if we should trigger R2 flush
      if (this.wal.shouldFlush(this.config.walMaxSegments, this.config.walMaxBytes)) {
        this.triggerR2Flush()
      }
    } catch (err) {
      // Rollback on error
      this.buffer.restore(messages)
      this.logger.error('Timer WAL write error', err)
    }
  }

  /**
   * Timer callback for R2 flush.
   * Uses synchronous state updates for fake timer compatibility.
   */
  private onR2FlushTimer(): void {
    if (this.closed) return

    // First flush buffer to WAL if needed
    if (!this.buffer.isEmpty()) {
      const messages = this.buffer.drain()
      if (messages.length > 0) {
        try {
          this.wal.createSegmentSync(messages)
        } catch (err) {
          this.buffer.restore(messages)
          this.logger.error('Timer WAL write error', err)
          return
        }
      }
    }

    this.triggerR2Flush()
  }

  private triggerR2Flush(): void {
    if (this.wal.isEmpty()) return

    const segments = this.wal.getSegments()
    this.r2.flushAsync(
      segments,
      (id) => this.wal.getMessagesSync(id),
      (segmentIds) => {
        this.wal.deleteSegmentsAsync(segmentIds)
        this.releaseBackpressure()
      }
    )
  }

  // ---------------------------------------------------------------------------
  // Public API: Buffer Operations
  // ---------------------------------------------------------------------------

  async append(message: unknown): Promise<{ offset: bigint }> {
    if (this.closed) throw new PipelineError('Pipeline is closed')

    // Add to buffer synchronously
    const offset = this.buffer.append(message)

    // Check backpressure
    await this.waitForBackpressure()

    // Flush to WAL if threshold met
    if (this.buffer.shouldFlush(this.config.bufferMaxMessages, this.config.bufferMaxBytes)) {
      await this.forceWALWrite()
    }

    return { offset }
  }

  async appendBatch(messages: unknown[]): Promise<{ offsets: bigint[] }> {
    const offsets: bigint[] = []
    for (const message of messages) {
      const result = await this.append(message)
      offsets.push(result.offset)
    }
    return { offsets }
  }

  getBufferSize(): number {
    return this.buffer.getSize()
  }

  getBufferBytes(): number {
    return this.buffer.getBytes()
  }

  // ---------------------------------------------------------------------------
  // Public API: WAL Operations
  // ---------------------------------------------------------------------------

  getWALSize(): number {
    return this.wal.getTotalSize()
  }

  getWALSegments(): WALSegment[] {
    return this.wal.getSegments()
  }

  async forceWALWrite(): Promise<void> {
    if (this.buffer.isEmpty()) return

    const messages = this.buffer.drain()

    try {
      await this.wal.createSegment(messages)

      // Check if we should flush to R2
      if (this.wal.shouldFlush(this.config.walMaxSegments, this.config.walMaxBytes)) {
        await this.flush()
      }
    } catch (err) {
      // Rollback on error
      this.buffer.restore(messages)
      throw err
    }
  }

  // ---------------------------------------------------------------------------
  // Public API: R2 Flush Operations
  // ---------------------------------------------------------------------------

  async flush(): Promise<FlushResult> {
    const segments = this.wal.getSegments()
    const result = await this.r2.flush(segments, (id) => this.wal.getMessages(id))

    if (result.success && result.segmentsFlushed > 0) {
      const flushedIds = segments.slice(0, result.segmentsFlushed).map(s => s.id)
      await this.wal.deleteSegments(flushedIds)
      this.releaseBackpressure()
    }

    return result
  }

  async forceFlush(): Promise<FlushResult> {
    // Flush buffer to WAL first
    if (!this.buffer.isEmpty()) {
      await this.forceWALWrite()
    }

    return await this.flush()
  }

  getLastFlushTime(): number {
    return this.r2.getLastFlushTime()
  }

  // ---------------------------------------------------------------------------
  // Public API: Recovery
  // ---------------------------------------------------------------------------

  async recover(): Promise<RecoveryResult> {
    try {
      // Clean up incomplete uploads
      await this.r2.cleanupIncomplete()

      // Load WAL segments
      const segments = await this.wal.loadSegments()

      if (segments.length === 0) {
        return {
          success: true,
          walSegmentsRecovered: 0,
          messagesRecovered: 0,
          lastOffset: -1n,
        }
      }

      // Verify and count recovered messages
      const validSegments: WALSegment[] = []
      let messagesRecovered = 0
      let lastOffset = -1n

      for (const segment of segments) {
        try {
          const messages = await this.wal.getMessages(segment.id)
          if (messages && Array.isArray(messages)) {
            validSegments.push(segment)
            messagesRecovered += messages.length
            if (segment.endOffset > lastOffset) {
              lastOffset = segment.endOffset
            }
          }
        } catch {
          // Segment is corrupted, skip it
        }
      }

      this.wal.setSegments(validSegments)
      this.buffer.setNextOffset(lastOffset + 1n)

      return {
        success: validSegments.length === segments.length,
        walSegmentsRecovered: validSegments.length,
        messagesRecovered,
        lastOffset,
      }
    } catch (error) {
      return {
        success: false,
        walSegmentsRecovered: 0,
        messagesRecovered: 0,
        lastOffset: -1n,
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Public API: Metrics
  // ---------------------------------------------------------------------------

  getMetrics(): PipelineMetrics {
    return {
      bufferMessages: this.buffer.getSize(),
      bufferBytes: this.buffer.getBytes(),
      walSegments: this.wal.getCount(),
      walBytes: this.wal.getTotalSize(),
      totalFlushed: this.r2.getTotalFlushed(),
      lastFlushDuration: this.r2.getLastFlushDuration(),
      pendingFlush: this.isPendingFlush(),
    }
  }

  // ---------------------------------------------------------------------------
  // Public API: Lifecycle
  // ---------------------------------------------------------------------------

  async close(): Promise<void> {
    this.closed = true
    this.timers.stop()
  }

  // ---------------------------------------------------------------------------
  // Backpressure
  // ---------------------------------------------------------------------------

  private isPendingFlush(): boolean {
    const totalBytes = this.buffer.getBytes() + this.wal.getTotalSize()
    const threshold = this.config.maxPendingBytes * this.config.backpressureThreshold
    return totalBytes >= threshold
  }

  private async waitForBackpressure(): Promise<void> {
    const totalBytes = this.buffer.getBytes() + this.wal.getTotalSize()
    if (totalBytes < this.config.maxPendingBytes) {
      return
    }

    return new Promise<void>((resolve) => {
      this.backpressureResolvers.push(resolve)
    })
  }

  private releaseBackpressure(): void {
    const resolvers = this.backpressureResolvers
    this.backpressureResolvers = []
    for (const resolve of resolvers) {
      resolve()
    }
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Create a new Buffer-WAL-R2 pipeline.
 *
 * @param config - Partial configuration (defaults applied)
 * @param storage - Durable Object storage for WAL persistence
 * @param bucket - R2 bucket for final data storage
 * @param logger - Optional logger instance
 * @returns New pipeline instance
 *
 * @example Basic usage
 * ```typescript
 * const pipeline = createBufferWALR2Pipeline(
 *   { bufferMaxMessages: 1000 },
 *   ctx.storage,
 *   env.BUCKET
 * )
 * ```
 *
 * @example With topic and partition context
 * ```typescript
 * const pipeline = createBufferWALR2Pipeline(
 *   {
 *     bufferMaxMessages: 1000,
 *     topic: 'my-topic',
 *     partitionId: 3,
 *   },
 *   ctx.storage,
 *   env.BUCKET
 * )
 * ```
 */
export function createBufferWALR2Pipeline(
  config: Partial<PipelineConfig>,
  storage: DurableObjectStorage,
  bucket: R2Bucket,
  logger?: Logger,
): BufferWALR2Pipeline {
  return new BufferWALR2PipelineImpl(config, storage, bucket, logger)
}

/**
 * Create a new Buffer-WAL-R2 pipeline with sharded R2 buckets.
 *
 * Uses the partition ID to select the appropriate shard bucket,
 * distributing load across multiple R2 buckets.
 *
 * @param config - Partial configuration with required sharding, topic, and partitionId
 * @param storage - Durable Object storage for WAL persistence
 * @param env - Environment with sharded bucket bindings (R2_SHARD_0, R2_SHARD_1, etc.)
 * @param logger - Optional logger instance
 * @returns New pipeline instance
 *
 * @example
 * ```typescript
 * const pipeline = createShardedBufferWALR2Pipeline(
 *   {
 *     bufferMaxMessages: 1000,
 *     topic: 'my-topic',
 *     partitionId: 7,
 *     r2Sharding: {
 *       enabled: true,
 *       bucketCount: 4,
 *       bucketPrefix: 'kafkalake-shard',
 *     },
 *   },
 *   ctx.storage,
 *   env
 * )
 * ```
 */
export function createShardedBufferWALR2Pipeline(
  config: Partial<PipelineConfig> & {
    topic: string
    partitionId: number
    r2Sharding: R2ShardingConfig & { enabled: true }
  },
  storage: DurableObjectStorage,
  env: ShardedR2Env,
  logger?: Logger,
): BufferWALR2Pipeline {
  const bucket = getShardBucket(env, config.partitionId, config.r2Sharding)
  return new BufferWALR2PipelineImpl(config, storage, bucket, logger)
}

// Re-export sharding utilities for convenience
export {
  type R2ShardingConfig,
  type ShardedR2Env,
  getShardBucket,
  getShardIndex,
  getShardPath,
  getDataFilePath,
  getCommitMarkerPath,
  createShardingConfig,
  validateShardBuckets,
  getPartitionsForShard,
} from './r2-sharding.js'
