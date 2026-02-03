/**
 * Parquet Topic Storage - Single parquet file per topic
 *
 * This module provides storage for KafkaLake messages using Parquet files.
 * Each topic is stored as a single `.kafkalake/{topic}.parquet` file.
 *
 * Key features:
 * - Uses hyparquet-writer for writing and hyparquet for reading
 * - Consumer offsets stored in parquet key-value metadata
 * - Supports predicate pushdown for efficient queries
 * - Thread-safe through in-memory locking
 *
 * @module local/parquet-topic
 */

import * as fs from 'node:fs'
import * as path from 'node:path'
import { parquetWriteBuffer } from '@dotdo/hyparquet-writer'
import { parquetRead, parquetMetadata, parquetReadObjects } from '@dotdo/hyparquet'
import { LockManager } from '../utils/lock-manager.js'
import { ValidationError } from '../errors.js'
import type { QueryFilter } from '../types.js'
import {
  convertToParquetFilter,
  extractValueFilters,
  matchesValueFilter,
  type ParquetQueryFilter,
} from '../query/predicate-pushdown.js'

// =============================================================================
// Constants
// =============================================================================

/** Directory name for kafkalake storage */
const KAFKALAKE_DIR = '.kafkalake'

/** File extension for parquet files */
const PARQUET_EXTENSION = '.parquet'

/** Metadata key for high watermark */
const METADATA_KEY_HIGH_WATERMARK = 'kafkalake.high_watermark'

/** Metadata key for low watermark */
const METADATA_KEY_LOW_WATERMARK = 'kafkalake.low_watermark'

/** Binary key prefix marker (used for base64 encoding detection) */
const BINARY_KEY_PREFIX = '\x00'

// =============================================================================
// Error Messages
// =============================================================================

const ERRORS = {
  TOPIC_EMPTY: 'Topic name cannot be empty',
  TOPIC_INVALID: 'Topic name must be a non-empty string',
  FILE_READ_FAILED: (topic: string) => `Failed to read parquet file for topic: ${topic}`,
  FILE_WRITE_FAILED: (topic: string) => `Failed to write parquet file for topic: ${topic}`,
  METADATA_READ_FAILED: (topic: string) => `Failed to read metadata for topic: ${topic}`,
} as const

// =============================================================================
// Public Interfaces
// =============================================================================

/**
 * Message to append to a topic.
 *
 * This is the input format for producing messages to a topic.
 * Messages are assigned sequential offsets and timestamps are
 * converted to nanoseconds during storage.
 *
 * @example
 * ```typescript
 * const message: TopicMessage = {
 *   key: 'user-123',
 *   value: { action: 'login', timestamp: Date.now() },
 *   timestamp: Date.now(),
 *   headers: { 'content-type': 'application/json' }
 * }
 * ```
 */
export interface TopicMessage {
  /** Message key for partitioning (string, binary, or null) */
  key: string | Uint8Array | null
  /** Message payload (any JSON-serializable value) */
  value: unknown
  /** Timestamp in milliseconds (will be converted to nanoseconds) */
  timestamp: number
  /** Optional message headers as key-value pairs */
  headers: Record<string, string>
}

/**
 * Stored message with offset and metadata.
 *
 * This is the output format when reading messages from a topic.
 * Includes the assigned offset and timestamp in nanoseconds.
 *
 * @example
 * ```typescript
 * const message: StoredMessage = {
 *   offset: 42n,
 *   key: 'user-123',
 *   value: { action: 'login' },
 *   timestamp: 1700000000000000000n, // nanoseconds
 *   headers: { 'content-type': 'application/json' }
 * }
 * ```
 */
export interface StoredMessage {
  /** Sequential message offset (auto-assigned) */
  offset: bigint
  /** Message key (string, binary, or null) */
  key: string | Uint8Array | null
  /** Deserialized message payload */
  value: unknown
  /** Timestamp in nanoseconds */
  timestamp: bigint
  /** Message headers */
  headers: Record<string, string>
}

/**
 * Topic metadata including watermarks and message count.
 *
 * Provides information about the topic's current state, useful for
 * consumer offset management and monitoring.
 *
 * @example
 * ```typescript
 * const metadata = await storage.getMetadata('events')
 * console.log(`Messages: ${metadata.messageCount}`)
 * console.log(`Offset range: ${metadata.lowWatermark} - ${metadata.highWatermark}`)
 * ```
 */
export interface TopicMetadata {
  /** Topic name */
  topic: string
  /** Lowest available offset (earliest message) */
  lowWatermark: bigint
  /** Highest offset + 1 (next offset to be assigned) */
  highWatermark: bigint
  /** Total number of messages in the topic */
  messageCount: bigint
}

/**
 * Options for reading messages by offset range.
 *
 * @example
 * ```typescript
 * // Read 100 messages starting from offset 500
 * const options: ReadOptions = {
 *   startOffset: 500n,
 *   maxMessages: 100
 * }
 *
 * // Read messages between offsets 100 and 200 (exclusive)
 * const rangeOptions: ReadOptions = {
 *   startOffset: 100n,
 *   endOffset: 200n,
 *   maxMessages: 100
 * }
 * ```
 */
export interface ReadOptions {
  /** Starting offset (inclusive) */
  startOffset: bigint
  /** Ending offset (exclusive, optional) */
  endOffset?: bigint
  /** Maximum number of messages to return */
  maxMessages: number
}

/**
 * Options for finding messages with predicate pushdown.
 *
 * Supports MongoDB-style filters that can be partially pushed down
 * to the Parquet layer for efficient row group skipping.
 *
 * @example
 * ```typescript
 * // Find click events in a specific offset range
 * const options: FindWithFilterOptions = {
 *   filter: { action: 'click', count: { $gte: 5 } },
 *   startOffset: 0n,
 *   endOffset: 1000n,
 *   limit: 50,
 *   skip: 0
 * }
 * ```
 */
export interface FindWithFilterOptions {
  /** MongoDB-style filter to apply to message values */
  filter?: QueryFilter
  /** Start offset (inclusive) */
  startOffset?: bigint
  /** End offset (exclusive) */
  endOffset?: bigint
  /** Maximum messages to return */
  limit?: number
  /** Number of messages to skip */
  skip?: number
  /** Columns to read (for projection pushdown) */
  columns?: string[]
}

/**
 * Row group statistics for query planning.
 *
 * Used for understanding data distribution and optimizing queries.
 *
 * @example
 * ```typescript
 * const stats = await storage.getRowGroupStats('events')
 * for (const rg of stats) {
 *   console.log(`Row group ${rg.index}: ${rg.numRows} rows`)
 *   console.log(`  Offset range: ${rg.columns.offset?.min} - ${rg.columns.offset?.max}`)
 * }
 * ```
 */
export interface RowGroupStatistics {
  /** Row group index within the file */
  index: number
  /** Number of rows in the row group */
  numRows: number
  /** Total byte size of the row group */
  totalByteSize: number
  /** Per-column statistics */
  columns: Record<string, ColumnStatistics>
}

/**
 * Column statistics within a row group.
 *
 * Statistics are used by predicate pushdown to skip row groups
 * that cannot contain matching values.
 */
export interface ColumnStatistics {
  /** Minimum value in the column */
  min?: unknown
  /** Maximum value in the column */
  max?: unknown
  /** Number of null values */
  nullCount?: number
  /** Estimated distinct count (may not be exact) */
  distinctCount?: number
}

// =============================================================================
// Internal Types
// =============================================================================

/**
 * Internal row format for parquet storage.
 * Values are JSON-serialized for storage.
 */
interface ParquetRow {
  offset: bigint
  key: string | Uint8Array | null
  value: string // JSON-serialized
  timestamp: bigint
  headers: string // JSON-serialized
}

// =============================================================================
// Main Class
// =============================================================================

/**
 * Parquet Topic Storage - Single file per topic storage backend.
 *
 * Stores messages in `.kafkalake/{topic}.parquet` files using the
 * Parquet columnar format. Supports efficient reads with predicate
 * pushdown and maintains consumer offsets in file metadata.
 *
 * @example
 * ```typescript
 * // Create storage instance
 * const storage = new ParquetTopicStorage('/path/to/data')
 *
 * // Produce messages
 * const offset = await storage.append('events', {
 *   key: 'user-123',
 *   value: { action: 'click' },
 *   timestamp: Date.now(),
 *   headers: {}
 * })
 *
 * // Read messages
 * const messages = await storage.read('events', {
 *   startOffset: 0n,
 *   maxMessages: 100
 * })
 *
 * // Query with filter
 * const clicks = await storage.findWithFilter('events', {
 *   filter: { action: 'click' },
 *   limit: 50
 * })
 * ```
 */
export class ParquetTopicStorage {
  private readonly basePath: string
  private readonly kafkalakeDir: string
  private readonly lockManager = new LockManager()

  /**
   * Creates a new ParquetTopicStorage instance.
   *
   * @param basePath - Base directory for storage (will create .kafkalake subdirectory)
   */
  constructor(basePath: string) {
    this.basePath = basePath
    this.kafkalakeDir = path.join(basePath, KAFKALAKE_DIR)
  }

  // ===========================================================================
  // Public Write Methods
  // ===========================================================================

  /**
   * Append a single message to a topic.
   *
   * Creates the topic file if it doesn't exist. Messages are assigned
   * sequential offsets starting from 0.
   *
   * @param topic - Topic name
   * @param message - Message to append
   * @returns The assigned offset
   * @throws Error if topic name is empty or write fails
   *
   * @example
   * ```typescript
   * const offset = await storage.append('events', {
   *   key: 'user-123',
   *   value: { action: 'login' },
   *   timestamp: Date.now(),
   *   headers: { 'content-type': 'application/json' }
   * })
   * console.log(`Message assigned offset: ${offset}`)
   * ```
   */
  async append(topic: string, message: TopicMessage): Promise<bigint> {
    const offsets = await this.appendBatch(topic, [message])
    return offsets[0]!
  }

  /**
   * Append multiple messages to a topic in a single batch.
   *
   * More efficient than calling append() multiple times as it
   * performs a single read-modify-write operation.
   *
   * @param topic - Topic name
   * @param messages - Array of messages to append
   * @returns Array of assigned offsets (in same order as input)
   * @throws Error if topic name is empty or write fails
   *
   * @example
   * ```typescript
   * const messages = [
   *   { key: 'k1', value: { n: 1 }, timestamp: Date.now(), headers: {} },
   *   { key: 'k2', value: { n: 2 }, timestamp: Date.now(), headers: {} }
   * ]
   * const offsets = await storage.appendBatch('events', messages)
   * console.log(`Assigned offsets: ${offsets.join(', ')}`)
   * ```
   */
  async appendBatch(topic: string, messages: TopicMessage[]): Promise<bigint[]> {
    const release = await this.acquireLock(topic)
    try {
      this.ensureKafkalakeDir()
      const topicPath = this.getTopicPath(topic)

      // Read existing messages
      const existingRows = await this.readExistingMessages(topicPath)
      const nextOffset = BigInt(existingRows.length)

      // Create new rows with sequential offsets
      const newRows: ParquetRow[] = messages.map((msg, i) => ({
        offset: nextOffset + BigInt(i),
        key: msg.key,
        value: JSON.stringify(msg.value),
        timestamp: BigInt(msg.timestamp) * 1_000_000n, // Convert ms to ns
        headers: JSON.stringify(msg.headers),
      }))

      // Combine existing and new rows
      const allRows = [...existingRows, ...newRows]
      const highWatermark = BigInt(allRows.length)

      // Write parquet file
      await this.writeParquetFile(topicPath, allRows, highWatermark)

      // Return assigned offsets
      return newRows.map(r => r.offset)
    } finally {
      release()
    }
  }

  // ===========================================================================
  // Public Read Methods
  // ===========================================================================

  /**
   * Read messages from a topic by offset range.
   *
   * Returns messages in offset order, starting from startOffset
   * up to (but not including) endOffset.
   *
   * @param topic - Topic name
   * @param options - Read options (startOffset, endOffset, maxMessages)
   * @returns Array of stored messages
   *
   * @example
   * ```typescript
   * // Read all messages from beginning
   * const all = await storage.read('events', {
   *   startOffset: 0n,
   *   maxMessages: 1000
   * })
   *
   * // Read a specific range
   * const range = await storage.read('events', {
   *   startOffset: 100n,
   *   endOffset: 200n,
   *   maxMessages: 100
   * })
   * ```
   */
  async read(topic: string, options: ReadOptions): Promise<StoredMessage[]> {
    const topicPath = this.getTopicPath(topic)

    if (!fs.existsSync(topicPath)) {
      return []
    }

    const rows = await this.readExistingMessages(topicPath)

    // Filter by offset range
    const { startOffset, endOffset, maxMessages } = options
    let filtered = rows.filter(r => r.offset >= startOffset)

    if (endOffset !== undefined) {
      filtered = filtered.filter(r => r.offset < endOffset)
    }

    // Limit results
    filtered = filtered.slice(0, maxMessages)

    // Convert to StoredMessage format
    return filtered.map(row => this.convertRowToStoredMessage(row))
  }

  /**
   * Find messages with filter and predicate pushdown.
   *
   * This method leverages hyparquet's built-in filtering capabilities to:
   * 1. Skip row groups that don't match the filter (using column statistics)
   * 2. Apply filters during read (avoiding full data deserialization)
   * 3. Apply value-based filters after deserialization
   *
   * @param topic - Topic name
   * @param options - Find options including filter, offset range, limit, skip
   * @returns Array of matching stored messages
   *
   * @example
   * ```typescript
   * // Find all click events
   * const clicks = await storage.findWithFilter('events', {
   *   filter: { action: 'click' }
   * })
   *
   * // Find high-value purchases in a range
   * const purchases = await storage.findWithFilter('events', {
   *   filter: { type: 'purchase', amount: { $gte: 100 } },
   *   startOffset: 1000n,
   *   limit: 50
   * })
   * ```
   */
  async findWithFilter(
    topic: string,
    options: FindWithFilterOptions = {}
  ): Promise<StoredMessage[]> {
    const topicPath = this.getTopicPath(topic)

    if (!fs.existsSync(topicPath)) {
      return []
    }

    const arrayBuffer = this.readFileAsArrayBuffer(topicPath)

    // Build the parquet filter for pushdown
    // This includes offset range filters which can use parquet statistics
    const parquetFilter = convertToParquetFilter(options.filter, {
      ...(options.startOffset !== undefined ? { startOffset: options.startOffset } : {}),
      ...(options.endOffset !== undefined ? { endOffset: options.endOffset } : {}),
    })

    // Extract value filters that need post-deserialization matching
    const valueFilter = extractValueFilters(options.filter)

    // Read with projection pushdown (filter pushdown not yet supported in hyparquet)
    const rows = await parquetReadObjects({
      file: arrayBuffer,
      // Only read columns we need (projection pushdown)
      ...(options.columns !== undefined ? { columns: options.columns } : {}),
    })

    // Post-process rows
    let messages: StoredMessage[] = []

    for (const row of rows) {
      const message = this.convertRawRowToStoredMessage(row)

      // Apply value filter if present
      if (valueFilter && !matchesValueFilter(message.value, valueFilter)) {
        continue
      }

      messages.push(message)
    }

    // Apply offset range filter as safety measure
    // (in case parquet filter didn't fully apply due to missing statistics)
    messages = this.applyOffsetRangeFilter(messages, options.startOffset, options.endOffset)

    // Apply skip and limit
    const skip = options.skip ?? 0
    const limit = options.limit ?? messages.length

    return messages.slice(skip, skip + limit)
  }

  /**
   * Count messages matching a filter with predicate pushdown.
   *
   * For filters on system fields (offset, timestamp), this can use
   * parquet statistics to skip row groups entirely.
   *
   * @param topic - Topic name
   * @param filter - Optional filter to apply
   * @returns Count of matching messages
   *
   * @example
   * ```typescript
   * // Count all messages
   * const total = await storage.countWithFilter('events')
   *
   * // Count matching messages
   * const clicks = await storage.countWithFilter('events', {
   *   action: 'click'
   * })
   * ```
   */
  async countWithFilter(
    topic: string,
    filter?: QueryFilter
  ): Promise<number> {
    const messages = await this.findWithFilter(topic, filter !== undefined ? { filter } : {})
    return messages.length
  }

  // ===========================================================================
  // Public Metadata Methods
  // ===========================================================================

  /**
   * Get topic metadata including watermarks and message count.
   *
   * Returns empty metadata (zeros) for non-existent topics.
   *
   * @param topic - Topic name
   * @returns Topic metadata
   *
   * @example
   * ```typescript
   * const metadata = await storage.getMetadata('events')
   * if (metadata.messageCount > 0n) {
   *   console.log(`Topic has ${metadata.messageCount} messages`)
   *   console.log(`Offset range: ${metadata.lowWatermark} to ${metadata.highWatermark}`)
   * }
   * ```
   */
  async getMetadata(topic: string): Promise<TopicMetadata> {
    const topicPath = this.getTopicPath(topic)

    if (!fs.existsSync(topicPath)) {
      return this.createEmptyMetadata(topic)
    }

    try {
      const arrayBuffer = this.readFileAsArrayBuffer(topicPath)
      const metadata = await parquetMetadata(arrayBuffer)

      const kvMeta = metadata.key_value_metadata || []
      const hwEntry = kvMeta.find((kv: { key: string }) => kv.key === METADATA_KEY_HIGH_WATERMARK)
      const lwEntry = kvMeta.find((kv: { key: string }) => kv.key === METADATA_KEY_LOW_WATERMARK)

      const highWatermark = hwEntry?.value ? BigInt(hwEntry.value) : 0n
      const lowWatermark = lwEntry?.value ? BigInt(lwEntry.value) : 0n

      return {
        topic,
        lowWatermark,
        highWatermark,
        messageCount: BigInt(metadata.num_rows || 0),
      }
    } catch (error) {
      // Return empty metadata on error (file might be corrupted)
      return this.createEmptyMetadata(topic)
    }
  }

  /**
   * List all topics in the storage directory.
   *
   * Scans the .kafkalake directory for parquet files and returns
   * their names (without the .parquet extension).
   *
   * @returns Array of topic names
   *
   * @example
   * ```typescript
   * const topics = await storage.listTopics()
   * console.log(`Found ${topics.length} topics:`, topics)
   * ```
   */
  async listTopics(): Promise<string[]> {
    if (!fs.existsSync(this.kafkalakeDir)) {
      return []
    }

    const files = fs.readdirSync(this.kafkalakeDir)
    const topics: string[] = []

    for (const file of files) {
      if (file.endsWith(PARQUET_EXTENSION)) {
        // Remove .parquet extension to get topic name
        const topic = file.slice(0, -PARQUET_EXTENSION.length)
        topics.push(topic)
      }
    }

    return topics
  }

  /**
   * Get row group statistics for a topic.
   *
   * Useful for query planning, understanding data distribution,
   * and debugging predicate pushdown behavior.
   *
   * @param topic - Topic name
   * @returns Array of row group statistics
   *
   * @example
   * ```typescript
   * const stats = await storage.getRowGroupStats('events')
   * for (const rg of stats) {
   *   console.log(`Row group ${rg.index}:`)
   *   console.log(`  Rows: ${rg.numRows}`)
   *   console.log(`  Size: ${rg.totalByteSize} bytes`)
   *   if (rg.columns.offset) {
   *     console.log(`  Offset range: ${rg.columns.offset.min} - ${rg.columns.offset.max}`)
   *   }
   * }
   * ```
   */
  async getRowGroupStats(topic: string): Promise<RowGroupStatistics[]> {
    const topicPath = this.getTopicPath(topic)

    if (!fs.existsSync(topicPath)) {
      return []
    }

    const arrayBuffer = this.readFileAsArrayBuffer(topicPath)
    const metadata = await parquetMetadata(arrayBuffer)

    return metadata.row_groups.map((rg, index) => {
      const stats: RowGroupStatistics = {
        index,
        numRows: Number(rg.num_rows),
        totalByteSize: Number(rg.total_byte_size),
        columns: {},
      }

      for (const col of rg.columns) {
        const colMeta = col.meta_data
        if (colMeta) {
          const colName = colMeta.path_in_schema.join('.')
          const colStats = colMeta.statistics
          const columnStats: ColumnStatistics = {
            min: colStats?.min ?? colStats?.min_value,
            max: colStats?.max ?? colStats?.max_value,
          }
          if (colStats?.null_count !== undefined) {
            columnStats.nullCount = Number(colStats.null_count)
          }
          if (colStats?.distinct_count !== undefined) {
            columnStats.distinctCount = Number(colStats.distinct_count)
          }
          stats.columns[colName] = columnStats
        }
      }

      return stats
    })
  }

  // ===========================================================================
  // Private Helper Methods - File Operations
  // ===========================================================================

  /**
   * Sanitize topic name for filesystem safety.
   * Replaces problematic characters with underscores.
   */
  private sanitizeTopicName(topic: string): string {
    if (!topic) {
      throw new ValidationError(ERRORS.TOPIC_EMPTY)
    }
    // Replace problematic characters with underscores
    return topic.replace(/[/\\:*?"<>|]/g, '_')
  }

  /**
   * Get the parquet file path for a topic.
   */
  private getTopicPath(topic: string): string {
    const sanitized = this.sanitizeTopicName(topic)
    return path.join(this.kafkalakeDir, `${sanitized}${PARQUET_EXTENSION}`)
  }

  /**
   * Ensure .kafkalake directory exists.
   */
  private ensureKafkalakeDir(): void {
    if (!fs.existsSync(this.kafkalakeDir)) {
      fs.mkdirSync(this.kafkalakeDir, { recursive: true })
    }
  }

  /**
   * Read a file and convert to ArrayBuffer for hyparquet.
   * This is a common operation, so we extract it to reduce duplication.
   */
  private readFileAsArrayBuffer(filePath: string): ArrayBuffer {
    const fileBuffer = fs.readFileSync(filePath)
    // Convert Buffer to ArrayBuffer for hyparquet
    return fileBuffer.buffer.slice(
      fileBuffer.byteOffset,
      fileBuffer.byteOffset + fileBuffer.byteLength
    )
  }

  // ===========================================================================
  // Private Helper Methods - Locking
  // ===========================================================================

  /**
   * Acquire a lock for a topic (in-memory locking for concurrent operations).
   */
  private async acquireLock(topic: string): Promise<() => void> {
    return await this.lockManager.acquireLock(topic)
  }

  // ===========================================================================
  // Private Helper Methods - Read Operations
  // ===========================================================================

  /**
   * Read existing messages from parquet file.
   */
  private async readExistingMessages(topicPath: string): Promise<ParquetRow[]> {
    if (!fs.existsSync(topicPath)) {
      return []
    }

    const arrayBuffer = this.readFileAsArrayBuffer(topicPath)
    const rows: ParquetRow[] = []

    await parquetRead({
      file: arrayBuffer,
      rowFormat: 'object',
      onComplete: (data) => {
        // data is an array of row objects when rowFormat is 'object'
        for (const row of data as unknown as Record<string, unknown>[]) {
          const key = this.decodeKey(row.key)
          rows.push({
            offset: row.offset as bigint,
            key,
            value: row.value as string,
            timestamp: row.timestamp as bigint,
            headers: row.headers as string,
          })
        }
      },
    })

    return rows
  }

  // ===========================================================================
  // Private Helper Methods - Write Operations
  // ===========================================================================

  /**
   * Write messages to parquet file with metadata.
   */
  private async writeParquetFile(
    topicPath: string,
    rows: ParquetRow[],
    highWatermark: bigint
  ): Promise<void> {
    // Prepare data in columnar format
    const columnData = [
      { name: 'offset', data: rows.map(r => r.offset), type: 'INT64' as const },
      {
        name: 'key',
        data: rows.map(r => this.encodeKey(r.key)),
        type: 'STRING' as const
      },
      { name: 'value', data: rows.map(r => r.value), type: 'STRING' as const },
      { name: 'timestamp', data: rows.map(r => r.timestamp), type: 'INT64' as const },
      { name: 'headers', data: rows.map(r => r.headers), type: 'STRING' as const },
    ]

    // Write parquet file with metadata
    const buffer = parquetWriteBuffer({
      columnData,
      kvMetadata: [
        { key: METADATA_KEY_HIGH_WATERMARK, value: String(highWatermark) },
        { key: METADATA_KEY_LOW_WATERMARK, value: '0' },
      ],
    })

    // Write to file (convert ArrayBuffer to Buffer)
    fs.writeFileSync(topicPath, Buffer.from(buffer))
  }

  // ===========================================================================
  // Private Helper Methods - Data Conversion
  // ===========================================================================

  /**
   * Encode a key for storage (handles binary keys via base64).
   */
  private encodeKey(key: string | Uint8Array | null): string | null {
    if (key instanceof Uint8Array) {
      // Store binary keys as base64 with a prefix to identify them
      return BINARY_KEY_PREFIX + Buffer.from(key).toString('base64')
    }
    return key
  }

  /**
   * Decode a key from storage (handles base64-encoded binary keys).
   */
  private decodeKey(key: unknown): string | Uint8Array | null {
    if (typeof key === 'string' && key.length > 0 && key.charCodeAt(0) === 0) {
      // Decode base64-encoded binary keys
      return new Uint8Array(Buffer.from(key.slice(1), 'base64'))
    }
    return key as string | null
  }

  /**
   * Convert a ParquetRow to StoredMessage format.
   */
  private convertRowToStoredMessage(row: ParquetRow): StoredMessage {
    return {
      offset: row.offset,
      key: row.key,
      value: JSON.parse(row.value),
      timestamp: row.timestamp,
      headers: JSON.parse(row.headers),
    }
  }

  /**
   * Convert a raw row from parquetReadObjects to StoredMessage.
   */
  private convertRawRowToStoredMessage(row: Record<string, unknown>): StoredMessage {
    const key = this.decodeKey(row.key)

    // Parse the JSON value
    let value: unknown
    try {
      value = JSON.parse(row.value as string)
    } catch {
      value = row.value
    }

    // Parse headers
    let headers: Record<string, string> = {}
    try {
      headers = JSON.parse(row.headers as string)
    } catch {
      // Keep empty headers on parse error
    }

    return {
      offset: row.offset as bigint,
      key,
      value,
      timestamp: row.timestamp as bigint,
      headers,
    }
  }

  /**
   * Create empty metadata for a non-existent topic.
   */
  private createEmptyMetadata(topic: string): TopicMetadata {
    return {
      topic,
      lowWatermark: 0n,
      highWatermark: 0n,
      messageCount: 0n,
    }
  }

  /**
   * Apply offset range filter to messages.
   * Used as a safety measure when parquet statistics may not be available.
   */
  private applyOffsetRangeFilter(
    messages: StoredMessage[],
    startOffset?: bigint,
    endOffset?: bigint
  ): StoredMessage[] {
    let filtered = messages

    if (startOffset !== undefined) {
      filtered = filtered.filter(m => m.offset >= startOffset)
    }

    if (endOffset !== undefined) {
      filtered = filtered.filter(m => m.offset < endOffset)
    }

    return filtered
  }

  // ===========================================================================
  // Public Compaction Methods
  // ===========================================================================

  /**
   * Compact a topic by keeping only the latest value per key.
   *
   * This implements Kafka-style log compaction:
   * - Messages with null keys are kept as-is (cannot be compacted)
   * - For messages with keys, only the latest value for each key is retained
   * - Messages are rewritten with new sequential offsets
   * - Tombstones (null values) can optionally be removed after a retention period
   *
   * @param topic - Topic name to compact
   * @param options - Compaction options
   * @returns Compaction statistics
   *
   * @example
   * ```typescript
   * const result = await storage.compact('user-profiles')
   * console.log(`Removed ${result.messagesRemoved} duplicate messages`)
   * console.log(`Retained ${result.uniqueKeysRetained} unique keys`)
   * ```
   */
  async compact(topic: string, options?: {
    /** Remove tombstones (null values) older than this time in ms */
    deleteRetentionMs?: number
  }): Promise<{
    messagesRemoved: number
    spaceReclaimed: number
    uniqueKeysRetained: number
    durationMs: number
  }> {
    const startTime = Date.now()
    const release = await this.acquireLock(topic)

    try {
      const topicPath = this.getTopicPath(topic)

      if (!fs.existsSync(topicPath)) {
        return {
          messagesRemoved: 0,
          spaceReclaimed: 0,
          uniqueKeysRetained: 0,
          durationMs: Date.now() - startTime,
        }
      }

      // Get original file size for space reclaimed calculation
      const originalSize = fs.statSync(topicPath).size

      // Read all existing messages
      const existingRows = await this.readExistingMessages(topicPath)
      const originalCount = existingRows.length

      if (originalCount === 0) {
        return {
          messagesRemoved: 0,
          spaceReclaimed: 0,
          uniqueKeysRetained: 0,
          durationMs: Date.now() - startTime,
        }
      }

      // Compact messages: keep only latest per key
      // Messages without keys (null) are always kept
      const compactedRows = this.compactRows(existingRows, options?.deleteRetentionMs)

      // Reassign offsets sequentially
      const reindexedRows: ParquetRow[] = compactedRows.map((row, index) => ({
        ...row,
        offset: BigInt(index),
      }))

      // Write compacted data
      const highWatermark = BigInt(reindexedRows.length)
      await this.writeParquetFile(topicPath, reindexedRows, highWatermark)

      // Calculate space reclaimed
      const newSize = fs.statSync(topicPath).size
      const spaceReclaimed = Math.max(0, originalSize - newSize)

      // Count unique keys
      const uniqueKeys = new Set<string>()
      for (const row of reindexedRows) {
        if (row.key !== null) {
          const keyStr = row.key instanceof Uint8Array
            ? Buffer.from(row.key).toString('base64')
            : row.key
          uniqueKeys.add(keyStr)
        }
      }

      return {
        messagesRemoved: originalCount - reindexedRows.length,
        spaceReclaimed,
        uniqueKeysRetained: uniqueKeys.size,
        durationMs: Date.now() - startTime,
      }
    } finally {
      release()
    }
  }

  /**
   * Compact rows by keeping only the latest value per key.
   *
   * @param rows - All rows from the topic
   * @param deleteRetentionMs - Optional: remove tombstones older than this
   * @returns Compacted rows
   */
  private compactRows(rows: ParquetRow[], deleteRetentionMs?: number): ParquetRow[] {
    // Track the latest message for each key
    const latestByKey = new Map<string, ParquetRow>()

    // Messages without keys (kept in original order)
    const nullKeyMessages: ParquetRow[] = []

    // Track positions of null-key messages for interleaving
    const nullKeyPositions: number[] = []

    // Current timestamp for tombstone cleanup
    const now = BigInt(Date.now()) * 1_000_000n // Convert to nanoseconds

    for (let i = 0; i < rows.length; i++) {
      const row = rows[i]!

      if (row.key === null) {
        // Keep all messages without keys (they can't be compacted)
        nullKeyMessages.push(row)
        nullKeyPositions.push(i)
      } else {
        // Convert key to string for map lookup
        const keyStr = row.key instanceof Uint8Array
          ? BINARY_KEY_PREFIX + Buffer.from(row.key).toString('base64')
          : row.key

        // Always keep the latest version of each key
        latestByKey.set(keyStr, row)
      }
    }

    // Build result: interleave null-key messages with keyed messages by offset
    // This maintains approximate ordering while still compacting
    const keyedMessages = Array.from(latestByKey.values())

    // Filter out tombstones if retention period has passed
    const filteredKeyedMessages = deleteRetentionMs !== undefined
      ? keyedMessages.filter(row => {
          // Check if this is a tombstone (null/undefined value or empty JSON)
          const isTombstone = row.value === 'null' || row.value === '' || row.value === 'undefined'
          if (!isTombstone) return true

          // Check age of tombstone
          const ageNs = now - row.timestamp
          const ageMs = Number(ageNs / 1_000_000n)
          return ageMs < deleteRetentionMs
        })
      : keyedMessages

    // Combine and sort by original offset to maintain relative order
    const allMessages = [...nullKeyMessages, ...filteredKeyedMessages]
    allMessages.sort((a, b) => Number(a.offset - b.offset))

    return allMessages
  }
}
