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
import type { QueryFilter } from '../types.js';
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
    key: string | Uint8Array | null;
    /** Message payload (any JSON-serializable value) */
    value: unknown;
    /** Timestamp in milliseconds (will be converted to nanoseconds) */
    timestamp: number;
    /** Optional message headers as key-value pairs */
    headers: Record<string, string>;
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
    offset: bigint;
    /** Message key (string, binary, or null) */
    key: string | Uint8Array | null;
    /** Deserialized message payload */
    value: unknown;
    /** Timestamp in nanoseconds */
    timestamp: bigint;
    /** Message headers */
    headers: Record<string, string>;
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
    topic: string;
    /** Lowest available offset (earliest message) */
    lowWatermark: bigint;
    /** Highest offset + 1 (next offset to be assigned) */
    highWatermark: bigint;
    /** Total number of messages in the topic */
    messageCount: bigint;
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
    startOffset: bigint;
    /** Ending offset (exclusive, optional) */
    endOffset?: bigint;
    /** Maximum number of messages to return */
    maxMessages: number;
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
    filter?: QueryFilter;
    /** Start offset (inclusive) */
    startOffset?: bigint;
    /** End offset (exclusive) */
    endOffset?: bigint;
    /** Maximum messages to return */
    limit?: number;
    /** Number of messages to skip */
    skip?: number;
    /** Columns to read (for projection pushdown) */
    columns?: string[];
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
    index: number;
    /** Number of rows in the row group */
    numRows: number;
    /** Total byte size of the row group */
    totalByteSize: number;
    /** Per-column statistics */
    columns: Record<string, ColumnStatistics>;
}
/**
 * Column statistics within a row group.
 *
 * Statistics are used by predicate pushdown to skip row groups
 * that cannot contain matching values.
 */
export interface ColumnStatistics {
    /** Minimum value in the column */
    min?: unknown;
    /** Maximum value in the column */
    max?: unknown;
    /** Number of null values */
    nullCount?: number;
    /** Estimated distinct count (may not be exact) */
    distinctCount?: number;
}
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
export declare class ParquetTopicStorage {
    private readonly basePath;
    private readonly kafkalakeDir;
    private readonly lockManager;
    /**
     * Creates a new ParquetTopicStorage instance.
     *
     * @param basePath - Base directory for storage (will create .kafkalake subdirectory)
     */
    constructor(basePath: string);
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
    append(topic: string, message: TopicMessage): Promise<bigint>;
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
    appendBatch(topic: string, messages: TopicMessage[]): Promise<bigint[]>;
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
    read(topic: string, options: ReadOptions): Promise<StoredMessage[]>;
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
    findWithFilter(topic: string, options?: FindWithFilterOptions): Promise<StoredMessage[]>;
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
    countWithFilter(topic: string, filter?: QueryFilter): Promise<number>;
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
    getMetadata(topic: string): Promise<TopicMetadata>;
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
    listTopics(): Promise<string[]>;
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
    getRowGroupStats(topic: string): Promise<RowGroupStatistics[]>;
    /**
     * Sanitize topic name for filesystem safety.
     * Replaces problematic characters with underscores.
     */
    private sanitizeTopicName;
    /**
     * Get the parquet file path for a topic.
     */
    private getTopicPath;
    /**
     * Ensure .kafkalake directory exists.
     */
    private ensureKafkalakeDir;
    /**
     * Read a file and convert to ArrayBuffer for hyparquet.
     * This is a common operation, so we extract it to reduce duplication.
     */
    private readFileAsArrayBuffer;
    /**
     * Acquire a lock for a topic (in-memory locking for concurrent operations).
     */
    private acquireLock;
    /**
     * Read existing messages from parquet file.
     */
    private readExistingMessages;
    /**
     * Write messages to parquet file with metadata.
     */
    private writeParquetFile;
    /**
     * Encode a key for storage (handles binary keys via base64).
     */
    private encodeKey;
    /**
     * Decode a key from storage (handles base64-encoded binary keys).
     */
    private decodeKey;
    /**
     * Convert a ParquetRow to StoredMessage format.
     */
    private convertRowToStoredMessage;
    /**
     * Convert a raw row from parquetReadObjects to StoredMessage.
     */
    private convertRawRowToStoredMessage;
    /**
     * Create empty metadata for a non-existent topic.
     */
    private createEmptyMetadata;
    /**
     * Apply offset range filter to messages.
     * Used as a safety measure when parquet statistics may not be available.
     */
    private applyOffsetRangeFilter;
}
//# sourceMappingURL=parquet-topic.d.ts.map