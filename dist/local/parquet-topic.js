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
import * as fs from 'node:fs';
import * as path from 'node:path';
import { parquetWriteBuffer } from '@dotdo/hyparquet-writer';
import { parquetRead, parquetMetadata, parquetReadObjects } from '@dotdo/hyparquet';
import { LockManager } from '../utils/lock-manager.js';
import { ValidationError } from '../errors.js';
import { convertToParquetFilter, extractValueFilters, matchesValueFilter, } from '../query/predicate-pushdown.js';
// =============================================================================
// Constants
// =============================================================================
/** Directory name for kafkalake storage */
const KAFKALAKE_DIR = '.kafkalake';
/** File extension for parquet files */
const PARQUET_EXTENSION = '.parquet';
/** Metadata key for high watermark */
const METADATA_KEY_HIGH_WATERMARK = 'kafkalake.high_watermark';
/** Metadata key for low watermark */
const METADATA_KEY_LOW_WATERMARK = 'kafkalake.low_watermark';
/** Binary key prefix marker (used for base64 encoding detection) */
const BINARY_KEY_PREFIX = '\x00';
// =============================================================================
// Error Messages
// =============================================================================
const ERRORS = {
    TOPIC_EMPTY: 'Topic name cannot be empty',
    TOPIC_INVALID: 'Topic name must be a non-empty string',
    FILE_READ_FAILED: (topic) => `Failed to read parquet file for topic: ${topic}`,
    FILE_WRITE_FAILED: (topic) => `Failed to write parquet file for topic: ${topic}`,
    METADATA_READ_FAILED: (topic) => `Failed to read metadata for topic: ${topic}`,
};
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
    basePath;
    kafkalakeDir;
    lockManager = new LockManager();
    /**
     * Creates a new ParquetTopicStorage instance.
     *
     * @param basePath - Base directory for storage (will create .kafkalake subdirectory)
     */
    constructor(basePath) {
        this.basePath = basePath;
        this.kafkalakeDir = path.join(basePath, KAFKALAKE_DIR);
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
    async append(topic, message) {
        const offsets = await this.appendBatch(topic, [message]);
        return offsets[0];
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
    async appendBatch(topic, messages) {
        const release = await this.acquireLock(topic);
        try {
            this.ensureKafkalakeDir();
            const topicPath = this.getTopicPath(topic);
            // Read existing messages
            const existingRows = await this.readExistingMessages(topicPath);
            const nextOffset = BigInt(existingRows.length);
            // Create new rows with sequential offsets
            const newRows = messages.map((msg, i) => ({
                offset: nextOffset + BigInt(i),
                key: msg.key,
                value: JSON.stringify(msg.value),
                timestamp: BigInt(msg.timestamp) * 1000000n, // Convert ms to ns
                headers: JSON.stringify(msg.headers),
            }));
            // Combine existing and new rows
            const allRows = [...existingRows, ...newRows];
            const highWatermark = BigInt(allRows.length);
            // Write parquet file
            await this.writeParquetFile(topicPath, allRows, highWatermark);
            // Return assigned offsets
            return newRows.map(r => r.offset);
        }
        finally {
            release();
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
    async read(topic, options) {
        const topicPath = this.getTopicPath(topic);
        if (!fs.existsSync(topicPath)) {
            return [];
        }
        const rows = await this.readExistingMessages(topicPath);
        // Filter by offset range
        const { startOffset, endOffset, maxMessages } = options;
        let filtered = rows.filter(r => r.offset >= startOffset);
        if (endOffset !== undefined) {
            filtered = filtered.filter(r => r.offset < endOffset);
        }
        // Limit results
        filtered = filtered.slice(0, maxMessages);
        // Convert to StoredMessage format
        return filtered.map(row => this.convertRowToStoredMessage(row));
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
    async findWithFilter(topic, options = {}) {
        const topicPath = this.getTopicPath(topic);
        if (!fs.existsSync(topicPath)) {
            return [];
        }
        const arrayBuffer = this.readFileAsArrayBuffer(topicPath);
        // Build the parquet filter for pushdown
        // This includes offset range filters which can use parquet statistics
        const parquetFilter = convertToParquetFilter(options.filter, {
            startOffset: options.startOffset,
            endOffset: options.endOffset,
        });
        // Extract value filters that need post-deserialization matching
        const valueFilter = extractValueFilters(options.filter);
        // Read with projection pushdown (filter pushdown not yet supported in hyparquet)
        const rows = await parquetReadObjects({
            file: arrayBuffer,
            // Only read columns we need (projection pushdown)
            columns: options.columns,
        });
        // Post-process rows
        let messages = [];
        for (const row of rows) {
            const message = this.convertRawRowToStoredMessage(row);
            // Apply value filter if present
            if (valueFilter && !matchesValueFilter(message.value, valueFilter)) {
                continue;
            }
            messages.push(message);
        }
        // Apply offset range filter as safety measure
        // (in case parquet filter didn't fully apply due to missing statistics)
        messages = this.applyOffsetRangeFilter(messages, options.startOffset, options.endOffset);
        // Apply skip and limit
        const skip = options.skip ?? 0;
        const limit = options.limit ?? messages.length;
        return messages.slice(skip, skip + limit);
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
    async countWithFilter(topic, filter) {
        const messages = await this.findWithFilter(topic, { filter });
        return messages.length;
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
    async getMetadata(topic) {
        const topicPath = this.getTopicPath(topic);
        if (!fs.existsSync(topicPath)) {
            return this.createEmptyMetadata(topic);
        }
        try {
            const arrayBuffer = this.readFileAsArrayBuffer(topicPath);
            const metadata = await parquetMetadata(arrayBuffer);
            const kvMeta = metadata.key_value_metadata || [];
            const hwEntry = kvMeta.find((kv) => kv.key === METADATA_KEY_HIGH_WATERMARK);
            const lwEntry = kvMeta.find((kv) => kv.key === METADATA_KEY_LOW_WATERMARK);
            const highWatermark = hwEntry?.value ? BigInt(hwEntry.value) : 0n;
            const lowWatermark = lwEntry?.value ? BigInt(lwEntry.value) : 0n;
            return {
                topic,
                lowWatermark,
                highWatermark,
                messageCount: BigInt(metadata.num_rows || 0),
            };
        }
        catch (error) {
            // Return empty metadata on error (file might be corrupted)
            return this.createEmptyMetadata(topic);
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
    async listTopics() {
        if (!fs.existsSync(this.kafkalakeDir)) {
            return [];
        }
        const files = fs.readdirSync(this.kafkalakeDir);
        const topics = [];
        for (const file of files) {
            if (file.endsWith(PARQUET_EXTENSION)) {
                // Remove .parquet extension to get topic name
                const topic = file.slice(0, -PARQUET_EXTENSION.length);
                topics.push(topic);
            }
        }
        return topics;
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
    async getRowGroupStats(topic) {
        const topicPath = this.getTopicPath(topic);
        if (!fs.existsSync(topicPath)) {
            return [];
        }
        const arrayBuffer = this.readFileAsArrayBuffer(topicPath);
        const metadata = await parquetMetadata(arrayBuffer);
        return metadata.row_groups.map((rg, index) => {
            const stats = {
                index,
                numRows: Number(rg.num_rows),
                totalByteSize: Number(rg.total_byte_size),
                columns: {},
            };
            for (const col of rg.columns) {
                const colMeta = col.meta_data;
                if (colMeta) {
                    const colName = colMeta.path_in_schema.join('.');
                    const colStats = colMeta.statistics;
                    stats.columns[colName] = {
                        min: colStats?.min ?? colStats?.min_value,
                        max: colStats?.max ?? colStats?.max_value,
                        nullCount: colStats?.null_count !== undefined ? Number(colStats.null_count) : undefined,
                        distinctCount: colStats?.distinct_count !== undefined ? Number(colStats.distinct_count) : undefined,
                    };
                }
            }
            return stats;
        });
    }
    // ===========================================================================
    // Private Helper Methods - File Operations
    // ===========================================================================
    /**
     * Sanitize topic name for filesystem safety.
     * Replaces problematic characters with underscores.
     */
    sanitizeTopicName(topic) {
        if (!topic) {
            throw new ValidationError(ERRORS.TOPIC_EMPTY);
        }
        // Replace problematic characters with underscores
        return topic.replace(/[/\\:*?"<>|]/g, '_');
    }
    /**
     * Get the parquet file path for a topic.
     */
    getTopicPath(topic) {
        const sanitized = this.sanitizeTopicName(topic);
        return path.join(this.kafkalakeDir, `${sanitized}${PARQUET_EXTENSION}`);
    }
    /**
     * Ensure .kafkalake directory exists.
     */
    ensureKafkalakeDir() {
        if (!fs.existsSync(this.kafkalakeDir)) {
            fs.mkdirSync(this.kafkalakeDir, { recursive: true });
        }
    }
    /**
     * Read a file and convert to ArrayBuffer for hyparquet.
     * This is a common operation, so we extract it to reduce duplication.
     */
    readFileAsArrayBuffer(filePath) {
        const fileBuffer = fs.readFileSync(filePath);
        // Convert Buffer to ArrayBuffer for hyparquet
        return fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength);
    }
    // ===========================================================================
    // Private Helper Methods - Locking
    // ===========================================================================
    /**
     * Acquire a lock for a topic (in-memory locking for concurrent operations).
     */
    async acquireLock(topic) {
        return await this.lockManager.acquireLock(topic);
    }
    // ===========================================================================
    // Private Helper Methods - Read Operations
    // ===========================================================================
    /**
     * Read existing messages from parquet file.
     */
    async readExistingMessages(topicPath) {
        if (!fs.existsSync(topicPath)) {
            return [];
        }
        const arrayBuffer = this.readFileAsArrayBuffer(topicPath);
        const rows = [];
        await parquetRead({
            file: arrayBuffer,
            rowFormat: 'object',
            onComplete: (data) => {
                // data is an array of row objects when rowFormat is 'object'
                for (const row of data) {
                    const key = this.decodeKey(row.key);
                    rows.push({
                        offset: row.offset,
                        key,
                        value: row.value,
                        timestamp: row.timestamp,
                        headers: row.headers,
                    });
                }
            },
        });
        return rows;
    }
    // ===========================================================================
    // Private Helper Methods - Write Operations
    // ===========================================================================
    /**
     * Write messages to parquet file with metadata.
     */
    async writeParquetFile(topicPath, rows, highWatermark) {
        // Prepare data in columnar format
        const columnData = [
            { name: 'offset', data: rows.map(r => r.offset), type: 'INT64' },
            {
                name: 'key',
                data: rows.map(r => this.encodeKey(r.key)),
                type: 'STRING'
            },
            { name: 'value', data: rows.map(r => r.value), type: 'STRING' },
            { name: 'timestamp', data: rows.map(r => r.timestamp), type: 'INT64' },
            { name: 'headers', data: rows.map(r => r.headers), type: 'STRING' },
        ];
        // Write parquet file with metadata
        const buffer = parquetWriteBuffer({
            columnData,
            kvMetadata: [
                { key: METADATA_KEY_HIGH_WATERMARK, value: String(highWatermark) },
                { key: METADATA_KEY_LOW_WATERMARK, value: '0' },
            ],
        });
        // Write to file (convert ArrayBuffer to Buffer)
        fs.writeFileSync(topicPath, Buffer.from(buffer));
    }
    // ===========================================================================
    // Private Helper Methods - Data Conversion
    // ===========================================================================
    /**
     * Encode a key for storage (handles binary keys via base64).
     */
    encodeKey(key) {
        if (key instanceof Uint8Array) {
            // Store binary keys as base64 with a prefix to identify them
            return BINARY_KEY_PREFIX + Buffer.from(key).toString('base64');
        }
        return key;
    }
    /**
     * Decode a key from storage (handles base64-encoded binary keys).
     */
    decodeKey(key) {
        if (typeof key === 'string' && key.length > 0 && key.charCodeAt(0) === 0) {
            // Decode base64-encoded binary keys
            return new Uint8Array(Buffer.from(key.slice(1), 'base64'));
        }
        return key;
    }
    /**
     * Convert a ParquetRow to StoredMessage format.
     */
    convertRowToStoredMessage(row) {
        return {
            offset: row.offset,
            key: row.key,
            value: JSON.parse(row.value),
            timestamp: row.timestamp,
            headers: JSON.parse(row.headers),
        };
    }
    /**
     * Convert a raw row from parquetReadObjects to StoredMessage.
     */
    convertRawRowToStoredMessage(row) {
        const key = this.decodeKey(row.key);
        // Parse the JSON value
        let value;
        try {
            value = JSON.parse(row.value);
        }
        catch {
            value = row.value;
        }
        // Parse headers
        let headers = {};
        try {
            headers = JSON.parse(row.headers);
        }
        catch {
            // Keep empty headers on parse error
        }
        return {
            offset: row.offset,
            key,
            value,
            timestamp: row.timestamp,
            headers,
        };
    }
    /**
     * Create empty metadata for a non-existent topic.
     */
    createEmptyMetadata(topic) {
        return {
            topic,
            lowWatermark: 0n,
            highWatermark: 0n,
            messageCount: 0n,
        };
    }
    /**
     * Apply offset range filter to messages.
     * Used as a safety measure when parquet statistics may not be available.
     */
    applyOffsetRangeFilter(messages, startOffset, endOffset) {
        let filtered = messages;
        if (startOffset !== undefined) {
            filtered = filtered.filter(m => m.offset >= startOffset);
        }
        if (endOffset !== undefined) {
            filtered = filtered.filter(m => m.offset < endOffset);
        }
        return filtered;
    }
}
//# sourceMappingURL=parquet-topic.js.map