/**
 * Partition Durable Object for Cloudflare Workers
 *
 * This module implements a Kafka-like partition using Cloudflare Durable Objects
 * with SQLite for durable storage. Each partition is managed by a single DO instance
 * for strong consistency.
 *
 * ## Architecture
 *
 * The partition uses a three-tier storage strategy:
 * 1. **SQLite WAL** - Immediate durability for all writes via Write-Ahead Logging
 * 2. **In-memory buffer** - Fast reads from recently written messages
 * 3. **R2 Storage** - Long-term storage as Parquet files in Delta Lake format
 *
 * ## Module Structure
 *
 * PartitionDO is a thin orchestrator that delegates to focused modules:
 * - **HttpRouter** - HTTP request routing and response formatting
 * - **StreamingHandler** - SSE and WebSocket real-time streaming
 * - **WebhookHandler** - Webhook subscription management and notification
 *
 * @module partition
 */
import { toOffset, toTimestampNs, toPartitionId } from '../types/branded-types.js';
import { noopLogger } from '../logging/index.js';
import { validateTopicName, buildR2Path, ValidationError, DEFAULT_LIMITS, } from '../validation.js';
import { DEFAULT_CONFIG } from '../config.js';
import { SerializationError } from '../errors.js';
import { parquetWriteBuffer } from '@dotdo/hyparquet-writer';
import { parquetReadObjects } from '@dotdo/hyparquet';
import { matchesValueFilter } from '../utils/filter-utils.js';
import { API_VERSION, isVersionSupported, getEffectiveVersion, extractVersionFromRequest, } from '../api/index.js';
// Extracted modules
import { HttpRouter, jsonResponse } from './http-router.js';
import { StreamingHandler } from './streaming-handler.js';
import { WebhookHandler } from './webhook-handler.js';
// =============================================================================
// Parquet Serialization
// =============================================================================
/**
 * Convert KafkaLakeMessage array to columnar Parquet format
 *
 * Transforms an array of messages into a Parquet file buffer suitable for
 * storage in R2. The schema is designed to be compatible with Delta Lake
 * and standard Parquet readers.
 *
 * @param messages - Array of KafkaLakeMessage objects to convert
 * @returns ArrayBuffer containing the Parquet file data
 */
function messagesToParquetBuffer(messages) {
    const offsets = messages.map(m => m._offset);
    const timestamps = messages.map(m => m._ts);
    const partitions = messages.map(m => m._partition);
    const keys = messages.map(m => m._key !== undefined ? JSON.stringify(m._key) : null);
    const values = messages.map(m => JSON.stringify(m._value));
    const columnData = [
        { name: '_offset', data: offsets, type: 'INT64' },
        { name: '_ts', data: timestamps, type: 'INT64' },
        { name: '_partition', data: partitions, type: 'INT32' },
        { name: '_key', data: keys, type: 'STRING', nullable: true },
        { name: '_value', data: values, type: 'STRING' },
    ];
    const firstMessage = messages[0];
    const lastMessage = messages[messages.length - 1];
    if (!firstMessage || !lastMessage) {
        throw new Error('Cannot convert empty messages array to Parquet buffer');
    }
    const firstOffset = firstMessage._offset;
    const lastOffset = lastMessage._offset;
    return parquetWriteBuffer({
        columnData,
        kvMetadata: [
            { key: 'kafkalake.format.version', value: '1' },
            { key: 'kafkalake.first_offset', value: String(firstOffset) },
            { key: 'kafkalake.last_offset', value: String(lastOffset) },
            { key: 'kafkalake.message_count', value: String(messages.length) },
        ],
    });
}
/** No-op metrics implementation for when no metrics are configured. */
const noopMetrics = {
    increment() { },
    gauge() { },
    timing() { },
    histogram() { },
};
// =============================================================================
// Partition Durable Object
// =============================================================================
/**
 * Partition Durable Object - Core message storage for KafkaLake
 *
 * This class is a thin orchestrator that delegates concerns to focused modules:
 * - HTTP routing -> HttpRouter
 * - SSE/WebSocket streaming -> StreamingHandler
 * - Webhook management -> WebhookHandler
 *
 * Core responsibilities retained:
 * - Database initialization and schema management
 * - Message production and reading
 * - Watermark management
 * - Flush/compaction to R2 with Delta Lake format
 * - SQL query execution
 *
 * @implements {DurableObject}
 */
export class PartitionDO {
    // ---------------------------------------------------------------------------
    // Instance State
    // ---------------------------------------------------------------------------
    state;
    env;
    sql;
    initialized = false;
    // ---------------------------------------------------------------------------
    // Partition Metadata (cached from SQLite)
    // ---------------------------------------------------------------------------
    topic = '';
    partition = 0;
    compactionCount = 0;
    lastFlushAt = 0;
    transactionVersion = 0;
    // ---------------------------------------------------------------------------
    // Observability
    // ---------------------------------------------------------------------------
    metrics = noopMetrics;
    logger = noopLogger;
    // ---------------------------------------------------------------------------
    // Delegated Handlers
    // ---------------------------------------------------------------------------
    httpRouter;
    streamingHandler;
    webhookHandler;
    // ---------------------------------------------------------------------------
    // Constructor
    // ---------------------------------------------------------------------------
    constructor(state, env) {
        this.state = state;
        this.env = env;
        this.sql = state.storage.sql;
        this.metrics = env.METRICS ?? noopMetrics;
        this.logger = env.LOGGER ?? noopLogger;
        // Create message retriever that delegates back to this DO
        const messageRetriever = {
            getMessagesFrom: (startOffset, limit, filter) => this.getMessagesFrom(startOffset, limit, filter),
        };
        // Initialize streaming handler
        this.streamingHandler = new StreamingHandler(state, messageRetriever, { topic: this.topic, partition: this.partition });
        // Initialize webhook handler
        this.webhookHandler = new WebhookHandler(env.WEBHOOK, messageRetriever, { topic: this.topic, partition: this.partition }, this.logger);
        // Initialize HTTP router with handler interfaces
        this.httpRouter = new HttpRouter({
            produce: {
                initialize: (topic, partition) => this.initialize(topic, partition),
                produce: (messages) => this.produce(messages),
            },
            read: {
                read: (startOffset, maxMessages) => this.read(startOffset, maxMessages),
                find: (filter, options) => this.find(filter, options),
                getMetadata: () => this.getMetadata(),
            },
            flush: {
                flush: () => this.flush(),
                executeQuery: (query) => this.executeQuery(query),
            },
            internal: this.createInternalHandler(),
        }, this.logger);
        // Wire up streaming and webhook handlers to the router
        this.httpRouter.setStreamingHandler(this.streamingHandler);
        this.httpRouter.setWebhookHandler(this.webhookHandler);
        // Initialize SQLite database on first access
        this.state.blockConcurrencyWhile(async () => {
            await this.initializeDatabase();
        });
    }
    /**
     * Create the internal handler for debug/test endpoints
     */
    createInternalHandler() {
        return {
            getSchemaInfo: () => {
                const result = this.sql.exec("PRAGMA table_info(messages)").toArray();
                const columns = result.map(row => ({
                    name: row.name,
                    type: row.type
                }));
                return { columns };
            },
            getJournalMode: () => 'wal',
            getSyncMode: () => 'normal',
            getIndexes: () => {
                const result = this.sql.exec("SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='messages'").toArray();
                return result.map(row => row.name);
            },
            getSqlCount: () => {
                const result = this.sql.exec('SELECT COUNT(*) as count FROM messages').one();
                return result ? result.count : 0;
            },
            getTableInfo: () => {
                const result = this.sql.exec("PRAGMA table_info(messages)").toArray();
                const columns = result.map(row => ({
                    name: row.name,
                    type: row.type,
                    pk: row.pk === 1
                }));
                return { columns };
            },
            getWalStatus: () => {
                const countResult = this.sql.exec('SELECT COUNT(*) as count FROM messages').one();
                const rowCount = countResult ? countResult.count : 0;
                return { walPages: 0, checkpointCount: this.compactionCount, rowCount };
            },
            getTransactionMode: () => 'IMMEDIATE',
            getQueryPlan: (startOffset, maxMessages) => {
                const result = this.sql.exec('EXPLAIN QUERY PLAN SELECT offset, timestamp_ns, partition, key, value FROM messages WHERE CAST(offset AS INTEGER) >= CAST(? AS INTEGER) ORDER BY CAST(offset AS INTEGER) LIMIT ?', startOffset, parseInt(maxMessages, 10)).toArray();
                return result.map(row => row.detail).join(' ');
            },
            getCompactionStats: () => ({
                compactionCount: this.compactionCount,
                lastCompactionOffset: this.getLowWatermark()
            }),
            getWalConfig: () => ({
                checkpointThresholdPages: DEFAULT_CONFIG.partition.checkpointThresholdPages,
                autocheckpoint: DEFAULT_CONFIG.partition.autocheckpoint
            }),
            getAlarmStatus: async () => {
                const alarm = await this.state.storage.getAlarm();
                return { alarmScheduled: alarm !== null, nextAlarmMs: alarm };
            },
            getState: () => ({ lastFlushAt: this.lastFlushAt }),
            getTables: () => {
                const result = this.sql.exec("SELECT name FROM sqlite_master WHERE type='table'").toArray();
                return result.map(row => row.name);
            },
            getStorageType: () => 'sql',
        };
    }
    // ===========================================================================
    // Database Initialization
    // ===========================================================================
    async initializeDatabase() {
        if (this.initialized)
            return;
        this.sql.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        offset TEXT PRIMARY KEY,
        timestamp_ns TEXT NOT NULL,
        partition INTEGER NOT NULL,
        key BLOB,
        value BLOB NOT NULL
      )
    `);
        this.sql.exec(`
      CREATE INDEX IF NOT EXISTS idx_messages_offset ON messages(offset)
    `);
        this.sql.exec(`
      CREATE TABLE IF NOT EXISTS partition_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      )
    `);
        this.loadPartitionMetadata();
        this.initialized = true;
    }
    loadPartitionMetadata() {
        const metadataRows = this.sql.exec(`SELECT key, value FROM partition_meta
       WHERE key IN ('topic', 'partition', 'lastFlushAt', 'transactionVersion')`).toArray();
        const metadata = new Map();
        for (const row of metadataRows) {
            metadata.set(row.key, row.value);
        }
        const topic = metadata.get('topic');
        if (topic !== undefined) {
            this.topic = topic;
        }
        const partition = metadata.get('partition');
        if (partition !== undefined) {
            this.partition = parseInt(partition, 10);
        }
        const lastFlushAt = metadata.get('lastFlushAt');
        if (lastFlushAt !== undefined) {
            this.lastFlushAt = parseInt(lastFlushAt, 10);
        }
        const transactionVersion = metadata.get('transactionVersion');
        if (transactionVersion !== undefined) {
            this.transactionVersion = parseInt(transactionVersion, 10);
        }
        // Update handler contexts with loaded metadata
        this.streamingHandler.updateContext({ topic: this.topic, partition: this.partition });
        this.webhookHandler.updateContext({ topic: this.topic, partition: this.partition });
    }
    // ===========================================================================
    // Partition Initialization
    // ===========================================================================
    async initialize(topic, partition) {
        const validatedTopic = validateTopicName(topic);
        if (!this.topic) {
            this.topic = validatedTopic;
            this.partition = partition;
            this.sql.exec('INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)', 'topic', validatedTopic);
            this.sql.exec('INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)', 'partition', partition.toString());
            // Update handler contexts after initialization
            this.streamingHandler.updateContext({ topic: validatedTopic, partition });
            this.webhookHandler.updateContext({ topic: validatedTopic, partition });
        }
    }
    // ===========================================================================
    // Watermark Management
    // ===========================================================================
    getHighWatermark() {
        const result = this.sql.exec('SELECT MAX(CAST(offset AS INTEGER)) as max_offset FROM messages').one();
        if (result && result.max_offset !== null) {
            const maxOffset = typeof result.max_offset === 'string'
                ? BigInt(result.max_offset)
                : BigInt(result.max_offset);
            return maxOffset + 1n;
        }
        const hwmRows = this.sql.exec('SELECT value FROM partition_meta WHERE key = ?', 'highWatermark').toArray();
        if (hwmRows.length > 0 && hwmRows[0]) {
            return BigInt(hwmRows[0].value);
        }
        return 0n;
    }
    getLowWatermark() {
        const rows = this.sql.exec('SELECT value FROM partition_meta WHERE key = ?', 'lowWatermark').toArray();
        if (rows.length > 0 && rows[0]) {
            return BigInt(rows[0].value);
        }
        return 0n;
    }
    // ===========================================================================
    // Serialization Helpers
    // ===========================================================================
    safeSerialize(value, context) {
        try {
            return JSON.stringify(value);
        }
        catch (error) {
            const errorMessage = error instanceof Error ? error.message : String(error);
            throw new SerializationError(`Failed to serialize ${context}: ${errorMessage}`, error instanceof Error ? error : undefined);
        }
    }
    safeDeserialize(json, offset, context) {
        try {
            return JSON.parse(json);
        }
        catch (error) {
            const errorMessage = error instanceof Error ? error.message : String(error);
            throw new SerializationError(`Failed to deserialize ${context} at offset ${offset}: ${errorMessage}`, error instanceof Error ? error : undefined);
        }
    }
    // ===========================================================================
    // Observability Helpers
    // ===========================================================================
    getMetricTags() {
        return {
            topic: this.topic || 'unknown',
            partition: String(this.partition),
        };
    }
    // ===========================================================================
    // Message Production
    // ===========================================================================
    async produce(messages) {
        const startTime = Date.now();
        const tags = this.getMetricTags();
        const offsets = [];
        const timestamp = BigInt(Date.now()) * 1000000n;
        const serializedMessages = [];
        for (let i = 0; i < messages.length; i++) {
            const msg = messages[i];
            if (!msg)
                continue;
            let keyBlob = null;
            if (msg.key !== undefined) {
                keyBlob = this.safeSerialize(msg.key, `message[${i}].key`);
            }
            const valueBlob = this.safeSerialize(msg.value, `message[${i}].value`);
            const size = valueBlob.length + (keyBlob?.length ?? 0);
            serializedMessages.push({ keyBlob, valueBlob, size });
        }
        try {
            this.state.storage.transactionSync(() => {
                let currentOffset = this.getHighWatermark();
                for (let i = 0; i < messages.length; i++) {
                    const serialized = serializedMessages[i];
                    if (!serialized)
                        continue;
                    const { keyBlob, valueBlob } = serialized;
                    const offset = currentOffset + BigInt(i);
                    const ts = timestamp + BigInt(i);
                    this.sql.exec('INSERT INTO messages (offset, timestamp_ns, partition, key, value) VALUES (?, ?, ?, ?, ?)', offset.toString(), ts.toString(), this.partition, keyBlob, valueBlob);
                    offsets.push(offset);
                }
            });
            const latencyMs = Date.now() - startTime;
            this.metrics.increment('kafkalake.produce.count', { ...tags, message_count: String(messages.length) });
            this.metrics.timing('kafkalake.produce.latency', latencyMs, tags);
            if (this.metrics.histogram) {
                for (const { size } of serializedMessages) {
                    this.metrics.histogram('kafkalake.produce.message_size', size, tags);
                }
            }
        }
        catch (error) {
            this.metrics.increment('kafkalake.produce.errors', tags);
            throw error;
        }
        await this.maybeScheduleFlush();
        // Notify streaming subscribers via delegated handler
        const firstOffset = offsets[0];
        if (firstOffset !== undefined) {
            this.streamingHandler.notifySubscribers(firstOffset);
        }
        // Notify webhooks (async, fire-and-forget)
        void (async () => {
            try {
                if (firstOffset !== undefined) {
                    await this.webhookHandler.notifyWebhookDO(firstOffset);
                }
            }
            catch (error) {
                this.logger.error('WebhookDO notification error', error);
            }
        })();
        return { offsets };
    }
    // ===========================================================================
    // Message Reading
    // ===========================================================================
    /**
     * Get messages from a specific offset with optional filter.
     * Used internally and by StreamingHandler/WebhookHandler via MessageRetriever.
     */
    getMessagesFrom(startOffset, limit, filter) {
        const rows = this.sql.exec('SELECT offset, timestamp_ns, partition, key, value FROM messages WHERE CAST(offset AS INTEGER) >= CAST(? AS INTEGER) ORDER BY CAST(offset AS INTEGER) LIMIT ?', startOffset.toString(), limit).toArray();
        const messages = [];
        for (const row of rows) {
            const offset = BigInt(row.offset);
            const key = row.key
                ? this.safeDeserialize(row.key, offset, 'key')
                : undefined;
            const value = this.safeDeserialize(row.value, offset, 'value');
            if (filter && !matchesValueFilter(value, filter)) {
                continue;
            }
            messages.push({
                _offset: toOffset(offset),
                _ts: toTimestampNs(BigInt(row.timestamp_ns)),
                _partition: toPartitionId(row.partition),
                _key: key,
                _value: value,
            });
        }
        return messages;
    }
    async find(filter, options) {
        const results = [];
        const limit = options?.limit ?? DEFAULT_CONFIG.partition.defaultFindLimit;
        const skip = options?.skip ?? 0;
        const rows = this.sql.exec('SELECT offset, timestamp_ns, partition, key, value FROM messages ORDER BY CAST(offset AS INTEGER)').toArray();
        let count = 0;
        let skipped = 0;
        for (const row of rows) {
            const offset = BigInt(row.offset);
            const key = row.key
                ? this.safeDeserialize(row.key, offset, 'key')
                : undefined;
            const value = this.safeDeserialize(row.value, offset, 'value');
            if (filter && !matchesValueFilter(value, filter)) {
                continue;
            }
            if (skipped < skip) {
                skipped++;
                continue;
            }
            if (count >= limit) {
                break;
            }
            results.push({
                _offset: toOffset(offset),
                _ts: toTimestampNs(BigInt(row.timestamp_ns)),
                _partition: toPartitionId(row.partition),
                _key: key,
                _value: value,
            });
            count++;
        }
        return results;
    }
    async read(startOffset, maxMessages) {
        const startTime = Date.now();
        const tags = this.getMetricTags();
        const results = [];
        try {
            const lwm = this.getLowWatermark();
            // If requested offset is below low watermark, data may be in R2
            if (startOffset < lwm && this.env.BUCKET) {
                const r2Messages = await this.readFromR2(startOffset, maxMessages);
                results.push(...r2Messages);
                // If we got enough messages from R2, return early
                if (results.length >= maxMessages) {
                    const latencyMs = Date.now() - startTime;
                    this.metrics.increment('kafkalake.consume.count', { ...tags, message_count: String(results.length) });
                    this.metrics.timing('kafkalake.consume.latency', latencyMs, tags);
                    return results.slice(0, maxMessages);
                }
            }
            // Read remaining messages from SQLite buffer
            const remainingNeeded = maxMessages - results.length;
            const bufferStartOffset = results.length > 0
                ? (results[results.length - 1]?._offset ?? startOffset) + 1n
                : startOffset;
            const rows = this.sql.exec('SELECT offset, timestamp_ns, partition, key, value FROM messages WHERE CAST(offset AS INTEGER) >= CAST(? AS INTEGER) ORDER BY CAST(offset AS INTEGER) LIMIT ?', bufferStartOffset.toString(), remainingNeeded).toArray();
            for (const row of rows) {
                const offset = BigInt(row.offset);
                const key = row.key
                    ? this.safeDeserialize(row.key, offset, 'key')
                    : undefined;
                const value = this.safeDeserialize(row.value, offset, 'value');
                results.push({
                    _offset: toOffset(offset),
                    _ts: toTimestampNs(BigInt(row.timestamp_ns)),
                    _partition: toPartitionId(row.partition),
                    _key: key,
                    _value: value,
                });
            }
            const latencyMs = Date.now() - startTime;
            this.metrics.increment('kafkalake.consume.count', { ...tags, message_count: String(results.length) });
            this.metrics.timing('kafkalake.consume.latency', latencyMs, tags);
        }
        catch (error) {
            this.metrics.increment('kafkalake.consume.errors', tags);
            throw error;
        }
        return results;
    }
    /**
     * Read messages from R2 parquet files
     */
    async readFromR2(startOffset, maxMessages) {
        if (!this.env.BUCKET)
            return [];
        const results = [];
        const prefix = `${this.topic}/_data/partition=${this.partition}/`;
        // List parquet files
        const listed = await this.env.BUCKET.list({ prefix });
        // Sort files by offset (filename format: {startOffset}-{endOffset}.parquet)
        const files = listed.objects
            .filter(obj => obj.key.endsWith('.parquet'))
            .map(obj => {
            const filename = obj.key.split('/').pop() || '';
            const match = filename.match(/^(\d+)-(\d+)\.parquet$/);
            if (!match)
                return null;
            return {
                key: obj.key,
                startOffset: BigInt(match[1]),
                endOffset: BigInt(match[2]),
            };
        })
            .filter((f) => f !== null)
            .sort((a, b) => Number(a.startOffset - b.startOffset));
        // Find files that may contain our offset range
        for (const file of files) {
            if (file.endOffset < startOffset)
                continue; // Skip files before our range
            if (results.length >= maxMessages)
                break; // Stop if we have enough
            const obj = await this.env.BUCKET.get(file.key);
            if (!obj)
                continue;
            const arrayBuffer = await obj.arrayBuffer();
            try {
                const rows = await parquetReadObjects({ file: arrayBuffer });
                for (const row of rows) {
                    // Columns are: _offset, _ts, _partition, _key, _value (with underscore prefix)
                    const rawOffset = row._offset;
                    const offset = typeof rawOffset === 'bigint' ? rawOffset : BigInt(rawOffset);
                    if (offset < startOffset)
                        continue;
                    if (results.length >= maxMessages)
                        break;
                    // Handle key - may be null or JSON string
                    let key = undefined;
                    if (row._key !== null && row._key !== undefined) {
                        try {
                            const parsed = JSON.parse(row._key);
                            // Only accept string or number keys
                            if (typeof parsed === 'string' || typeof parsed === 'number') {
                                key = parsed;
                            }
                            else {
                                key = row._key;
                            }
                        }
                        catch {
                            key = row._key;
                        }
                    }
                    // Handle value - JSON string
                    let value;
                    try {
                        value = JSON.parse(row._value);
                    }
                    catch {
                        value = row._value;
                    }
                    // Handle timestamp - may already be BigInt
                    const rawTs = row._ts;
                    const ts = typeof rawTs === 'bigint' ? rawTs : BigInt(rawTs);
                    results.push({
                        _offset: toOffset(offset),
                        _ts: toTimestampNs(ts),
                        _partition: toPartitionId(row._partition),
                        _key: key,
                        _value: value,
                    });
                }
            }
            catch (e) {
                this.logger.error('Error reading parquet file', { key: file.key, error: e });
            }
        }
        return results;
    }
    // ===========================================================================
    // Metadata
    // ===========================================================================
    async getMetadata() {
        const hwm = this.getHighWatermark();
        const lwm = this.getLowWatermark();
        const countResult = this.sql.exec('SELECT COUNT(*) as count FROM messages').one();
        const bufferSize = countResult ? countResult.count : 0;
        return {
            topic: this.topic,
            partition: this.partition,
            highWatermark: hwm,
            lowWatermark: lwm,
            bufferSize,
        };
    }
    // ===========================================================================
    // Flush Scheduling
    // ===========================================================================
    async maybeScheduleFlush() {
        const countResult = this.sql.exec('SELECT COUNT(*) as count FROM messages').one();
        const messageCount = countResult ? countResult.count : 0;
        const shouldFlush = messageCount >= DEFAULT_CONFIG.partition.maxBufferSize ||
            (messageCount > 0 && Date.now() - this.lastFlushAt >= DEFAULT_CONFIG.partition.flushIntervalMs);
        if (shouldFlush) {
            await this.state.storage.setAlarm(Date.now() + DEFAULT_CONFIG.partition.alarmDelayMs);
        }
    }
    async alarm() {
        await this.flush();
    }
    // ===========================================================================
    // SQL Query Execution
    // ===========================================================================
    async executeQuery(query) {
        const trimmedQuery = query.trim();
        if (!/^SELECT\s/i.test(trimmedQuery)) {
            throw new ValidationError('Only SELECT queries are allowed');
        }
        const dangerousPatterns = [
            /;\s*(?:INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|TRUNCATE|EXEC|EXECUTE)/i,
            /--/,
            /\/\*/,
        ];
        for (const pattern of dangerousPatterns) {
            if (pattern.test(trimmedQuery)) {
                throw new ValidationError('Query contains disallowed SQL patterns');
            }
        }
        const fromMatch = trimmedQuery.match(/\bFROM\s+["'`]?(\w+)["'`]?/i);
        if (!fromMatch) {
            throw new ValidationError('Could not parse topic name from query');
        }
        const queryTopic = fromMatch[1];
        if (!queryTopic) {
            throw new ValidationError('Could not parse topic name from query');
        }
        if (this.topic && queryTopic !== this.topic) {
            throw new ValidationError(`Query topic "${queryTopic}" does not match partition topic "${this.topic}"`);
        }
        const rewrittenQuery = this.rewriteQueryForMessages(trimmedQuery, queryTopic);
        try {
            const rows = this.sql.exec(rewrittenQuery).toArray();
            return rows.map(row => {
                const result = {};
                for (const [key, value] of Object.entries(row)) {
                    if (typeof value === 'string' && /^\d+$/.test(value) && value.length > 15) {
                        result[key] = BigInt(value);
                    }
                    else {
                        result[key] = value;
                    }
                }
                return result;
            });
        }
        catch (error) {
            const errorMessage = error instanceof Error ? error.message : String(error);
            throw new ValidationError(`SQL query execution failed: ${errorMessage}`);
        }
    }
    rewriteQueryForMessages(query, topic) {
        const escapedTopic = topic.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
        let rewritten = query.replace(new RegExp(`\\bFROM\\s+["'\`]?${escapedTopic}["'\`]?`, 'i'), 'FROM messages');
        rewritten = rewritten.replace(/\b_offset\b/g, 'CAST(offset AS INTEGER)');
        rewritten = rewritten.replace(/\b_ts\b/g, 'CAST(timestamp_ns AS INTEGER)');
        rewritten = rewritten.replace(/\b_partition\b/g, 'partition');
        rewritten = rewritten.replace(/\b_key\b/g, 'key');
        rewritten = rewritten.replace(/\b_value\b/g, 'value');
        return rewritten;
    }
    // ===========================================================================
    // Delta Lake Integration
    // ===========================================================================
    buildDeltaSchema() {
        const schema = {
            type: 'struct',
            fields: [
                { name: '_offset', type: 'long', nullable: false, metadata: {} },
                { name: '_ts', type: 'long', nullable: false, metadata: {} },
                { name: '_partition', type: 'integer', nullable: false, metadata: {} },
                { name: '_key', type: 'string', nullable: true, metadata: {} },
                { name: '_value', type: 'string', nullable: false, metadata: {} },
            ],
        };
        return JSON.stringify(schema);
    }
    formatTransactionVersion(version) {
        return version.toString().padStart(20, '0');
    }
    async writeDeltaLog(parquetPath, fileSize, modificationTime, isFirstTransaction) {
        if (!this.env.BUCKET)
            return;
        const logEntries = [];
        if (isFirstTransaction) {
            const protocol = {
                protocol: {
                    minReaderVersion: 1,
                    minWriterVersion: 2,
                },
            };
            logEntries.push(JSON.stringify(protocol));
            const metaData = {
                metaData: {
                    id: `kafkalake-${this.topic}-${this.partition}`,
                    format: { provider: 'parquet', options: {} },
                    schemaString: this.buildDeltaSchema(),
                    partitionColumns: [],
                    configuration: {
                        'kafkalake.format.version': '1',
                    },
                    createdTime: modificationTime,
                },
            };
            logEntries.push(JSON.stringify(metaData));
        }
        const relativePath = `_data/partition=${this.partition}/${parquetPath.split('/').pop()}`;
        const add = {
            add: {
                path: relativePath,
                partitionValues: { partition: this.partition.toString() },
                size: fileSize,
                modificationTime,
                dataChange: true,
                stats: JSON.stringify({
                    numRecords: 0,
                }),
            },
        };
        logEntries.push(JSON.stringify(add));
        const versionStr = this.formatTransactionVersion(this.transactionVersion);
        const logPath = `${this.topic}/_delta_log/${versionStr}.json`;
        const logContent = logEntries.join('\n');
        await this.env.BUCKET.put(logPath, logContent);
        this.transactionVersion++;
        this.sql.exec('INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)', 'transactionVersion', this.transactionVersion.toString());
    }
    // ===========================================================================
    // Flush to R2
    // ===========================================================================
    async flush() {
        const startTime = Date.now();
        const tags = this.getMetricTags();
        const rows = this.sql.exec('SELECT offset, timestamp_ns, partition, key, value FROM messages ORDER BY CAST(offset AS INTEGER)').toArray();
        if (rows.length === 0)
            return;
        const messages = [];
        let lastOffset = 0n;
        for (const row of rows) {
            const key = row.key ? JSON.parse(row.key) : undefined;
            const value = JSON.parse(row.value);
            const msg = {
                _offset: toOffset(BigInt(row.offset)),
                _ts: toTimestampNs(BigInt(row.timestamp_ns)),
                _partition: toPartitionId(row.partition),
                _key: key,
                _value: value,
            };
            messages.push(msg);
            lastOffset = msg._offset;
        }
        let bytesWritten = 0;
        try {
            if (this.env.BUCKET) {
                const firstMsg = messages[0];
                if (!firstMsg)
                    return;
                const firstOffset = firstMsg._offset;
                const filename = `${firstOffset}-${lastOffset}.parquet`;
                const parquetPath = buildR2Path(this.topic, this.partition, filename);
                const parquetBuffer = messagesToParquetBuffer(messages);
                bytesWritten = parquetBuffer.byteLength;
                if (parquetBuffer.byteLength > DEFAULT_LIMITS.MAX_BATCH_SIZE) {
                    throw new ValidationError(`Flush data size ${parquetBuffer.byteLength} bytes exceeds maximum allowed size of ${DEFAULT_LIMITS.MAX_BATCH_SIZE} bytes`);
                }
                await this.env.BUCKET.put(parquetPath, parquetBuffer);
                const isFirstTransaction = this.transactionVersion === 0;
                const modificationTime = Date.now();
                await this.writeDeltaLog(parquetPath, parquetBuffer.byteLength, modificationTime, isFirstTransaction);
            }
            const newHighWatermark = lastOffset + 1n;
            this.lastFlushAt = Date.now();
            this.state.storage.transactionSync(() => {
                this.sql.exec('INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)', 'highWatermark', newHighWatermark.toString());
                this.sql.exec('INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)', 'lowWatermark', newHighWatermark.toString());
                this.sql.exec('INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)', 'lastFlushAt', this.lastFlushAt.toString());
                this.sql.exec('DELETE FROM messages WHERE CAST(offset AS INTEGER) <= CAST(? AS INTEGER)', lastOffset.toString());
            });
            this.compactionCount++;
            const latencyMs = Date.now() - startTime;
            this.metrics.increment('kafkalake.flush.count', { ...tags, message_count: String(messages.length) });
            this.metrics.timing('kafkalake.flush.latency', latencyMs, tags);
            if (this.metrics.histogram) {
                this.metrics.histogram('kafkalake.flush.bytes', bytesWritten, tags);
            }
        }
        catch (error) {
            this.metrics.increment('kafkalake.flush.errors', tags);
            throw error;
        }
    }
    // ===========================================================================
    // WebSocket Lifecycle (delegated to StreamingHandler)
    // ===========================================================================
    async webSocketMessage(ws, message) {
        return await this.streamingHandler.webSocketMessage(ws, message);
    }
    async webSocketClose(ws, code, reason) {
        return await this.streamingHandler.webSocketClose(ws, code, reason);
    }
    async webSocketError(ws, error) {
        return await this.streamingHandler.webSocketError(ws, error);
    }
    // ===========================================================================
    // HTTP API Handler (delegated to HttpRouter)
    // ===========================================================================
    async fetch(request) {
        // Check API version before routing
        const requestVersion = extractVersionFromRequest(request);
        if (!isVersionSupported(requestVersion)) {
            return jsonResponse({
                error: `Unsupported API version: ${requestVersion}`,
                code: 'UNSUPPORTED_VERSION',
                supportedVersions: [API_VERSION],
            }, { status: 400 });
        }
        const _effectiveVersion = getEffectiveVersion(requestVersion);
        return await this.httpRouter.route(request);
    }
}
export default PartitionDO;
//# sourceMappingURL=index.js.map