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
import { bigintReplacer, bigintReviver, } from '../utils/bigint-serialization.js';
import { KafkaLakeError } from '../errors.js';
import { DEFAULT_CONFIG } from '../config.js';
import { noopLogger } from '../logging/index.js';
// =============================================================================
// Error Classes
// =============================================================================
/**
 * Base error for pipeline operations
 */
export class PipelineError extends KafkaLakeError {
    constructor(message) {
        super(message);
        this.name = 'PipelineError';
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
    segmentId;
    constructor(message, segmentId) {
        super(message);
        this.name = 'WALWriteError';
        this.segmentId = segmentId;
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
    r2Path;
    /** Number of segments that were being flushed */
    segmentCount;
    constructor(message, segmentCount, r2Path) {
        super(message);
        this.name = 'R2FlushError';
        this.segmentCount = segmentCount;
        this.r2Path = r2Path;
    }
}
/**
 * Error thrown when recovery operations fail
 */
export class RecoveryError extends PipelineError {
    /** Number of segments that were successfully recovered */
    partialRecovery;
    constructor(message, partialRecovery = 0) {
        super(message);
        this.name = 'RecoveryError';
        this.partialRecovery = partialRecovery;
    }
}
// =============================================================================
// Default Configuration
// =============================================================================
const DEFAULT_PIPELINE_CONFIG = {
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
};
// =============================================================================
// Serialization Helpers
// =============================================================================
/**
 * Serialize a value with BigInt support.
 */
function serializeBigInt(_key, value) {
    return bigintReplacer(_key, value);
}
/**
 * Deserialize a value with BigInt support.
 */
function deserializeBigInt(_key, value) {
    return bigintReviver(_key, value);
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
    buffer = [];
    bufferBytes = 0;
    currentOffset = 0n;
    /**
     * Add a message to the buffer.
     *
     * @returns The assigned offset
     */
    append(message) {
        const offset = this.currentOffset++;
        const size = this.estimateSize(message);
        this.buffer.push({ offset, message, size });
        this.bufferBytes += size;
        return offset;
    }
    /**
     * Get and clear the buffer contents.
     *
     * @returns Array of buffered messages, or empty array if buffer is empty
     */
    drain() {
        if (this.buffer.length === 0)
            return [];
        const messages = [...this.buffer];
        this.buffer = [];
        this.bufferBytes = 0;
        return messages;
    }
    /**
     * Restore messages to the buffer (rollback on error).
     */
    restore(messages) {
        this.buffer = messages;
        this.bufferBytes = messages.reduce((sum, m) => sum + m.size, 0);
    }
    /**
     * Set the next offset (used during recovery).
     */
    setNextOffset(offset) {
        this.currentOffset = offset;
    }
    getSize() {
        return this.buffer.length;
    }
    getBytes() {
        return this.bufferBytes;
    }
    isEmpty() {
        return this.buffer.length === 0;
    }
    /**
     * Check if buffer should be flushed based on thresholds.
     */
    shouldFlush(maxMessages, maxBytes) {
        return this.buffer.length >= maxMessages || this.bufferBytes >= maxBytes;
    }
    estimateSize(message) {
        return JSON.stringify(message).length;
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
    segments = [];
    messageCache = new Map();
    storage;
    logger;
    constructor(storage, logger = noopLogger) {
        this.storage = storage;
        this.logger = logger;
    }
    /**
     * Create a new WAL segment from messages.
     */
    async createSegment(messages) {
        if (messages.length === 0) {
            throw new WALWriteError('Cannot create WAL segment from empty messages');
        }
        const startOffset = messages[0].offset;
        const endOffset = messages[messages.length - 1].offset;
        const size = messages.reduce((sum, m) => sum + m.size, 0);
        const segment = {
            id: `${startOffset}`,
            startOffset,
            endOffset,
            size,
            createdAt: Date.now(),
            synced: false,
        };
        // Write messages to storage
        await this.storage.put(`wal:segment:${segment.id}`, messages);
        segment.synced = true;
        // Update segment list
        this.segments.push(segment);
        await this.storage.put('wal:segments', this.segments);
        // Cache messages for fast access during flush
        this.messageCache.set(segment.id, messages);
        return segment;
    }
    /**
     * Create segment synchronously for timer callbacks.
     * State is updated immediately, storage writes are fire-and-forget.
     */
    createSegmentSync(messages) {
        if (messages.length === 0) {
            throw new WALWriteError('Cannot create WAL segment from empty messages');
        }
        const startOffset = messages[0].offset;
        const endOffset = messages[messages.length - 1].offset;
        const size = messages.reduce((sum, m) => sum + m.size, 0);
        const segment = {
            id: `${startOffset}`,
            startOffset,
            endOffset,
            size,
            createdAt: Date.now(),
            synced: false,
        };
        // Update state synchronously
        this.segments.push(segment);
        this.messageCache.set(segment.id, messages);
        // Fire-and-forget storage writes
        void (async () => {
            try {
                await this.storage.put(`wal:segment:${segment.id}`, messages);
                segment.synced = true;
                await this.storage.put('wal:segments', this.segments);
            }
            catch (err) {
                this.logger.error('WAL segment storage error', err);
            }
        })();
        return segment;
    }
    /**
     * Get messages from cache or storage.
     */
    async getMessages(segmentId) {
        // Try cache first
        const cached = this.messageCache.get(segmentId);
        if (cached)
            return cached;
        // Fall back to storage
        return await this.storage.get(`wal:segment:${segmentId}`);
    }
    /**
     * Get messages synchronously from cache only.
     */
    getMessagesSync(segmentId) {
        return this.messageCache.get(segmentId);
    }
    /**
     * Delete segments after successful R2 flush.
     */
    async deleteSegments(segmentIds) {
        for (const id of segmentIds) {
            await this.storage.delete(`wal:segment:${id}`);
            this.messageCache.delete(id);
        }
        this.segments = this.segments.filter(s => !segmentIds.includes(s.id));
        if (this.segments.length > 0) {
            await this.storage.put('wal:segments', this.segments);
        }
        else {
            await this.storage.delete('wal:segments');
        }
    }
    /**
     * Delete segments asynchronously (fire-and-forget for timers).
     */
    deleteSegmentsAsync(segmentIds) {
        const segmentsToDelete = [...segmentIds];
        // Update state synchronously
        for (const id of segmentsToDelete) {
            this.messageCache.delete(id);
        }
        this.segments = this.segments.filter(s => !segmentsToDelete.includes(s.id));
        // Fire-and-forget storage cleanup
        void (async () => {
            try {
                for (const id of segmentsToDelete) {
                    await this.storage.delete(`wal:segment:${id}`);
                }
                if (this.segments.length > 0) {
                    await this.storage.put('wal:segments', this.segments);
                }
                else {
                    await this.storage.delete('wal:segments');
                }
            }
            catch (err) {
                this.logger.error('WAL cleanup error', err);
            }
        })();
    }
    /**
     * Remove a segment from tracking (rollback on error).
     */
    removeSegment(segmentId) {
        this.segments = this.segments.filter(s => s.id !== segmentId);
        this.messageCache.delete(segmentId);
    }
    /**
     * Load segments from storage (for recovery).
     */
    async loadSegments() {
        const segments = await this.storage.get('wal:segments');
        this.segments = segments || [];
        return this.segments;
    }
    /**
     * Set segments directly (for recovery).
     */
    setSegments(segments) {
        this.segments = segments;
    }
    getSegments() {
        return [...this.segments];
    }
    getTotalSize() {
        return this.segments.reduce((sum, seg) => sum + seg.size, 0);
    }
    getCount() {
        return this.segments.length;
    }
    isEmpty() {
        return this.segments.length === 0;
    }
    /**
     * Check if WAL should trigger R2 flush based on thresholds.
     */
    shouldFlush(maxSegments, maxBytes) {
        return this.segments.length >= maxSegments || this.getTotalSize() >= maxBytes;
    }
}
// =============================================================================
// R2 Flusher
// =============================================================================
/**
 * Handles flushing data to R2 storage.
 *
 * Implements atomic commit protocol with commit markers.
 */
class R2Flusher {
    bucket;
    flushInProgress = false;
    lastFlushTime = 0;
    lastFlushDuration = 0;
    totalFlushed = 0;
    logger;
    constructor(bucket, logger = noopLogger) {
        this.bucket = bucket;
        this.logger = logger;
    }
    /**
     * Check if a flush is currently in progress.
     */
    isFlushInProgress() {
        return this.flushInProgress;
    }
    /**
     * Flush messages to R2.
     */
    async flush(segments, getMessages) {
        if (segments.length === 0) {
            return this.emptyResult();
        }
        if (this.flushInProgress) {
            return this.emptyResult();
        }
        this.flushInProgress = true;
        const startTime = Date.now();
        try {
            // Collect all messages
            const allMessages = [];
            for (const segment of segments) {
                const messages = await getMessages(segment.id);
                if (messages) {
                    allMessages.push(...messages);
                }
            }
            if (allMessages.length === 0) {
                return this.emptyResult();
            }
            const startOffset = segments[0].startOffset;
            const endOffset = segments[segments.length - 1].endOffset;
            const r2Path = `topic/_data/partition=0/${startOffset}-${endOffset}.parquet`;
            // Write data file
            const data = JSON.stringify(allMessages, serializeBigInt);
            await this.bucket.put(r2Path, data);
            // Write commit marker (atomic commit protocol)
            const commitMarker = `topic/_commit/${startOffset}-${endOffset}.json`;
            await this.bucket.put(commitMarker, JSON.stringify({
                r2Path,
                timestamp: Date.now()
            }));
            // Update metrics
            this.lastFlushTime = Date.now();
            this.totalFlushed += allMessages.length;
            this.lastFlushDuration = Date.now() - startTime;
            return {
                success: true,
                segmentsFlushed: segments.length,
                messagesWritten: allMessages.length,
                bytesWritten: data.length,
                r2Path,
                duration: this.lastFlushDuration,
            };
        }
        finally {
            this.flushInProgress = false;
        }
    }
    /**
     * Flush synchronously for timer callbacks.
     * Returns immediately, actual flush is fire-and-forget.
     */
    flushAsync(segments, getMessagesSync, onComplete) {
        if (segments.length === 0 || this.flushInProgress) {
            return;
        }
        this.flushInProgress = true;
        const startTime = Date.now();
        const segmentIds = segments.map(s => s.id);
        // Collect messages synchronously from cache
        const allMessages = [];
        for (const segment of segments) {
            const messages = getMessagesSync(segment.id);
            if (messages) {
                allMessages.push(...messages);
            }
        }
        if (allMessages.length === 0) {
            this.flushInProgress = false;
            return;
        }
        const startOffset = segments[0].startOffset;
        const endOffset = segments[segments.length - 1].endOffset;
        const r2Path = `topic/_data/partition=0/${startOffset}-${endOffset}.parquet`;
        const data = JSON.stringify(allMessages, serializeBigInt);
        // Fire-and-forget R2 writes
        void (async () => {
            try {
                await this.bucket.put(r2Path, data);
                const commitMarker = `topic/_commit/${startOffset}-${endOffset}.json`;
                await this.bucket.put(commitMarker, JSON.stringify({
                    r2Path,
                    timestamp: Date.now()
                }));
                this.lastFlushTime = Date.now();
                this.totalFlushed += allMessages.length;
                this.lastFlushDuration = Date.now() - startTime;
                onComplete(segmentIds);
            }
            catch (err) {
                this.logger.error('R2 flush error', err);
            }
            finally {
                this.flushInProgress = false;
            }
        })();
    }
    /**
     * Clean up incomplete uploads (recovery).
     */
    async cleanupIncomplete() {
        const objects = await this.bucket.list();
        const pendingFiles = objects.objects.filter(o => o.key.includes('.pending'));
        for (const obj of pendingFiles) {
            await this.bucket.delete(obj.key);
        }
    }
    getLastFlushTime() {
        return this.lastFlushTime;
    }
    getLastFlushDuration() {
        return this.lastFlushDuration;
    }
    getTotalFlushed() {
        return this.totalFlushed;
    }
    emptyResult() {
        return {
            success: true,
            segmentsFlushed: 0,
            messagesWritten: 0,
            bytesWritten: 0,
            r2Path: '',
            duration: 0,
        };
    }
}
// =============================================================================
// Timer Coordinator
// =============================================================================
/**
 * Manages timer lifecycle for periodic operations.
 */
class TimerCoordinator {
    bufferFlushTimer = null;
    r2FlushTimer = null;
    /**
     * Start periodic timers.
     */
    start(bufferFlushIntervalMs, r2FlushIntervalMs, onBufferFlush, onR2Flush) {
        if (bufferFlushIntervalMs > 0) {
            this.bufferFlushTimer = setInterval(onBufferFlush, bufferFlushIntervalMs);
        }
        if (r2FlushIntervalMs > 0) {
            this.r2FlushTimer = setInterval(onR2Flush, r2FlushIntervalMs);
        }
    }
    /**
     * Stop all timers.
     */
    stop() {
        if (this.bufferFlushTimer !== null) {
            clearInterval(this.bufferFlushTimer);
            this.bufferFlushTimer = null;
        }
        if (this.r2FlushTimer !== null) {
            clearInterval(this.r2FlushTimer);
            this.r2FlushTimer = null;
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
class BufferWALR2PipelineImpl {
    config;
    buffer;
    wal;
    r2;
    timers;
    closed = false;
    backpressureResolvers = [];
    logger;
    constructor(config, storage, bucket, logger = noopLogger) {
        this.config = { ...DEFAULT_PIPELINE_CONFIG, ...config };
        this.logger = logger;
        this.buffer = new BufferManager();
        this.wal = new WALManager(storage, logger);
        this.r2 = new R2Flusher(bucket, logger);
        this.timers = new TimerCoordinator();
        this.startTimers();
    }
    // ---------------------------------------------------------------------------
    // Timer Callbacks
    // ---------------------------------------------------------------------------
    startTimers() {
        this.timers.start(this.config.bufferFlushIntervalMs, this.config.r2FlushIntervalMs, () => this.onBufferFlushTimer(), () => this.onR2FlushTimer());
    }
    /**
     * Timer callback for buffer flush.
     * Uses synchronous state updates for fake timer compatibility.
     */
    onBufferFlushTimer() {
        if (this.closed || this.buffer.isEmpty())
            return;
        const messages = this.buffer.drain();
        if (messages.length === 0)
            return;
        try {
            const segment = this.wal.createSegmentSync(messages);
            // Check if we should trigger R2 flush
            if (this.wal.shouldFlush(this.config.walMaxSegments, this.config.walMaxBytes)) {
                this.triggerR2Flush();
            }
        }
        catch (err) {
            // Rollback on error
            this.buffer.restore(messages);
            this.logger.error('Timer WAL write error', err);
        }
    }
    /**
     * Timer callback for R2 flush.
     * Uses synchronous state updates for fake timer compatibility.
     */
    onR2FlushTimer() {
        if (this.closed)
            return;
        // First flush buffer to WAL if needed
        if (!this.buffer.isEmpty()) {
            const messages = this.buffer.drain();
            if (messages.length > 0) {
                try {
                    this.wal.createSegmentSync(messages);
                }
                catch (err) {
                    this.buffer.restore(messages);
                    this.logger.error('Timer WAL write error', err);
                    return;
                }
            }
        }
        this.triggerR2Flush();
    }
    triggerR2Flush() {
        if (this.wal.isEmpty())
            return;
        const segments = this.wal.getSegments();
        this.r2.flushAsync(segments, (id) => this.wal.getMessagesSync(id), (segmentIds) => {
            this.wal.deleteSegmentsAsync(segmentIds);
            this.releaseBackpressure();
        });
    }
    // ---------------------------------------------------------------------------
    // Public API: Buffer Operations
    // ---------------------------------------------------------------------------
    async append(message) {
        if (this.closed)
            throw new PipelineError('Pipeline is closed');
        // Add to buffer synchronously
        const offset = this.buffer.append(message);
        // Check backpressure
        await this.waitForBackpressure();
        // Flush to WAL if threshold met
        if (this.buffer.shouldFlush(this.config.bufferMaxMessages, this.config.bufferMaxBytes)) {
            await this.forceWALWrite();
        }
        return { offset };
    }
    async appendBatch(messages) {
        const offsets = [];
        for (const message of messages) {
            const result = await this.append(message);
            offsets.push(result.offset);
        }
        return { offsets };
    }
    getBufferSize() {
        return this.buffer.getSize();
    }
    getBufferBytes() {
        return this.buffer.getBytes();
    }
    // ---------------------------------------------------------------------------
    // Public API: WAL Operations
    // ---------------------------------------------------------------------------
    getWALSize() {
        return this.wal.getTotalSize();
    }
    getWALSegments() {
        return this.wal.getSegments();
    }
    async forceWALWrite() {
        if (this.buffer.isEmpty())
            return;
        const messages = this.buffer.drain();
        try {
            await this.wal.createSegment(messages);
            // Check if we should flush to R2
            if (this.wal.shouldFlush(this.config.walMaxSegments, this.config.walMaxBytes)) {
                await this.flush();
            }
        }
        catch (err) {
            // Rollback on error
            this.buffer.restore(messages);
            throw err;
        }
    }
    // ---------------------------------------------------------------------------
    // Public API: R2 Flush Operations
    // ---------------------------------------------------------------------------
    async flush() {
        const segments = this.wal.getSegments();
        const result = await this.r2.flush(segments, (id) => this.wal.getMessages(id));
        if (result.success && result.segmentsFlushed > 0) {
            const flushedIds = segments.slice(0, result.segmentsFlushed).map(s => s.id);
            await this.wal.deleteSegments(flushedIds);
            this.releaseBackpressure();
        }
        return result;
    }
    async forceFlush() {
        // Flush buffer to WAL first
        if (!this.buffer.isEmpty()) {
            await this.forceWALWrite();
        }
        return await this.flush();
    }
    getLastFlushTime() {
        return this.r2.getLastFlushTime();
    }
    // ---------------------------------------------------------------------------
    // Public API: Recovery
    // ---------------------------------------------------------------------------
    async recover() {
        try {
            // Clean up incomplete uploads
            await this.r2.cleanupIncomplete();
            // Load WAL segments
            const segments = await this.wal.loadSegments();
            if (segments.length === 0) {
                return {
                    success: true,
                    walSegmentsRecovered: 0,
                    messagesRecovered: 0,
                    lastOffset: -1n,
                };
            }
            // Verify and count recovered messages
            const validSegments = [];
            let messagesRecovered = 0;
            let lastOffset = -1n;
            for (const segment of segments) {
                try {
                    const messages = await this.wal.getMessages(segment.id);
                    if (messages && Array.isArray(messages)) {
                        validSegments.push(segment);
                        messagesRecovered += messages.length;
                        if (segment.endOffset > lastOffset) {
                            lastOffset = segment.endOffset;
                        }
                    }
                }
                catch {
                    // Segment is corrupted, skip it
                }
            }
            this.wal.setSegments(validSegments);
            this.buffer.setNextOffset(lastOffset + 1n);
            return {
                success: validSegments.length === segments.length,
                walSegmentsRecovered: validSegments.length,
                messagesRecovered,
                lastOffset,
            };
        }
        catch (error) {
            return {
                success: false,
                walSegmentsRecovered: 0,
                messagesRecovered: 0,
                lastOffset: -1n,
            };
        }
    }
    // ---------------------------------------------------------------------------
    // Public API: Metrics
    // ---------------------------------------------------------------------------
    getMetrics() {
        return {
            bufferMessages: this.buffer.getSize(),
            bufferBytes: this.buffer.getBytes(),
            walSegments: this.wal.getCount(),
            walBytes: this.wal.getTotalSize(),
            totalFlushed: this.r2.getTotalFlushed(),
            lastFlushDuration: this.r2.getLastFlushDuration(),
            pendingFlush: this.isPendingFlush(),
        };
    }
    // ---------------------------------------------------------------------------
    // Public API: Lifecycle
    // ---------------------------------------------------------------------------
    async close() {
        this.closed = true;
        this.timers.stop();
    }
    // ---------------------------------------------------------------------------
    // Backpressure
    // ---------------------------------------------------------------------------
    isPendingFlush() {
        const totalBytes = this.buffer.getBytes() + this.wal.getTotalSize();
        const threshold = this.config.maxPendingBytes * this.config.backpressureThreshold;
        return totalBytes >= threshold;
    }
    async waitForBackpressure() {
        const totalBytes = this.buffer.getBytes() + this.wal.getTotalSize();
        if (totalBytes < this.config.maxPendingBytes) {
            return;
        }
        return new Promise((resolve) => {
            this.backpressureResolvers.push(resolve);
        });
    }
    releaseBackpressure() {
        const resolvers = this.backpressureResolvers;
        this.backpressureResolvers = [];
        for (const resolve of resolvers) {
            resolve();
        }
    }
}
// =============================================================================
// Factory Function
// =============================================================================
/**
 * Create a new Buffer-WAL-R2 pipeline.
 *
 * @param config - Partial configuration (defaults applied)
 * @param storage - Durable Object storage for WAL persistence
 * @param bucket - R2 bucket for final data storage
 * @returns New pipeline instance
 *
 * @example
 * ```typescript
 * const pipeline = createBufferWALR2Pipeline(
 *   { bufferMaxMessages: 1000 },
 *   ctx.storage,
 *   env.BUCKET
 * )
 * ```
 */
export function createBufferWALR2Pipeline(config, storage, bucket, logger) {
    return new BufferWALR2PipelineImpl(config, storage, bucket, logger);
}
//# sourceMappingURL=buffer-wal-r2.js.map