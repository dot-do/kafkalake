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
import { KafkaLakeError } from '../errors.js';
import type { Logger } from '../types.js';
/**
 * Base error for pipeline operations
 */
export declare class PipelineError extends KafkaLakeError {
    constructor(message: string);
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
export declare class WALWriteError extends PipelineError {
    /** The segment ID that failed to write, if available */
    readonly segmentId?: string;
    constructor(message: string, segmentId?: string);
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
export declare class R2FlushError extends PipelineError {
    /** The R2 path that failed, if available */
    readonly r2Path?: string;
    /** Number of segments that were being flushed */
    readonly segmentCount: number;
    constructor(message: string, segmentCount: number, r2Path?: string);
}
/**
 * Error thrown when recovery operations fail
 */
export declare class RecoveryError extends PipelineError {
    /** Number of segments that were successfully recovered */
    readonly partialRecovery: number;
    constructor(message: string, partialRecovery?: number);
}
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
    append(message: unknown): Promise<{
        offset: bigint;
    }>;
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
    appendBatch(messages: unknown[]): Promise<{
        offsets: bigint[];
    }>;
    /**
     * Get the current number of messages in the buffer.
     */
    getBufferSize(): number;
    /**
     * Get the current size of the buffer in bytes.
     */
    getBufferBytes(): number;
    /**
     * Get the total size of all WAL segments in bytes.
     */
    getWALSize(): number;
    /**
     * Get metadata for all current WAL segments.
     *
     * @returns Array of WAL segment metadata
     */
    getWALSegments(): WALSegment[];
    /**
     * Force an immediate write of the buffer to WAL.
     *
     * Useful for ensuring durability before responding to a client.
     *
     * @throws {WALWriteError} If the WAL write fails
     */
    forceWALWrite(): Promise<void>;
    /**
     * Flush WAL segments to R2 if conditions are met.
     *
     * Only flushes if there are WAL segments and no flush is in progress.
     *
     * @returns Flush result with metrics
     */
    flush(): Promise<FlushResult>;
    /**
     * Force an immediate flush of all data to R2.
     *
     * First writes buffer to WAL, then flushes all WAL segments to R2.
     *
     * @returns Flush result with metrics
     * @throws {R2FlushError} If the R2 flush fails
     */
    forceFlush(): Promise<FlushResult>;
    /**
     * Get the timestamp of the last successful flush.
     *
     * @returns Unix timestamp in milliseconds, or 0 if never flushed
     */
    getLastFlushTime(): number;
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
    recover(): Promise<RecoveryResult>;
    /**
     * Get current pipeline metrics for monitoring.
     *
     * @returns Snapshot of pipeline state
     */
    getMetrics(): PipelineMetrics;
    /**
     * Close the pipeline and release resources.
     *
     * Stops all timers but does not flush remaining data.
     * Call `forceFlush()` before `close()` if you need to persist data.
     */
    close(): Promise<void>;
}
/**
 * Metadata for a WAL (Write-Ahead Log) segment.
 *
 * Each segment represents a batch of messages that have been
 * durably written to the WAL but not yet flushed to R2.
 */
export interface WALSegment {
    /** Unique identifier for this segment (typically the start offset) */
    id: string;
    /** First offset in this segment (inclusive) */
    startOffset: bigint;
    /** Last offset in this segment (inclusive) */
    endOffset: bigint;
    /** Size of this segment in bytes */
    size: number;
    /** Unix timestamp when this segment was created */
    createdAt: number;
    /** Whether this segment has been synced to durable storage */
    synced: boolean;
}
/**
 * Result of an R2 flush operation.
 */
export interface FlushResult {
    /** Whether the flush completed successfully */
    success: boolean;
    /** Number of WAL segments that were flushed */
    segmentsFlushed: number;
    /** Total number of messages written to R2 */
    messagesWritten: number;
    /** Total bytes written to R2 */
    bytesWritten: number;
    /** R2 path where data was written (empty if no data) */
    r2Path: string;
    /** Duration of the flush in milliseconds */
    duration: number;
}
/**
 * Result of a recovery operation.
 */
export interface RecoveryResult {
    /** Whether recovery completed fully (all segments recovered) */
    success: boolean;
    /** Number of WAL segments that were recovered */
    walSegmentsRecovered: number;
    /** Total number of messages recovered */
    messagesRecovered: number;
    /** Last recovered offset (-1n if no data) */
    lastOffset: bigint;
}
/**
 * Pipeline metrics for monitoring and observability.
 */
export interface PipelineMetrics {
    /** Number of messages currently in the buffer */
    bufferMessages: number;
    /** Size of the buffer in bytes */
    bufferBytes: number;
    /** Number of WAL segments pending flush */
    walSegments: number;
    /** Total size of WAL segments in bytes */
    walBytes: number;
    /** Total number of messages flushed to R2 */
    totalFlushed: number;
    /** Duration of the last flush in milliseconds */
    lastFlushDuration: number;
    /** Whether backpressure is being applied */
    pendingFlush: boolean;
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
    /** Maximum messages in buffer before WAL write (default: 1000) */
    bufferMaxMessages: number;
    /** Maximum buffer size in bytes before WAL write (default: 1MB) */
    bufferMaxBytes: number;
    /** Interval for time-based buffer flush in ms (default: 1000) */
    bufferFlushIntervalMs: number;
    /** Maximum WAL segments before R2 flush (default: 10) */
    walMaxSegments: number;
    /** Maximum WAL size in bytes before R2 flush (default: 10MB) */
    walMaxBytes: number;
    /** Interval for WAL sync in ms (default: 100) */
    walSyncIntervalMs: number;
    /** Interval for time-based R2 flush in ms (default: 5000) */
    r2FlushIntervalMs: number;
    /** Minimum messages to batch before R2 flush (default: 1) */
    r2MinBatchSize: number;
    /** Maximum pending bytes before backpressure (default: 100MB) */
    maxPendingBytes: number;
    /** Threshold ratio for backpressure warning (default: 0.8) */
    backpressureThreshold: number;
}
/**
 * Internal interface for Durable Object storage operations.
 */
interface DurableObjectStorage {
    get<T>(key: string): Promise<T | undefined>;
    put<T>(key: string, value: T): Promise<void>;
    delete(key: string): Promise<void>;
    list(options?: {
        prefix?: string;
    }): Promise<Map<string, unknown>>;
    sync(): Promise<void>;
    transactionSync<T>(fn: () => Promise<T>): Promise<T>;
}
/**
 * Internal interface for R2 bucket operations.
 */
interface R2Bucket {
    put(key: string, value: ArrayBuffer | string): Promise<void>;
    get(key: string): Promise<{
        arrayBuffer(): Promise<ArrayBuffer>;
    } | null>;
    list(options?: {
        prefix?: string;
    }): Promise<{
        objects: {
            key: string;
        }[];
    }>;
    delete(key: string): Promise<void>;
}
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
export declare function createBufferWALR2Pipeline(config: Partial<PipelineConfig>, storage: DurableObjectStorage, bucket: R2Bucket, logger?: Logger): BufferWALR2Pipeline;
export {};
//# sourceMappingURL=buffer-wal-r2.d.ts.map