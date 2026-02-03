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
import type { ParquetMetadata } from '@dotdo/deltalake';
/**
 * Offset metadata stored in parquet file key-value metadata.
 * These values are persisted alongside the parquet data.
 */
export interface OffsetMetadata {
    /** Topic name */
    topic: string;
    /** Partition number (0-indexed) */
    partition: number;
    /** Highest committed offset (exclusive - next offset to write) */
    highWaterMark: bigint;
    /** Lowest available offset (for log compaction) */
    lowWaterMark: bigint;
    /** Metadata format version for compatibility */
    version: number;
    /** Last update timestamp in milliseconds since epoch */
    updatedAt: number;
}
/**
 * Consumer group offset metadata for tracking consumption progress.
 * Stored separately from topic metadata for isolation between groups.
 */
export interface ConsumerOffsetMetadata {
    /** Consumer group identifier */
    groupId: string;
    /** Nested map: topic -> partition -> committed offset */
    offsets: Record<string, Record<number, bigint>>;
    /** Last update timestamp in milliseconds since epoch */
    updatedAt: number;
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
    strict?: boolean;
}
/**
 * Error thrown when an offset validation fails.
 */
export declare class OffsetValidationError extends Error {
    constructor(message: string);
}
/**
 * Error thrown when a topic or partition is not found.
 */
export declare class TopicNotFoundError extends Error {
    constructor(topic: string, partition?: number);
}
/**
 * Error thrown when persistence operations fail.
 */
export declare class PersistenceError extends Error {
    constructor(message: string, cause?: Error);
}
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
export declare class OffsetTracker {
    /** Base path for metadata storage */
    private readonly basePath;
    /** In-memory cache of topic-partition metadata (topic -> partition -> metadata) */
    private readonly topicMetadata;
    /** In-memory cache of consumer group offsets (groupId -> metadata) */
    private readonly consumerOffsets;
    /** Lock manager for thread-safe operations */
    private readonly lockManager;
    /** Flag indicating if there are unsaved changes (used for cleanup tracking) */
    private isDirty;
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
    constructor(basePath: string);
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
    initialize(): Promise<void>;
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
    storeHighWaterMark(topic: string, partition: number, offset: bigint, options?: StoreOffsetOptions): Promise<void>;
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
    readCurrentOffset(topic: string, partition: number): Promise<bigint | null>;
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
    updateOffsetOnAppend(topic: string, partition: number, messages: unknown[]): Promise<bigint>;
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
    assignOffsetsToMessages(topic: string, partition: number, messages: unknown[]): Promise<bigint[]>;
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
    commitConsumerOffset(groupId: string, topic: string, partition: number, offset: bigint): Promise<void>;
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
    getConsumerOffset(groupId: string, topic: string, partition: number): Promise<bigint | null>;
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
    getConsumerGroupMetadata(groupId: string): Promise<ConsumerOffsetMetadata | null>;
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
    initializeTopic(topic: string, partition: number): Promise<bigint>;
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
    topicExists(topic: string, partition: number): Promise<boolean>;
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
    getParquetMetadata(topic: string, partition: number): Promise<ParquetMetadata>;
    /**
     * Compacts a topic-partition (placeholder for future implementation).
     *
     * In a full implementation, this would rewrite the parquet file to remove
     * deleted records and update the low water mark.
     *
     * @param topic - Topic name
     * @param partition - Partition number
     */
    compactTopic(topic: string, partition: number): Promise<void>;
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
    cleanup(): Promise<void>;
    /**
     * Loads state from disk synchronously.
     * Used in constructor for immediate availability.
     */
    private loadStateSync;
    /**
     * Loads state from disk asynchronously.
     * Provides better error handling than sync version.
     */
    private loadState;
    /**
     * Parses and loads topic metadata from JSON string.
     */
    private parseAndLoadTopicMetadata;
    /**
     * Parses and loads consumer offsets from JSON string.
     */
    private parseAndLoadConsumerOffsets;
    /**
     * Persists state immediately.
     * Each write operation persists synchronously to ensure durability.
     * This is important for recovery after restart scenarios.
     */
    private schedulePersist;
    /**
     * Persists all state to disk.
     * This is a best-effort operation - failures are silently ignored
     * to support environments without filesystem access (e.g., Cloudflare Workers).
     */
    private persistState;
    /**
     * Persists topic metadata to disk.
     */
    private persistTopicMetadata;
    /**
     * Persists consumer offsets to disk.
     */
    private persistConsumerOffsets;
    /**
     * Reads current offset synchronously from in-memory cache.
     */
    private readCurrentOffsetSync;
    /**
     * Extracts low water mark from existing metadata.
     */
    private extractLowWaterMark;
    /**
     * Creates parquet metadata object with KafkaLake-specific key-value pairs.
     */
    private createParquetMetadata;
    /**
     * Validates that topic name is non-empty.
     */
    private validateTopicName;
    /**
     * Validates that partition number is non-negative.
     */
    private validatePartition;
    /**
     * Validates that offset is non-negative.
     */
    private validateOffsetNonNegative;
    /**
     * Executes a function with exclusive access to a topic-partition.
     */
    private withLock;
}
//# sourceMappingURL=offset-tracker.d.ts.map