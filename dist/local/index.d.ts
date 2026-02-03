/**
 * Simple local mode for KafkaLake
 *
 * Stores messages in .kafkalake/{topic}.parquet files.
 * Consumer offsets stored in parquet key-value metadata.
 * Auto-escalates to partitioned mode when file > 100MB.
 */
import type { KafkaLakeMessage, QueryFilter, FindOptions, ConsumerGroupState, StorageBackend, AggregatePipelineStage, AggregateResult } from '../types.js';
import { type ConsumeIterator, type ConsumeOptions } from '../client/consume-iterator.js';
/**
 * Local storage backend using single parquet file per topic
 */
export declare class LocalStorage implements StorageBackend {
    private readonly basePath;
    private parquetStorage;
    private readonly messageCache;
    private readonly metadataCache;
    private readonly consumerGroupCache;
    private readonly groupMutexes;
    private readonly activeConsumers;
    private readonly loadedTopics;
    private readonly claimedOffsets;
    private readonly activeConsumerCount;
    private persistEnabled;
    private nodeModulesChecked;
    private constructor();
    /**
     * Initialize parquet storage (called lazily on first use)
     */
    private initParquetStorage;
    /**
     * Get or create a storage instance for the given path (synchronous version).
     *
     * Note: This method has a potential TOCTOU race condition under extreme concurrency.
     * For guaranteed singleton behavior under concurrent initialization, use getInstanceAsync().
     * In practice, this method is safe because:
     * 1. The constructor is lightweight (no async operations)
     * 2. Duplicate instances would be functionally equivalent
     * 3. The instance is cached after first creation
     */
    static getInstance(basePath?: string, persistEnabled?: boolean): LocalStorage;
    /**
     * Get or create a storage instance for the given path (async version).
     *
     * Uses Promise-based lazy initialization to ensure single instance creation
     * even under concurrent calls. This prevents TOCTOU race conditions.
     */
    static getInstanceAsync(basePath?: string, persistEnabled?: boolean): Promise<LocalStorage>;
    /**
     * Clear all cached data.
     *
     * @internal This method is intended for testing only. It clears all in-memory
     * caches including messages, metadata, consumer groups, and active consumers.
     * Do not call this in production code.
     */
    clearAll(): void;
    /**
     * Clear all storage instances.
     *
     * @internal This method is intended for testing only. It clears data from all
     * LocalStorage singleton instances and resets pending instance promises. This
     * ensures clean state between test runs. Do not call this in production code.
     */
    static clearAllInstances(): void;
    /**
     * Get the parquet file path for a topic (private)
     */
    private getTopicPath;
    /**
     * Get the kafkalake directory path
     */
    getKafkalakeDir(): string;
    /**
     * Get the parquet file path for a topic (public, for SQL queries)
     */
    getParquetPath(topic: string): string;
    /**
     * List all available topics by scanning the kafkalake directory
     */
    listTopics(): Promise<string[]>;
    /**
     * Get the base path for this storage instance
     */
    getBasePath(): string;
    /**
     * Check if persistence is enabled
     */
    isPersistEnabled(): boolean;
    /**
     * Get consumer group metadata path
     */
    private getConsumerGroupPath;
    /**
     * Load topic data from disk into cache if not already loaded
     */
    private ensureTopicLoaded;
    /**
     * Read messages from local parquet file
     */
    read(topic: string, _partition: number, startOffset: bigint, maxMessages: number): Promise<KafkaLakeMessage[]>;
    /**
     * Write messages to local parquet file
     */
    write(topic: string, _partition: number, messages: KafkaLakeMessage[]): Promise<void>;
    /**
     * Get partition metadata
     */
    getMetadata(topic: string, _partition: number): Promise<{
        lowWatermark: bigint;
        highWatermark: bigint;
    }>;
    /**
     * Find messages with predicate pushdown.
     *
     * When parquet storage is available, this uses hyparquet's filtering capabilities
     * to skip row groups that don't match the filter (using column statistics).
     * For in-memory cache, it falls back to post-read filtering.
     *
     * @param topic - Topic name
     * @param filter - MongoDB-style filter
     * @param options - Find options (limit, skip)
     * @returns Matching messages
     */
    findWithFilter(topic: string, filter?: QueryFilter, options?: FindOptions): Promise<KafkaLakeMessage[]>;
    /**
     * Load consumer group state
     */
    loadConsumerGroup(groupId: string): Promise<ConsumerGroupState | null>;
    /**
     * Register an active consumer for coordination
     */
    registerConsumer(groupId: string, topic: string, partition: number): void;
    /**
     * Unregister a consumer when it finishes
     */
    unregisterConsumer(groupId: string, topic: string, partition: number): void;
    /**
     * Save consumer group state
     */
    saveConsumerGroup(state: ConsumerGroupState): Promise<void>;
    /**
     * Get or create a mutex for the given key
     */
    private getMutex;
    /**
     * Atomically fetch messages for a consumer group with proper offset management.
     * This ensures two consumers in the same group don't read the same messages.
     * Uses a proper mutex to prevent race conditions between checking and acquiring the lock.
     * Messages are claimed immediately by updating the claimed offset before returning.
     *
     * Note: This method updates `claimedOffsets` for coordination, NOT `consumerGroupCache`.
     * The `consumerGroupCache` is only updated by explicit commits (saveConsumerGroup).
     */
    atomicGroupFetch<T>(groupId: string, topic: string, partition: number, startOffset: bigint, maxMessages: number): Promise<{
        messages: KafkaLakeMessage<T>[];
        claimedOffset: bigint;
    }>;
}
/**
 * Options for LocalKafkaLake
 */
export interface LocalKafkaLakeOptions {
    /** Base path for storage (default: current directory) */
    basePath?: string;
    /** Enable persistence to parquet files (default: true) */
    persist?: boolean;
    /** Clear storage on initialization (useful for tests) */
    clearStorageOnInit?: boolean;
}
/**
 * Local KafkaLake client for simple single-file mode
 */
export declare class LocalKafkaLake {
    private readonly storage;
    private readonly offsetCounters;
    private lastTimestamp;
    private readonly produceMutex;
    constructor(options?: LocalKafkaLakeOptions | string);
    /**
     * Get a unique timestamp that's guaranteed to be greater than the last one
     */
    private getUniqueTimestamp;
    /**
     * Produce a message to a topic
     */
    produce<T>(topic: string, value: T, key?: string): Promise<{
        offset: bigint;
        partition: number;
    }>;
    /**
     * Produce multiple messages
     */
    produceMany<T>(topic: string, values: T[]): Promise<{
        offsets: bigint[];
        partition: number;
    }>;
    /**
     * Produce multiple messages with keys and headers
     */
    produceManyWithKeys<T>(topic: string, messages: Array<{
        key?: string | number | Uint8Array;
        value: T;
        headers?: Record<string, string>;
    }>): Promise<{
        offsets: bigint[];
        partition: number;
    }>;
    /**
     * Find messages matching a filter.
     *
     * This method uses predicate pushdown when parquet storage is available:
     * - Filters on system fields (_offset, _ts) are pushed to parquet row group level
     * - Row groups that don't match are skipped entirely (using column statistics)
     * - Value-based filters are applied after deserialization
     *
     * For in-memory cache, standard post-read filtering is used.
     */
    find<T>(topic: string, filter?: QueryFilter, options?: FindOptions): AsyncIterable<KafkaLakeMessage<T>>;
    /**
     * Find a single message
     */
    findOne<T>(topic: string, filter?: QueryFilter): Promise<KafkaLakeMessage<T> | null>;
    /**
     * Count messages matching filter
     */
    count(topic: string, filter?: QueryFilter): Promise<number>;
    /**
     * Execute SQL query against topics using DuckDB.
     *
     * Topic parquet files are registered as virtual tables automatically.
     * The query can reference topics by name (e.g., SELECT * FROM my_topic).
     *
     * System fields available in queries:
     * - _offset: Message offset (bigint)
     * - _ts: Timestamp in nanoseconds (bigint)
     * - _partition: Partition number (int)
     * - All value fields are accessible by name (extracted from JSON value column)
     *
     * @param query - SQL query string
     * @param params - Optional positional parameters ($1, $2, etc.)
     * @returns Query results as typed array
     */
    sql<T = unknown>(query: string, params?: unknown[]): Promise<T[]>;
    /**
     * Extract topic names referenced in a SQL query by pattern-matching
     * `FROM`, `JOIN`, and `INTO` clauses.
     *
     * Uses regex to parse both unquoted and double-quoted identifiers after
     * SQL table-reference keywords. Filters out SQL reserved words to avoid
     * false positives (e.g., `FROM SELECT` would not add "SELECT" as a topic).
     *
     * @param query - The raw SQL query string
     * @param availableTopics - Known topic names used to disambiguate identifiers
     * @returns Deduplicated array of topic names found in the query
     */
    private extractTopicReferences;
    /**
     * Check if a word is a SQL reserved keyword.
     *
     * Used by `extractTopicReferences` to avoid treating SQL keywords
     * (e.g., `SELECT`, `WHERE`, `GROUP`) as topic names when they appear
     * after `FROM`, `JOIN`, or `INTO` in a query.
     *
     * @param word - The word to check (case-insensitive)
     * @returns `true` if the word is a recognized SQL reserved keyword
     */
    private isReservedWord;
    /**
     * Register a topic as a view in DuckDB.
     *
     * The view unpacks the JSON value column and adds system fields.
     * Uses DuckDB's JSON functions to properly extract and type values.
     *
     * SECURITY: All identifiers and strings are properly escaped to prevent SQL injection.
     */
    private registerTopicView;
    /**
     * Execute an aggregation pipeline on a topic
     *
     * Supports MongoDB-style aggregation stages:
     * - $match: Filter documents
     * - $group: Group by field(s) with accumulators ($sum, $avg, $min, $max, $count, $first, $last, $push)
     * - $sort: Sort results
     * - $limit: Limit results
     * - $skip: Skip results
     * - $project: Include/exclude/transform fields
     * - $unwind: Deconstruct array field
     * - $count: Count documents
     */
    aggregate<T = AggregateResult>(topic: string, pipeline: AggregatePipelineStage[]): Promise<T[]>;
    /**
     * Consume messages from a topic
     */
    consume<T>(topic: string, groupId?: string, fromBeginning?: boolean): AsyncIterable<KafkaLakeMessage<T>>;
    /**
     * Create a consume iterator with full async iterator support
     */
    consumeIterator<T>(topic: string, options: ConsumeOptions): ConsumeIterator<T>;
    /**
     * List all available topics
     */
    listTopics(): Promise<string[]>;
}
/** Export the local storage class */
export default LocalStorage;
/**
 * Re-export Iceberg catalog integration
 *
 * These exports are available when @dotdo/iceberg is installed.
 * Use `isIcebergAvailable()` to check if the module is available.
 */
export { createIcebergCatalog, isIcebergAvailable, createKafkaLakeTableSchema, createKafkaLakePartitionSpec, createKafkaLakeSortOrder, type KafkaLakeIcebergCatalog, type IcebergCatalogConfig, } from './iceberg-catalog.js';
//# sourceMappingURL=index.d.ts.map