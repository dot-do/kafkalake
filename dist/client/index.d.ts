/**
 * KafkaLake Client SDK
 *
 * Main entry point for the KafkaLake API.
 * Provides produce(), consume(), find(), sql() methods.
 *
 * This module composes functionality from:
 * - produce-client.ts: Message production
 * - query-client.ts: Queries and aggregation
 * - consume-client.ts: Message consumption
 * - streaming-client.ts: Real-time streaming
 */
import type { KafkaLakeMessage, KafkaLakeOptions, QueryFilter, FindOptions, ConsumerConfig, ShareGroupConfig, Topic, ProduceMessage, PartitionConfig, StreamOptions, AggregatePipelineStage, AggregateResult, PatternSubscription, PatternMessage } from '../types.js';
import { Consumer, ShareGroup } from '../consumer/index.js';
import { type ConsumeIterator, type ConsumeOptions } from './consume-iterator.js';
import { type RetryConfig } from '../utils/retry.js';
export { MAX_SSE_MESSAGE_SIZE } from './streaming-client.js';
export type { ConsumeOptions, ConsumeIterator } from './consume-iterator.js';
/**
 * Extended options for KafkaLake client with retry configuration
 */
export interface KafkaLakeClientOptions extends KafkaLakeOptions {
    /** Retry configuration for remote operations */
    retry?: Partial<RetryConfig>;
}
/**
 * KafkaLake client class
 *
 * Provides a unified API for both local and cloud modes.
 */
export declare class KafkaLakeClient {
    private readonly options;
    private local?;
    private readonly retryConfig;
    /** Resolved per-operation timeouts (frozen after construction) */
    private readonly timeouts;
    /** Structured logger (defaults to noopLogger) */
    private readonly logger;
    /** Topic partition counts (cached) */
    private topicPartitionCounts;
    /** Round-robin counter for partitioning without keys */
    private roundRobinCounter;
    /** Interceptor chain for cross-cutting concerns */
    private readonly interceptors?;
    constructor(options?: KafkaLakeClientOptions, shouldClearInTests?: boolean);
    /**
     * Validate that a topic name is a non-empty string.
     *
     * @param topic - Topic name to validate
     * @throws {ValidationError} If topic name is empty or not a string
     * @private
     */
    private validateTopic;
    /**
     * Create a retry config with the appropriate timeout for the given operation type.
     *
     * Merges the user-provided base retry config with the per-operation timeout.
     */
    private retryConfigForOperation;
    /**
     * Get the custom fetch function (service binding fetcher) if available
     */
    private get customFetch();
    /**
     * Create a topic with the specified configuration
     */
    createTopic(name: string, config: PartitionConfig): Promise<void>;
    /**
     * Get the partition count for a topic
     */
    getPartitionCount(topic: string): Promise<number>;
    /**
     * Scale the partition count for a topic.
     *
     * **IMPORTANT:** Partitions can only be increased, never decreased.
     * Reducing partition count would orphan data in the removed partitions.
     *
     * @param topic - Topic name to scale
     * @param newPartitionCount - New partition count (must be greater than current)
     * @throws {Error} If newPartitionCount is less than or equal to current partition count
     *
     * @example
     * ```typescript
     * // Current topic has 4 partitions
     * await client.scalePartitions('events', 8) // OK - scaling up
     * await client.scalePartitions('events', 4) // Error - cannot reduce
     * await client.scalePartitions('events', 2) // Error - cannot reduce
     * ```
     */
    scalePartitions(topic: string, newPartitionCount: number): Promise<void>;
    /**
     * Get partition for a message based on key.
     *
     * Uses the configured partitioner if provided, otherwise falls back
     * to default hash-based partitioning with round-robin for keyless messages.
     */
    private getPartition;
    /**
     * Get a typed topic handle for fluent API
     */
    topic<T = unknown>(name: string): Topic<T>;
    /**
     * Produce a single message to a topic.
     *
     * Sends a message to the specified topic with optional key-based partitioning.
     * The message is automatically serialized and assigned an offset and timestamp.
     *
     * **Partitioning Behavior:**
     * - With key: Routes to a consistent partition based on key hash (same key = same partition)
     * - Without key: Uses round-robin distribution across partitions for load balancing
     *
     * **Deployment Modes:**
     * - Local mode: Writes to parquet file in `.kafkalake/` directory
     * - Cloud mode: Routes to Cloudflare Durable Object partition
     * - Remote mode: Sends HTTP POST to KafkaLake API endpoint
     *
     * @typeParam T - The type of the message payload
     * @param topic - Target topic name (will be auto-created if it doesn't exist)
     * @param value - Message payload (any serializable value)
     * @param key - Optional message key for consistent partition routing
     * @returns Promise resolving to the offset and partition of the produced message
     * @throws {ValidationError} If topic name is invalid
     * @throws {ProducerError} If the produce operation fails
     *
     * @example Basic produce
     * ```typescript
     * const { offset, partition } = await client.produce('events', { action: 'click' })
     * console.log(`Message produced at offset ${offset} in partition ${partition}`)
     * ```
     *
     * @example Produce with key for consistent routing
     * ```typescript
     * // All messages for user-123 go to the same partition
     * await client.produce('user-events', { action: 'login' }, 'user-123')
     * await client.produce('user-events', { action: 'view' }, 'user-123')
     * ```
     */
    produce<T>(topic: string, value: T, key?: string): Promise<{
        offset: bigint;
        partition: number;
    }>;
    /**
     * Produce multiple messages to a topic in a single batch.
     *
     * Efficiently sends multiple messages, grouping them by partition and
     * executing partition batches in parallel. This is more efficient than
     * calling `produce()` multiple times for high-throughput scenarios.
     *
     * **Partitioning Behavior:**
     * - Messages with keys are routed to consistent partitions
     * - Messages without keys use round-robin distribution
     * - Messages are grouped by partition and sent in parallel batches
     *
     * **Header Validation:**
     * - All header values must be strings
     * - Non-string header values will throw a ValidationError
     *
     * @typeParam T - The type of the message payloads
     * @param topic - Target topic name
     * @param messages - Array of messages to produce
     * @returns Promise resolving to array of batch results (one per partition)
     * @throws {ValidationError} If topic name is invalid or headers contain non-string values
     * @throws {ProducerError} If any batch produce operation fails
     *
     * @example Basic batch produce
     * ```typescript
     * const messages = [
     *   { value: { event: 'click', target: 'button-1' } },
     *   { value: { event: 'view', target: 'page-home' } },
     *   { value: { event: 'click', target: 'button-2' } },
     * ]
     * const results = await client.produceMany('analytics', messages)
     * // results[0].offsets contains offsets for partition 0, etc.
     * ```
     *
     * @example Batch produce with keys and headers
     * ```typescript
     * const messages = [
     *   { key: 'user-1', value: { action: 'login' }, headers: { 'x-trace-id': 'abc' } },
     *   { key: 'user-2', value: { action: 'signup' }, headers: { 'x-trace-id': 'def' } },
     *   { key: 'user-1', value: { action: 'view' }, headers: { 'x-trace-id': 'ghi' } },
     * ]
     * const results = await client.produceMany('user-events', messages)
     * ```
     */
    produceMany<T>(topic: string, messages: ProduceMessage<T>[]): Promise<{
        offsets: bigint[];
        partition: number;
    }[]>;
    /**
     * Validate that all message headers contain only string values.
     *
     * @param messages - Messages to validate
     * @throws {ValidationError} If any header value is not a string
     * @private
     */
    private validateMessageHeaders;
    /**
     * Group messages by their target partition.
     *
     * Uses key-based hashing for messages with keys, and round-robin
     * for messages without keys.
     *
     * @param topic - Topic to get partition count for
     * @param messages - Messages to group
     * @returns Map of partition number to indexed messages
     * @private
     */
    private groupMessagesByPartition;
    /**
     * Normalize a message key to a string for partition calculation.
     *
     * @param key - Key in various formats (string, number, Uint8Array, or undefined)
     * @returns String representation of the key, or undefined if no key
     * @private
     */
    private normalizeKeyToString;
    /**
     * Find messages matching a filter (MongoDB-style query)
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
     * Execute SQL query against topics
     */
    sql<T = unknown>(query: string): Promise<T[]>;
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
     *
     * @example
     * ```typescript
     * const results = await kafka.aggregate('events', [
     *   { $match: { type: 'purchase' } },
     *   { $group: { _id: '$userId', total: { $sum: '$amount' }, count: { $count: {} } } },
     *   { $sort: { total: -1 } },
     *   { $limit: 10 }
     * ])
     * ```
     */
    aggregate<T = AggregateResult>(topic: string, pipeline: AggregatePipelineStage[]): Promise<T[]>;
    /**
     * Create a consumer for the given configuration
     *
     * In cloud mode (with bindings), the consumer will coordinate with
     * ConsumerGroupDO for group management and PartitionDO for message fetching.
     */
    consumer(config: ConsumerConfig): Consumer;
    /**
     * Create a share group consumer
     */
    shareGroup<T = unknown>(config: ShareGroupConfig): ShareGroup<T>;
    /**
     * Consume messages as an async stream
     */
    consumeStream<T>(topic: string, config?: ConsumeOptions): ConsumeIterator<T>;
    /**
     * Tail a topic (like tail -f)
     *
     * When follow mode is enabled and a remote endpoint is available,
     * this will use SSE streaming for efficient real-time delivery.
     */
    tail<T>(topic: string, options?: {
        follow?: boolean;
    }): AsyncIterable<KafkaLakeMessage<T>>;
    /**
     * Stream messages in real-time using SSE (Server-Sent Events)
     *
     * This provides efficient real-time message delivery when connected
     * to a remote KafkaLake server that supports SSE streaming.
     * Falls back to polling for local/cloud modes without SSE support.
     */
    stream<T>(topic: string, options?: StreamOptions): AsyncIterable<KafkaLakeMessage<T>>;
    /**
     * List all available topics
     */
    listTopics(): Promise<string[]>;
    /**
     * List topics matching a pattern
     *
     * @param pattern - Topic pattern (e.g., 'events.*', 'logs.**')
     * @returns Array of topic names matching the pattern
     *
     * @example
     * ```typescript
     * const topics = await client.listTopicsByPattern('events.*')
     * // => ['events.click', 'events.purchase', 'events.view']
     * ```
     */
    listTopicsByPattern(pattern: string): Promise<string[]>;
    /**
     * Find messages across multiple topics matching a pattern
     *
     * @param pattern - Topic pattern (e.g., 'events.*', 'logs.**')
     * @param filter - Optional MongoDB-style query filter
     * @param options - Optional find options (limit, skip, sort)
     *
     * @example
     * ```typescript
     * for await (const msg of client.findByPattern<EventType>('events.*')) {
     *   console.log(`${msg._topic}: ${msg._value}`)
     * }
     * ```
     */
    findByPattern<T>(pattern: string, filter?: QueryFilter, options?: FindOptions): AsyncIterable<PatternMessage<T>>;
    /**
     * Subscribe to topics matching a pattern
     *
     * Returns a subscription handle that allows consuming messages from
     * all topics matching the pattern.
     *
     * @param pattern - Topic pattern (e.g., 'events.*', 'logs.**')
     * @returns Pattern subscription handle
     *
     * @example
     * ```typescript
     * const subscription = await client.subscribePattern('workflow.*')
     *
     * for await (const msg of subscription.consume()) {
     *   console.log(`${msg._topic}: ${msg._value}`)
     * }
     * ```
     */
    subscribePattern<T = unknown>(pattern: string): Promise<PatternSubscription<T>>;
}
/**
 * Create a new KafkaLake client
 */
export declare function createClient(options?: KafkaLakeOptions): KafkaLakeClient;
/**
 * Zero-config exports for simple usage
 */
export declare const kafka: {
    /**
     * Get a typed topic handle
     */
    topic<T = unknown>(name: string): Topic<T>;
    /**
     * Produce a message to a topic
     */
    produce<T>(topic: string, value: T, key?: string): Promise<{
        offset: bigint;
        partition: number;
    }>;
    /**
     * Find messages in a topic
     */
    find<T>(topic: string, filter?: QueryFilter, options?: FindOptions): AsyncIterable<KafkaLakeMessage<T>>;
    /**
     * Find a single message
     */
    findOne<T>(topic: string, filter?: QueryFilter): Promise<KafkaLakeMessage<T> | null>;
    /**
     * Count messages
     */
    count(topic: string, filter?: QueryFilter): Promise<number>;
    /**
     * Execute SQL query
     */
    sql<T = unknown>(query: string): Promise<T[]>;
    /**
     * Consume messages
     */
    consume<T>(topic: string, config?: ConsumeOptions): ConsumeIterator<T>;
    /**
     * Create a consumer
     */
    consumer(config: ConsumerConfig): Consumer<unknown>;
    /**
     * Create a share group
     */
    shareGroup<T = unknown>(config: ShareGroupConfig): ShareGroup<T>;
    /**
     * Create a topic with the specified configuration
     */
    createTopic(name: string, config: PartitionConfig): Promise<void>;
    /**
     * Get the partition count for a topic
     */
    getPartitionCount(topic: string): Promise<number>;
    /**
     * Scale the partition count for a topic
     */
    scalePartitions(topic: string, newPartitionCount: number): Promise<void>;
    /**
     * Execute an aggregation pipeline on a topic
     */
    aggregate<T = AggregateResult>(topic: string, pipeline: AggregatePipelineStage[]): Promise<T[]>;
    /**
     * Stream messages in real-time using SSE (when available)
     */
    stream<T>(topic: string, options?: StreamOptions): AsyncIterable<KafkaLakeMessage<T>>;
    /**
     * List all available topics
     */
    listTopics(): Promise<string[]>;
    /**
     * List topics matching a pattern
     */
    listTopicsByPattern(pattern: string): Promise<string[]>;
    /**
     * Find messages across topics matching a pattern
     */
    findByPattern<T>(pattern: string, filter?: QueryFilter, options?: FindOptions): AsyncIterable<PatternMessage<T>>;
    /**
     * Subscribe to topics matching a pattern
     */
    subscribePattern<T = unknown>(pattern: string): Promise<PatternSubscription<T>>;
};
export default KafkaLakeClient;
//# sourceMappingURL=index.d.ts.map