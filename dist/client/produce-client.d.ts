/**
 * KafkaLake Produce Client Module
 *
 * Handles message production operations including:
 * - Single message production (produce)
 * - Batch production (produceMany)
 * - Key-based partitioning
 * - Retry logic and circuit breaker integration
 *
 * This module supports three deployment modes:
 * 1. Local mode - Direct parquet file writes
 * 2. Cloud mode - Cloudflare Durable Objects
 * 3. Remote mode - HTTP API endpoints
 *
 * @module produce-client
 */
import type { KafkaLakeOptions, ProduceMessage } from '../types.js';
import { ProducerError } from '../errors.js';
import { type RetryConfig, type FetchFunction } from '../utils/retry.js';
/**
 * Shared state interface for producer operations.
 *
 * Contains configuration and state needed for producing messages,
 * including topic partition mappings and round-robin counters.
 *
 * @interface ProducerState
 */
export interface ProducerState {
    /** Client options including bindings and endpoint configuration */
    options: KafkaLakeOptions & {
        retry?: Partial<RetryConfig>;
    };
    /** Cached partition counts per topic */
    topicPartitionCounts: Map<string, number>;
    /** Counter for round-robin partition assignment when no key is provided */
    roundRobinCounter: number;
    /** Function to retrieve partition count for a topic */
    getPartitionCount: (topic: string) => Promise<number>;
}
/**
 * Result from a single produce operation.
 *
 * @interface ProduceResult
 */
interface ProduceResult {
    /** The offset assigned to the produced message */
    offset: bigint;
    /** The partition the message was written to */
    partition: number;
}
/**
 * Result from a batch produce operation.
 *
 * @interface BatchProduceResult
 */
interface BatchProduceResult {
    /** Array of offsets assigned to each message in the batch */
    offsets: bigint[];
    /** The partition the messages were written to */
    partition: number;
}
/**
 * Compute a hash code for a string using Java-style algorithm.
 *
 * This implementation mirrors Java's String.hashCode() to ensure
 * compatibility with Kafka's default partitioner. Messages with the
 * same key will consistently route to the same partition.
 *
 * Algorithm: hash = hash * 31 + charCode (for each character)
 *
 * @param key - The string to hash
 * @returns A 32-bit signed integer hash code
 *
 * @example
 * ```typescript
 * hashCode('user-123')  // Returns consistent integer
 * hashCode('')          // Returns 0
 * ```
 */
export declare function hashCode(key: string): number;
/**
 * Determine the partition for a message based on its key.
 *
 * Implements Kafka-compatible partitioning logic:
 * - If a key is provided, uses consistent hashing to route to the same partition
 * - If no key is provided, uses round-robin distribution for load balancing
 * - If partition count is 1, always returns partition 0
 *
 * @param key - Optional message key for consistent routing
 * @param partitionCount - Total number of partitions for the topic
 * @param roundRobinCounter - Counter for round-robin assignment when no key
 * @returns The target partition number (0-indexed)
 *
 * @example Key-based partitioning
 * ```typescript
 * // Same key always routes to same partition
 * getPartitionForKey('user-123', 4, 0)  // e.g., returns 2
 * getPartitionForKey('user-123', 4, 0)  // always returns 2
 * ```
 *
 * @example Round-robin partitioning (no key)
 * ```typescript
 * getPartitionForKey(undefined, 4, 0)  // returns 0
 * getPartitionForKey(undefined, 4, 1)  // returns 1
 * getPartitionForKey(undefined, 4, 2)  // returns 2
 * ```
 */
export declare function getPartitionForKey(key: string | undefined, partitionCount: number, roundRobinCounter: number): number;
/**
 * Wrap an error as a ProducerError while preserving error context.
 *
 * Delegates to the centralized wrapError utility for consistent error wrapping
 * across all client methods.
 *
 * @param error - The original error to wrap
 * @param context - Descriptive context about where the error occurred
 * @returns A ProducerError with the original error as cause
 *
 * @example
 * ```typescript
 * try {
 *   await produce(...)
 * } catch (error) {
 *   throw wrapProducerError(error, 'Failed to produce to topic "events"')
 * }
 * ```
 */
export declare function wrapProducerError(error: unknown, context: string): ProducerError;
/**
 * Produce a single message to Cloudflare Durable Objects.
 *
 * Routes the message to the appropriate PartitionDO based on the topic
 * and partition number. Uses circuit breaker protection to prevent
 * cascading failures when a partition is unavailable.
 *
 * @param bindings - Cloudflare bindings including PARTITION namespace
 * @param topic - Target topic name
 * @param value - Message payload (will be serialized)
 * @param key - Optional message key for partitioning/lookup
 * @param partition - Target partition number (default: 0)
 * @returns Promise resolving to offset and partition of produced message
 * @throws ProducerError if the produce operation fails
 *
 * @example
 * ```typescript
 * const result = await produceToCloud(
 *   env.bindings,
 *   'user-events',
 *   { action: 'login', userId: '123' },
 *   'user-123',
 *   0
 * )
 * console.log(`Produced at offset ${result.offset}`)
 * ```
 */
export declare function produceToCloud<T>(bindings: NonNullable<KafkaLakeOptions['bindings']>, topic: string, value: T, key?: string, partition?: number): Promise<ProduceResult>;
/**
 * Produce multiple messages to Cloudflare Durable Objects with partitioning.
 *
 * Groups messages by partition and sends batches in parallel to their
 * respective PartitionDOs. Uses circuit breaker protection per partition.
 *
 * @param bindings - Cloudflare bindings including PARTITION namespace
 * @param topic - Target topic name
 * @param partitionedMessages - Messages grouped by partition number
 * @returns Promise resolving to array of batch results (offsets per partition)
 * @throws ProducerError if any partition batch fails
 *
 * @example
 * ```typescript
 * const partitioned = new Map([
 *   [0, [{ index: 0, msg: { value: 'a' } }]],
 *   [1, [{ index: 1, msg: { value: 'b' } }]],
 * ])
 * const results = await produceManyToCloudPartitioned(bindings, 'events', partitioned)
 * ```
 */
export declare function produceManyToCloudPartitioned<T>(bindings: NonNullable<KafkaLakeOptions['bindings']>, topic: string, partitionedMessages: Map<number, {
    index: number;
    msg: ProduceMessage<T>;
}[]>): Promise<BatchProduceResult[]>;
/**
 * Produce a single message to a remote KafkaLake API endpoint.
 *
 * Sends the message via HTTP POST with retry logic for transient failures.
 * Uses circuit breaker protection to prevent overwhelming a failing endpoint.
 *
 * @param endpoint - Base URL of the KafkaLake API
 * @param apiKey - Optional API key for authentication
 * @param retryConfig - Configuration for retry behavior
 * @param topic - Target topic name
 * @param value - Message payload (will be JSON serialized)
 * @param key - Optional message key for partitioning
 * @param partition - Optional target partition (server may override)
 * @param customFetch - Optional custom fetch function (e.g., Service Binding)
 * @returns Promise resolving to offset and partition of produced message
 * @throws ProducerError if the produce operation fails after retries
 *
 * @example
 * ```typescript
 * const result = await produceToRemote(
 *   'https://api.kafkalake.dev',
 *   'sk_live_xxx',
 *   { maxRetries: 3 },
 *   'events',
 *   { type: 'click', target: 'button' },
 *   'session-123'
 * )
 * ```
 */
export declare function produceToRemote<T>(endpoint: string, apiKey: string | undefined, retryConfig: Partial<RetryConfig>, topic: string, value: T, key?: string, partition?: number, customFetch?: FetchFunction): Promise<ProduceResult>;
/**
 * Produce multiple messages to a remote KafkaLake API endpoint with partitioning.
 *
 * Groups messages by partition and sends batches in parallel with retry logic.
 * Uses circuit breaker protection to prevent overwhelming a failing endpoint.
 *
 * @param endpoint - Base URL of the KafkaLake API
 * @param apiKey - Optional API key for authentication
 * @param retryConfig - Configuration for retry behavior
 * @param topic - Target topic name
 * @param partitionedMessages - Messages grouped by partition number
 * @param customFetch - Optional custom fetch function (e.g., Service Binding)
 * @returns Promise resolving to array of batch results (offsets per partition)
 * @throws ProducerError if any partition batch fails after retries
 *
 * @example
 * ```typescript
 * const partitioned = new Map([
 *   [0, [{ index: 0, msg: { value: { event: 'a' } } }]],
 *   [1, [{ index: 1, msg: { value: { event: 'b' } } }]],
 * ])
 * const results = await produceManyToRemotePartitioned(
 *   'https://api.kafkalake.dev',
 *   'sk_live_xxx',
 *   { maxRetries: 3 },
 *   'events',
 *   partitioned
 * )
 * ```
 */
export declare function produceManyToRemotePartitioned<T>(endpoint: string, apiKey: string | undefined, retryConfig: Partial<RetryConfig>, topic: string, partitionedMessages: Map<number, {
    index: number;
    msg: ProduceMessage<T>;
}[]>, customFetch?: FetchFunction): Promise<BatchProduceResult[]>;
export {};
//# sourceMappingURL=produce-client.d.ts.map