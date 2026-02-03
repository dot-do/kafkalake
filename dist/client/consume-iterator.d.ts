/**
 * Async Iterator implementation for kafka.consume()
 *
 * This module provides a Symbol.asyncIterator interface for consuming messages
 * from KafkaLake topics. It supports:
 *
 * - Consumer group coordination with offset tracking
 * - Auto-commit with configurable intervals
 * - Circuit breaker pattern for auto-commit failures
 * - Streaming and non-streaming (batch) modes
 * - Custom message deserialization
 * - Proper cleanup on iterator close
 *
 * @module consume-iterator
 */
import type { KafkaLakeMessage, DLQConfig, Logger } from '../types.js';
/**
 * Configuration for the auto-commit circuit breaker.
 *
 * The circuit breaker protects against silent data loss by detecting
 * persistent auto-commit failures. When the failure threshold is exceeded,
 * it either throws an error or disables auto-commit depending on configuration.
 *
 * @example Default behavior (throws after 3 failures)
 * ```typescript
 * const config: AutoCommitCircuitBreakerConfig = {
 *   failureThreshold: 3,
 *   throwOnOpen: true
 * }
 * ```
 *
 * @example Silent degradation (disables auto-commit instead of throwing)
 * ```typescript
 * const config: AutoCommitCircuitBreakerConfig = {
 *   failureThreshold: 5,
 *   throwOnOpen: false
 * }
 * ```
 */
export interface AutoCommitCircuitBreakerConfig {
    /**
     * Number of consecutive auto-commit failures before the circuit breaker opens.
     * A successful commit resets the failure counter.
     * @default 3
     */
    failureThreshold?: number;
    /**
     * Behavior when the circuit breaker opens:
     * - `true`: Throws a ConsumerError on the next iteration
     * - `false`: Silently disables auto-commit and continues consuming
     * @default true
     */
    throwOnOpen?: boolean;
}
/**
 * Options for configuring the consume iterator behavior.
 *
 * @example Basic consumption from beginning
 * ```typescript
 * const options: ConsumeOptions = {
 *   fromBeginning: true,
 *   maxBatchSize: 100
 * }
 * ```
 *
 * @example Consumer group with auto-commit
 * ```typescript
 * const options: ConsumeOptions = {
 *   groupId: 'my-consumer-group',
 *   autoCommit: true,
 *   autoCommitInterval: 5000
 * }
 * ```
 *
 * @example Streaming mode (continuous consumption)
 * ```typescript
 * const options: ConsumeOptions = {
 *   streaming: true,
 *   groupId: 'stream-processor'
 * }
 * ```
 */
export interface ConsumeOptions {
    /** Consumer group ID for coordinated consumption and offset tracking */
    groupId?: string;
    /** Start consuming from the beginning of the topic (offset 0) */
    fromBeginning?: boolean;
    /**
     * Explicit starting offset. Takes precedence over `fromBeginning` and
     * stored consumer group offsets.
     */
    offset?: bigint;
    /**
     * Enable automatic offset commits.
     * @default true (when groupId is set)
     */
    autoCommit?: boolean;
    /**
     * Interval between automatic offset commits in milliseconds.
     * @default 5000
     */
    autoCommitInterval?: number;
    /**
     * Maximum number of messages to fetch per batch.
     * Also controls how many messages trigger an immediate auto-commit.
     * @default 100
     */
    maxBatchSize?: number;
    /**
     * Callback invoked when message deserialization fails.
     * Allows handling malformed messages without stopping consumption.
     */
    onDeserializationError?: (err: Error) => void;
    /**
     * General error callback for non-fatal errors (e.g., auto-commit failures).
     * Errors passed here do not stop iteration unless you re-throw them.
     */
    onError?: (err: Error) => void;
    /**
     * Custom deserializer function to transform raw message values.
     * Applied to each message's `_value` field before yielding.
     *
     * @example Parse JSON with date reviver
     * ```typescript
     * deserializer: (raw) => JSON.parse(raw, dateReviver)
     * ```
     */
    deserializer?: (raw: unknown) => unknown;
    /** Maximum retry attempts for transient failures */
    maxRetries?: number;
    /** Delay between retries in milliseconds */
    retryDelay?: number;
    /**
     * Maximum time to wait for new messages before completing iteration
     * in non-streaming mode.
     * @default 100
     */
    maxWaitMs?: number;
    /**
     * Enable streaming mode where the iterator never completes and
     * continuously waits for new messages. Set to `true` for real-time
     * processing scenarios.
     * @default false
     */
    streaming?: boolean;
    /**
     * Callback invoked when an auto-commit fails.
     * Receives the error and the consecutive failure count.
     *
     * @param error - The commit error
     * @param failureCount - Number of consecutive failures
     *
     * @remarks
     * Throwing from this callback immediately stops iteration with that error.
     * This allows custom logic to decide when to abort based on failure patterns.
     */
    onAutoCommitError?: (error: Error, failureCount: number) => void;
    /**
     * Circuit breaker configuration for auto-commit failures.
     * @default { failureThreshold: 3, throwOnOpen: true }
     */
    autoCommitCircuitBreaker?: AutoCommitCircuitBreakerConfig;
    /**
     * Dead Letter Queue configuration for failed message handling.
     *
     * When configured, messages that fail processing after `maxRetries` attempts
     * are automatically routed to the specified DLQ topic with error metadata.
     *
     * @example
     * ```typescript
     * const options: ConsumeOptions = {
     *   groupId: 'order-processor',
     *   dlq: {
     *     topic: 'orders.dlq',
     *     maxRetries: 3,
     *     includeError: true
     *   }
     * }
     * ```
     */
    dlq?: DLQConfig;
}
/**
 * Async iterator for consuming messages from a KafkaLake topic.
 *
 * Implements the AsyncIterable protocol, allowing use with `for await...of`.
 * Optionally provides a `commit()` method for manual offset commits when
 * auto-commit is disabled.
 *
 * @typeParam T - The type of message payloads
 *
 * @example Using with for-await-of
 * ```typescript
 * const consumer: ConsumeIterator<MyEvent> = kafka.consume('events')
 * for await (const msg of consumer) {
 *   await processEvent(msg._value)
 * }
 * ```
 *
 * @example Manual commit control
 * ```typescript
 * const consumer = kafka.consume('events', { autoCommit: false })
 * for await (const msg of consumer) {
 *   await processEvent(msg._value)
 *   await consumer.commit?.() // Commit after each message
 * }
 * ```
 */
export interface ConsumeIterator<T> extends AsyncIterable<KafkaLakeMessage<T>> {
    [Symbol.asyncIterator](): AsyncIterator<KafkaLakeMessage<T>>;
    /**
     * Manually commit the current offset to the consumer group.
     * Only available when a `groupId` is configured.
     * Useful when `autoCommit` is disabled for at-least-once semantics.
     */
    commit?: () => Promise<void>;
}
/**
 * Creates an async iterator for consuming messages from a KafkaLake topic.
 *
 * This is the core factory function that constructs a ConsumeIterator with
 * full support for consumer groups, auto-commit, circuit breaker patterns,
 * and both streaming and non-streaming modes.
 *
 * @typeParam T - The type of message payloads
 *
 * @param topic - The topic name to consume from
 * @param options - Configuration options for the consumer
 * @param fetchMessages - Function to fetch messages from storage
 * @param getHighWatermark - Function to get the topic's high watermark
 * @param loadConsumerGroup - Function to load committed offset for a consumer group
 * @param saveConsumerGroup - Function to save committed offset for a consumer group
 *
 * @returns An async iterable that yields messages from the topic
 *
 * @example Basic usage
 * ```typescript
 * const iterator = createConsumeIterator(
 *   'my-topic',
 *   { fromBeginning: true },
 *   fetchMessages,
 *   getHighWatermark,
 *   loadConsumerGroup,
 *   saveConsumerGroup
 * )
 *
 * for await (const msg of iterator) {
 *   console.log(msg._value)
 * }
 * ```
 */
export declare function createConsumeIterator<T>(topic: string, options: ConsumeOptions, fetchMessages: (topic: string, startOffset: bigint, maxMessages: number) => Promise<KafkaLakeMessage<T>[]>, getHighWatermark: (topic: string) => Promise<bigint>, loadConsumerGroup: (groupId: string) => Promise<bigint | undefined>, saveConsumerGroup: (groupId: string, offset: bigint) => Promise<void>, logger?: Logger): ConsumeIterator<T>;
//# sourceMappingURL=consume-iterator.d.ts.map