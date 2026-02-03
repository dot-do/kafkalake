/**
 * Dead Letter Queue (DLQ) Router for KafkaLake
 *
 * Routes failed messages to a DLQ topic with error metadata.
 * Tracks retry counts per message and routes to DLQ after maxRetries exhausted.
 *
 * @module dlq
 *
 * @example Using DLQRouter with a producer function
 * ```typescript
 * const dlqRouter = new DLQRouter({
 *   topic: 'orders.dlq',
 *   maxRetries: 3,
 *   includeError: true
 * }, produceFn)
 *
 * // Track a failure
 * const shouldRetry = dlqRouter.recordFailure(message, 'orders', error)
 * if (!shouldRetry) {
 *   // Message was routed to DLQ
 * }
 * ```
 */
import type { KafkaLakeMessage, DLQConfig } from '../types.js';
/**
 * Function signature for producing messages to a topic.
 * Used as a dependency injection point for the DLQ router.
 */
export type ProduceFn = (topic: string, value: unknown, key?: string) => Promise<{
    offset: bigint;
    partition: number;
}>;
/**
 * DLQRouter routes failed messages to a Dead Letter Queue topic.
 *
 * It tracks retry counts per message (identified by topic-partition-offset)
 * and routes messages to the configured DLQ topic after the maximum number
 * of retries has been exhausted.
 *
 * @example Basic usage
 * ```typescript
 * const router = new DLQRouter(
 *   { topic: 'events.dlq', maxRetries: 3, includeError: true },
 *   async (topic, value, key) => {
 *     return kafka.produce(topic, value, key)
 *   }
 * )
 *
 * try {
 *   await processMessage(msg)
 * } catch (err) {
 *   const shouldRetry = await router.handleFailure(msg, 'events', err as Error)
 *   if (shouldRetry) {
 *     // Message will be retried
 *   } else {
 *     // Message was sent to DLQ, move on
 *   }
 * }
 * ```
 */
export declare class DLQRouter {
    private config;
    private produceFn;
    private retryCounts;
    /**
     * Create a new DLQRouter.
     *
     * @param config - DLQ configuration
     * @param produceFn - Function to produce messages to a topic
     */
    constructor(config: DLQConfig, produceFn: ProduceFn);
    /**
     * Get the DLQ topic name.
     */
    get topic(): string;
    /**
     * Get the maximum number of retries before routing to DLQ.
     */
    get maxRetries(): number;
    /**
     * Get the current retry count for a message.
     *
     * @param topic - Source topic name
     * @param partition - Source partition number
     * @param offset - Source message offset
     * @returns Current retry count (0 if no failures recorded)
     */
    getRetryCount(topic: string, partition: number, offset: bigint): number;
    /**
     * Record a processing failure for a message.
     *
     * Increments the retry count. Returns true if the message should be retried,
     * false if it has been routed to the DLQ.
     *
     * @param message - The message that failed processing
     * @param sourceTopic - The topic the message was consumed from
     * @param error - The error that caused the failure
     * @returns true if the message should be retried, false if sent to DLQ
     */
    handleFailure(message: KafkaLakeMessage, sourceTopic: string, error: Error): Promise<boolean>;
    /**
     * Route a message to the DLQ topic with error metadata.
     *
     * @param message - The original message
     * @param sourceTopic - The topic the message was consumed from
     * @param error - The error that caused the failure
     * @param retryCount - Number of processing attempts
     */
    routeToDLQ(message: KafkaLakeMessage, sourceTopic: string, error: Error, retryCount: number): Promise<{
        offset: bigint;
        partition: number;
    }>;
    /**
     * Clear retry tracking for a specific message.
     *
     * Call this when a message is successfully processed to clean up
     * any accumulated retry counts.
     *
     * @param topic - Source topic name
     * @param partition - Source partition number
     * @param offset - Source message offset
     */
    clearRetryCount(topic: string, partition: number, offset: bigint): void;
    /**
     * Clear all retry tracking state.
     *
     * @internal This method is primarily intended for testing. It clears all
     * retry count tracking, which is useful for ensuring clean state between
     * test runs. Do not call this in production code.
     */
    clearAll(): void;
    /**
     * Get the number of messages currently being tracked for retries.
     */
    get trackedMessageCount(): number;
}
/**
 * Options for consumeWithDLQ helper.
 */
export interface ConsumeWithDLQOptions {
    /**
     * Callback invoked when a message is routed to the DLQ.
     * Useful for logging or metrics.
     *
     * @param message - The original message
     * @param error - The error that caused the failure
     * @param retryCount - Number of attempts made
     */
    onDLQ?: (message: KafkaLakeMessage, error: Error, retryCount: number) => void;
    /**
     * Callback invoked when a message fails but will be retried.
     *
     * @param message - The message that failed
     * @param error - The error that caused the failure
     * @param retryCount - Current retry count
     * @param maxRetries - Maximum retries configured
     */
    onRetry?: (message: KafkaLakeMessage, error: Error, retryCount: number, maxRetries: number) => void;
}
/**
 * Process an async iterable of messages with automatic DLQ routing on failure.
 *
 * Wraps a consume iterator with DLQ support. When the handler throws,
 * the message is retried up to `maxRetries` times. After exhausting retries,
 * the message is routed to the DLQ topic and processing continues with the
 * next message.
 *
 * @typeParam T - The type of message payloads
 *
 * @param messages - The async iterable of messages to process
 * @param sourceTopic - The topic name the messages are consumed from
 * @param handler - Async function to process each message
 * @param dlqRouter - The DLQRouter instance for routing failed messages
 * @param options - Optional callbacks for DLQ and retry events
 *
 * @example
 * ```typescript
 * const dlqRouter = new DLQRouter(
 *   { topic: 'orders.dlq', maxRetries: 3, includeError: true },
 *   (topic, value, key) => kafka.produce(topic, value, key)
 * )
 *
 * await consumeWithDLQ(
 *   kafka.consume('orders', { groupId: 'processor' }),
 *   'orders',
 *   async (msg) => {
 *     await processOrder(msg._value)
 *   },
 *   dlqRouter,
 *   {
 *     onDLQ: (msg, err) => console.error(`DLQ: ${err.message}`),
 *     onRetry: (msg, err, count, max) => console.warn(`Retry ${count}/${max}`)
 *   }
 * )
 * ```
 */
export declare function consumeWithDLQ<T>(messages: AsyncIterable<KafkaLakeMessage<T>>, sourceTopic: string, handler: (message: KafkaLakeMessage<T>) => Promise<void>, dlqRouter: DLQRouter, options?: ConsumeWithDLQOptions): Promise<void>;
//# sourceMappingURL=index.d.ts.map