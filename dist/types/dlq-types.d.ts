/**
 * Dead Letter Queue (DLQ) types for KafkaLake
 */
/**
 * Configuration for a Dead Letter Queue (DLQ).
 *
 * When a consumer fails to process a message after the configured number of
 * retries, the message is routed to a DLQ topic with error metadata attached.
 *
 * @example Basic DLQ configuration
 * ```typescript
 * const dlqConfig: DLQConfig = {
 *   topic: 'orders.dlq',
 *   maxRetries: 3,
 *   includeError: true
 * }
 * ```
 *
 * @example Using with consume()
 * ```typescript
 * for await (const msg of topic.consume({
 *   groupId: 'order-processor',
 *   dlq: {
 *     topic: 'orders.dlq',
 *     maxRetries: 5,
 *     includeError: true
 *   }
 * })) {
 *   await processOrder(msg._value)
 * }
 * ```
 */
export interface DLQConfig {
    /** Topic name where failed messages are routed */
    topic: string;
    /**
     * Maximum number of retry attempts before routing to DLQ.
     * @default 3
     */
    maxRetries?: number;
    /**
     * Whether to include the error message and stack trace in the DLQ message.
     * @default false
     */
    includeError?: boolean;
}
/**
 * Message routed to a Dead Letter Queue.
 *
 * Wraps the original message with error metadata for debugging
 * and reprocessing purposes.
 *
 * @typeParam T - The type of the original message payload
 *
 * @example Consuming DLQ messages
 * ```typescript
 * for await (const msg of dlqTopic.consume()) {
 *   const dlqMsg = msg._value as DLQMessage<OrderEvent>
 *   console.log(`Failed message from ${dlqMsg._originalTopic}`)
 *   console.log(`Reason: ${dlqMsg._dlqReason}`)
 *   console.log(`Retries: ${dlqMsg._retryCount}`)
 *   console.log(`Original value:`, dlqMsg._value)
 * }
 * ```
 */
export interface DLQMessage<T = unknown> {
    /** The original message payload */
    _value: T;
    /** The original topic the message was consumed from */
    _originalTopic: string;
    /** The original partition the message was consumed from */
    _originalPartition: number;
    /** The original offset of the message */
    _originalOffset: bigint;
    /** Human-readable reason for DLQ routing */
    _dlqReason: string;
    /** Number of processing attempts before DLQ routing */
    _retryCount: number;
    /** ISO 8601 timestamp when the message was routed to DLQ */
    _failedAt: string;
    /** Original message key, if present */
    _originalKey?: string | number | Uint8Array;
    /** Original message headers, if present */
    _originalHeaders?: Record<string, string>;
    /** Error message, included when DLQConfig.includeError is true */
    _error?: string;
    /** Error stack trace, included when DLQConfig.includeError is true */
    _errorStack?: string;
}
//# sourceMappingURL=dlq-types.d.ts.map