/**
 * Consumer and share group types for KafkaLake
 */
import type { KafkaLakeMessage } from './message-types.js';
/**
 * Configuration for consumer groups.
 *
 * Consumer groups enable parallel processing with automatic offset tracking.
 * Multiple consumers with the same `groupId` share the workload across partitions.
 *
 * @example Basic consumer configuration
 * ```typescript
 * const config: ConsumerConfig = {
 *   groupId: 'my-service',
 *   topics: ['orders', 'payments'],
 *   fromBeginning: true
 * }
 * ```
 *
 * @example Configure auto-commit and batching
 * ```typescript
 * const config: ConsumerConfig = {
 *   groupId: 'batch-processor',
 *   topics: ['events'],
 *   autoCommitInterval: 10000,  // commit every 10 seconds
 *   maxBatchSize: 500,          // process up to 500 messages at once
 *   fromBeginning: false        // start from latest (default)
 * }
 * ```
 *
 * @example Using with consume()
 * ```typescript
 * const topic = kafka.topic<OrderEvent>('orders')
 *
 * for await (const message of topic.consume({
 *   groupId: 'order-processor',
 *   fromBeginning: true,
 *   maxBatchSize: 100
 * })) {
 *   await processOrder(message._value)
 * }
 * ```
 *
 * @example Multiple consumers sharing workload
 * ```typescript
 * // In service instance 1
 * topic.consume({ groupId: 'workers' })
 *
 * // In service instance 2 (same groupId = shares partitions)
 * topic.consume({ groupId: 'workers' })
 *
 * // Different groupId = independent consumption
 * topic.consume({ groupId: 'analytics' })
 * ```
 */
export interface ConsumerConfig {
    /** Consumer group ID */
    groupId: string;
    /** Topics to subscribe to */
    topics?: string[];
    /** Auto-commit interval in ms (default: 5000) */
    autoCommitInterval?: number;
    /** Start from beginning or latest (default: latest) */
    fromBeginning?: boolean;
    /** Maximum messages per batch */
    maxBatchSize?: number;
}
/**
 * Consumer group state
 */
export interface ConsumerGroupState {
    /** Group ID */
    groupId: string;
    /** Committed offsets per topic-partition */
    offsets: Record<string, Record<number, bigint>>;
    /** Last updated timestamp */
    updatedAt: number;
}
/**
 * Share group configuration (KIP-932 style).
 *
 * Share groups enable multiple consumers to process messages cooperatively,
 * with message-level acknowledgment and automatic redelivery on failure.
 * Unlike consumer groups, share groups don't assign partitions exclusively.
 *
 * @example Basic share group
 * ```typescript
 * const config: ShareGroupConfig = {
 *   groupId: 'worker-pool',
 *   topics: ['tasks'],
 *   maxInflight: 10
 * }
 * ```
 *
 * @example Configure acquisition timeout
 * ```typescript
 * const config: ShareGroupConfig = {
 *   groupId: 'processors',
 *   topics: ['jobs'],
 *   acquisitionTimeout: 30000,  // 30 seconds to process
 *   maxInflight: 5
 * }
 *
 * // If message not acknowledged within timeout, it's redelivered
 * ```
 *
 * @example Using share groups for work distribution
 * ```typescript
 * // Multiple workers can process from the same share group
 * // Each message is delivered to exactly one worker
 *
 * for await (const msg of topic.shareConsume({
 *   groupId: 'image-processors',
 *   maxInflight: 3
 * })) {
 *   try {
 *     await processImage(msg._value)
 *     await msg.ack()  // acknowledge success
 *   } catch (err) {
 *     await msg.nack() // return message for redelivery
 *   }
 * }
 * ```
 */
export interface ShareGroupConfig {
    /** Share group ID */
    groupId: string;
    /** Topics to subscribe to */
    topics?: string[];
    /** Acquisition timeout in ms */
    acquisitionTimeout?: number;
    /** Maximum in-flight messages */
    maxInflight?: number;
}
/**
 * Share group message states
 */
export type ShareMessageState = 'available' | 'acquired' | 'accepted' | 'rejected' | 'released';
/**
 * Acquired message from share group
 */
export interface AcquiredMessage<T = unknown> extends KafkaLakeMessage<T> {
    /** Acquisition ID for ACK/NACK */
    _acquisitionId: string;
    /** Acquisition timestamp */
    _acquiredAt: number;
}
//# sourceMappingURL=consumer-types.d.ts.map