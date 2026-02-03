/**
 * Webhook Manager for KafkaLake
 *
 * Handles:
 * - Webhook subscription registration and management
 * - Message filtering before delivery
 * - Batch delivery with configurable size and timeout
 * - Offset tracking for reliable at-least-once delivery
 * - Integration with PartitionDO for message flow
 */
import type { KafkaLakeMessage, QueryFilter, WebhookConfig, WebhookDeliveryResult, WebhookSubscriptionState, Logger } from '../types.js';
/**
 * Check if a message matches a MongoDB-style filter
 *
 * @param message - Message to check
 * @param filter - Filter to apply
 * @returns True if message matches filter
 *
 * @deprecated Use matchesMessageFilter from '../utils/filter-utils.js' instead.
 * This export is maintained for backwards compatibility.
 */
export declare function matchesFilter<T>(message: KafkaLakeMessage<T>, filter?: QueryFilter): boolean;
/**
 * Filter messages based on a query filter
 *
 * @param messages - Messages to filter
 * @param filter - Optional filter to apply
 * @returns Filtered messages
 */
export declare function filterMessages<T>(messages: KafkaLakeMessage<T>[], filter?: QueryFilter): KafkaLakeMessage<T>[];
/**
 * Webhook subscription manager
 *
 * Manages webhook subscriptions for a topic, handles batching,
 * filtering, and delivery coordination.
 */
export declare class WebhookManager {
    private subscriptions;
    private topic;
    private pendingBatches;
    /** Track the cumulative byte size of pending batches */
    private pendingBatchBytes;
    private batchTimers;
    private deliveryInProgress;
    private logger;
    constructor(topic: string, logger?: Logger);
    /**
     * Subscribe to the topic with a webhook
     *
     * @param config - Webhook configuration
     * @param startOffset - Starting offset for delivery (default: 0)
     * @returns Subscription ID
     */
    subscribe(config: WebhookConfig, startOffset?: bigint): string;
    /**
     * Unsubscribe a webhook
     *
     * @param subscriptionId - Subscription to remove
     * @returns True if subscription was found and removed
     */
    unsubscribe(subscriptionId: string): boolean;
    /**
     * Get a subscription by ID
     *
     * @param subscriptionId - Subscription ID
     * @returns Subscription state or undefined
     */
    getSubscription(subscriptionId: string): WebhookSubscriptionState | undefined;
    /**
     * Get all subscriptions
     *
     * @returns Array of all subscription states
     */
    getAllSubscriptions(): WebhookSubscriptionState[];
    /**
     * Get active subscriptions
     *
     * @returns Array of active subscription states
     */
    getActiveSubscriptions(): WebhookSubscriptionState[];
    /**
     * Pause a subscription
     *
     * @param subscriptionId - Subscription to pause
     */
    pause(subscriptionId: string): void;
    /**
     * Resume a paused subscription
     *
     * @param subscriptionId - Subscription to resume
     */
    resume(subscriptionId: string): void;
    /**
     * Update subscription offset
     *
     * @param subscriptionId - Subscription ID
     * @param offset - New offset
     */
    updateOffset(subscriptionId: string, offset: bigint): void;
    /**
     * Process new messages for all active subscriptions
     *
     * Called when new messages are produced to the topic.
     * Filters messages, batches them, and triggers delivery when batch is full
     * (either by message count or payload byte size) or timeout expires.
     *
     * @param messages - New messages to process
     * @returns Promise resolving when all immediate deliveries complete
     */
    processMessages<T>(messages: KafkaLakeMessage<T>[]): Promise<Map<string, WebhookDeliveryResult>>;
    /**
     * Schedule a batch timeout for a subscription
     */
    private scheduleBatchTimeout;
    /**
     * Deliver a pending batch for a subscription
     *
     * @param subscriptionId - Subscription ID
     * @returns Delivery result or undefined if no batch to deliver
     */
    deliverBatch(subscriptionId: string): Promise<WebhookDeliveryResult | undefined>;
    /**
     * Flush all pending batches for all subscriptions
     *
     * @returns Map of subscription ID to delivery result
     */
    flushAll(): Promise<Map<string, WebhookDeliveryResult>>;
    /**
     * Get subscription statistics
     *
     * @param subscriptionId - Subscription ID
     * @returns Statistics or undefined if not found
     */
    getStats(subscriptionId: string): {
        successCount: number;
        failureCount: number;
        pendingCount: number;
        currentOffset: bigint;
        lastDeliveryAt?: number;
        lastError?: string;
    } | undefined;
    /**
     * Serialize subscription state for persistence
     *
     * @returns JSON-serializable state
     */
    toJSON(): {
        topic: string;
        subscriptions: Array<{
            config: WebhookConfig;
            topic: string;
            offset: string;
            createdAt: number;
            updatedAt: number;
            lastDeliveryAt?: number;
            lastError?: string;
            successCount: number;
            failureCount: number;
        }>;
    };
    /**
     * Restore subscription state from persistence
     *
     * @param data - Previously serialized state
     */
    static fromJSON(data: {
        topic: string;
        subscriptions: Array<{
            config: WebhookConfig;
            topic: string;
            offset: string;
            createdAt: number;
            updatedAt: number;
            lastDeliveryAt?: number;
            lastError?: string;
            successCount: number;
            failureCount: number;
        }>;
    }): WebhookManager;
}
export { deliverWebhook, generateSignature, verifySignature, calculateDelay, DEFAULT_RETRY_POLICY, WebhookDeliveryError, } from './delivery.js';
//# sourceMappingURL=index.d.ts.map