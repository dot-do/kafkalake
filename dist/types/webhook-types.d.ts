/**
 * Webhook types for KafkaLake
 */
import type { KafkaLakeMessage } from './message-types.js';
import type { QueryFilter } from './query-types.js';
/**
 * Retry policy for webhook delivery
 */
export interface WebhookRetryPolicy {
    /** Maximum number of retry attempts (default: 3) */
    maxRetries?: number;
    /** Backoff strategy: 'exponential' | 'linear' | 'fixed' (default: 'exponential') */
    backoff?: 'exponential' | 'linear' | 'fixed';
    /** Initial delay in milliseconds (default: 1000) */
    initialDelayMs?: number;
    /** Maximum delay in milliseconds (default: 60000) */
    maxDelayMs?: number;
}
/**
 * Webhook subscription configuration
 */
export interface WebhookConfig {
    /** Unique subscription ID (auto-generated if not provided) */
    id?: string;
    /** Target webhook URL */
    webhookUrl: string;
    /** Optional filter to apply before delivery (MongoDB-style query) */
    filter?: QueryFilter;
    /** Number of messages to batch per delivery (default: 100) */
    batchSize?: number;
    /** Maximum payload size in bytes per delivery (default: 1MB) */
    maxPayloadBytes?: number;
    /** Maximum time in milliseconds to wait before sending a partial batch (default: 5000) */
    batchTimeoutMs?: number;
    /** Retry policy for failed deliveries */
    retryPolicy?: WebhookRetryPolicy;
    /** Secret key for HMAC signature verification */
    secret?: string;
    /** Custom headers to include in webhook requests */
    headers?: Record<string, string>;
    /** Whether the subscription is active (default: true) */
    active?: boolean;
    /**
     * Explicitly allow webhook without secret.
     * When true, suppresses the security warning for unsigned webhooks.
     * Use this only for development or when security is handled externally.
     */
    insecure?: boolean;
}
/**
 * Webhook delivery payload sent to the endpoint
 */
export interface WebhookPayload<T = unknown> {
    /** Array of messages being delivered */
    messages: KafkaLakeMessage<T>[];
    /** Delivery metadata */
    metadata: {
        /** Topic name */
        topic: string;
        /** Partition number */
        partition: number;
        /** Offset range: first offset in batch */
        firstOffset: bigint;
        /** Offset range: last offset in batch */
        lastOffset: bigint;
        /** Number of messages in batch */
        messageCount: number;
        /** Delivery attempt number (1-based) */
        attempt: number;
        /** Subscription ID */
        subscriptionId: string;
        /** Timestamp when delivery was initiated */
        timestamp: string;
    };
}
/**
 * Webhook delivery result
 */
export interface WebhookDeliveryResult {
    /** Whether delivery was successful */
    success: boolean;
    /** HTTP status code from webhook endpoint */
    statusCode?: number;
    /** Error message if delivery failed */
    error?: string;
    /** Number of attempts made */
    attempts: number;
    /** Duration in milliseconds */
    durationMs: number;
    /** Offset of last successfully delivered message */
    lastOffset?: bigint;
}
/**
 * Webhook subscription state (persisted)
 */
export interface WebhookSubscriptionState {
    /** Subscription configuration */
    config: WebhookConfig;
    /** Topic this subscription is for */
    topic: string;
    /** Current committed offset (next offset to deliver) */
    offset: bigint;
    /** Created timestamp */
    createdAt: number;
    /** Last updated timestamp */
    updatedAt: number;
    /** Last successful delivery timestamp */
    lastDeliveryAt?: number;
    /** Last delivery error */
    lastError?: string;
    /** Total successful deliveries */
    successCount: number;
    /** Total failed deliveries */
    failureCount: number;
}
//# sourceMappingURL=webhook-types.d.ts.map