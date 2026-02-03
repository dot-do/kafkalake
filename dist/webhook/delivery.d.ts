/**
 * Webhook delivery with retry logic
 *
 * Handles:
 * - HMAC signature generation for webhook verification
 * - Exponential/linear/fixed backoff retry strategies
 * - Delivery result tracking
 */
import type { KafkaLakeMessage, WebhookConfig, WebhookDeliveryResult, WebhookRetryPolicy } from '../types.js';
/**
 * Default retry policy
 */
export declare const DEFAULT_RETRY_POLICY: Required<WebhookRetryPolicy>;
/**
 * Calculate delay based on backoff strategy
 *
 * @param attempt - Current attempt number (0-indexed)
 * @param policy - Retry policy configuration
 * @returns Delay in milliseconds
 */
export declare function calculateDelay(attempt: number, policy: Required<WebhookRetryPolicy>): number;
/**
 * Generate HMAC-SHA256 signature for webhook payload
 *
 * @param payload - JSON string payload to sign
 * @param secret - Secret key for HMAC
 * @returns Promise resolving to signature string (sha256=...)
 */
export declare function generateSignature(payload: string, secret: string): Promise<string>;
/**
 * Verify HMAC-SHA256 signature
 *
 * @param payload - JSON string payload that was signed
 * @param signature - Signature to verify (sha256=...)
 * @param secret - Secret key for HMAC
 * @returns Promise resolving to true if signature is valid
 */
export declare function verifySignature(payload: string, signature: string, secret: string): Promise<boolean>;
/**
 * Deliver a batch of messages to a webhook endpoint
 *
 * @param config - Webhook configuration
 * @param topic - Topic name
 * @param messages - Messages to deliver
 * @param subscriptionId - Subscription identifier
 * @returns Promise resolving to delivery result
 */
export declare function deliverWebhook<T>(config: WebhookConfig, topic: string, messages: KafkaLakeMessage<T>[], subscriptionId: string): Promise<WebhookDeliveryResult>;
/**
 * Webhook delivery error
 */
export declare class WebhookDeliveryError extends Error {
    readonly statusCode?: number;
    readonly attempts: number;
    readonly isRetryable: boolean;
    constructor(message: string, options: {
        statusCode?: number;
        attempts: number;
        isRetryable: boolean;
    });
}
//# sourceMappingURL=delivery.d.ts.map