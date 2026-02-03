/**
 * Webhook delivery with retry logic
 *
 * Handles:
 * - HMAC signature generation for webhook verification
 * - Exponential/linear/fixed backoff retry strategies
 * - Delivery result tracking
 */
import { assertNever } from '../types/utility-types.js';
import { RetryableError, categorizeStatusCode } from '../errors.js';
import { serializeBigInt } from '../utils/bigint-serialization.js';
import { DEFAULT_CONFIG } from '../config.js';
/**
 * Default retry policy
 */
export const DEFAULT_RETRY_POLICY = {
    maxRetries: DEFAULT_CONFIG.webhook.maxRetries,
    backoff: 'exponential',
    initialDelayMs: DEFAULT_CONFIG.webhook.initialDelayMs,
    maxDelayMs: DEFAULT_CONFIG.webhook.maxDelayMs,
};
/**
 * Calculate delay based on backoff strategy
 *
 * @param attempt - Current attempt number (0-indexed)
 * @param policy - Retry policy configuration
 * @returns Delay in milliseconds
 */
export function calculateDelay(attempt, policy) {
    let delay;
    switch (policy.backoff) {
        case 'exponential':
            // 2^attempt * initialDelay (1s, 2s, 4s, 8s, ...)
            delay = Math.pow(2, attempt) * policy.initialDelayMs;
            break;
        case 'linear':
            // (attempt + 1) * initialDelay (1s, 2s, 3s, 4s, ...)
            delay = (attempt + 1) * policy.initialDelayMs;
            break;
        case 'fixed':
            // Always the same delay
            delay = policy.initialDelayMs;
            break;
        default:
            assertNever(policy.backoff);
    }
    // Add jitter (0-10% of delay) to prevent thundering herd
    const jitter = delay * 0.1 * Math.random();
    delay = Math.floor(delay + jitter);
    // Cap at maximum delay
    return Math.min(delay, policy.maxDelayMs);
}
/**
 * Generate HMAC-SHA256 signature for webhook payload
 *
 * @param payload - JSON string payload to sign
 * @param secret - Secret key for HMAC
 * @returns Promise resolving to signature string (sha256=...)
 */
export async function generateSignature(payload, secret) {
    const encoder = new TextEncoder();
    const keyData = encoder.encode(secret);
    const payloadData = encoder.encode(payload);
    // Import the secret key
    const key = await crypto.subtle.importKey('raw', keyData, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
    // Sign the payload
    const signature = await crypto.subtle.sign('HMAC', key, payloadData);
    // Convert to hex string
    const hexSignature = Array.from(new Uint8Array(signature))
        .map((b) => b.toString(16).padStart(2, '0'))
        .join('');
    return `sha256=${hexSignature}`;
}
/**
 * Verify HMAC-SHA256 signature
 *
 * @param payload - JSON string payload that was signed
 * @param signature - Signature to verify (sha256=...)
 * @param secret - Secret key for HMAC
 * @returns Promise resolving to true if signature is valid
 */
export async function verifySignature(payload, signature, secret) {
    const expectedSignature = await generateSignature(payload, secret);
    return signature === expectedSignature;
}
/**
 * Custom JSON stringifier that handles BigInt values
 * Serializes BigInt as strings to preserve precision
 *
 * Uses safe object-based encoding to prevent data corruption
 * when messages contain marker-like strings.
 */
function stringifyPayload(payload) {
    return serializeBigInt(payload);
}
/**
 * Sleep for a given number of milliseconds
 */
function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
/**
 * Deliver a batch of messages to a webhook endpoint
 *
 * @param config - Webhook configuration
 * @param topic - Topic name
 * @param messages - Messages to deliver
 * @param subscriptionId - Subscription identifier
 * @returns Promise resolving to delivery result
 */
export async function deliverWebhook(config, topic, messages, subscriptionId) {
    if (messages.length === 0) {
        return {
            success: true,
            attempts: 0,
            durationMs: 0,
        };
    }
    const startTime = Date.now();
    const retryPolicy = {
        ...DEFAULT_RETRY_POLICY,
        ...config.retryPolicy,
    };
    // Construct payload
    const firstMessage = messages[0];
    const lastMessage = messages[messages.length - 1];
    const payload = {
        messages,
        metadata: {
            topic,
            partition: firstMessage._partition,
            firstOffset: firstMessage._offset,
            lastOffset: lastMessage._offset,
            messageCount: messages.length,
            attempt: 1,
            subscriptionId,
            timestamp: new Date().toISOString(),
        },
    };
    let lastError;
    let lastStatusCode;
    for (let attempt = 0; attempt <= retryPolicy.maxRetries; attempt++) {
        // Update attempt number in payload
        payload.metadata.attempt = attempt + 1;
        try {
            const payloadJson = stringifyPayload(payload);
            // Build headers
            const headers = {
                'Content-Type': 'application/json',
                'X-KafkaLake-Topic': topic,
                'X-KafkaLake-Subscription': subscriptionId,
                'X-KafkaLake-Delivery-Attempt': String(attempt + 1),
                ...config.headers,
            };
            // Add signature if secret is configured, otherwise add security warning header
            if (config.secret) {
                const signature = await generateSignature(payloadJson, config.secret);
                headers['X-KafkaLake-Signature'] = signature;
            }
            else {
                headers['X-KafkaLake-Security-Warning'] =
                    'Webhook delivery is unsigned. Configure a secret for secure webhook verification.';
            }
            // Make the request
            const response = await fetch(config.webhookUrl, {
                method: 'POST',
                headers,
                body: payloadJson,
            });
            lastStatusCode = response.status;
            // Check if successful
            if (response.ok) {
                return {
                    success: true,
                    statusCode: response.status,
                    attempts: attempt + 1,
                    durationMs: Date.now() - startTime,
                    lastOffset: lastMessage._offset,
                };
            }
            // Categorize the error
            const category = categorizeStatusCode(response.status);
            if (category === 'permanent') {
                // Don't retry permanent errors (4xx except rate limiting)
                return {
                    success: false,
                    statusCode: response.status,
                    error: `Permanent error: ${response.status} ${response.statusText}`,
                    attempts: attempt + 1,
                    durationMs: Date.now() - startTime,
                };
            }
            // Retryable error - continue loop
            lastError = new RetryableError(`Webhook delivery failed: ${response.status} ${response.statusText}`, { statusCode: response.status, attempts: attempt + 1 });
            // Check for Retry-After header
            const retryAfter = response.headers.get('Retry-After');
            let delayMs = calculateDelay(attempt, retryPolicy);
            if (retryAfter) {
                const retryAfterSeconds = parseInt(retryAfter, 10);
                if (!isNaN(retryAfterSeconds)) {
                    delayMs = Math.min(retryAfterSeconds * 1000, retryPolicy.maxDelayMs);
                }
            }
            // Wait before retrying (unless this is the last attempt)
            if (attempt < retryPolicy.maxRetries) {
                await sleep(delayMs);
            }
        }
        catch (error) {
            // Network or other error
            lastError = error instanceof Error ? error : new Error(String(error));
            // Wait before retrying (unless this is the last attempt)
            if (attempt < retryPolicy.maxRetries) {
                const delayMs = calculateDelay(attempt, retryPolicy);
                await sleep(delayMs);
            }
        }
    }
    // All retries exhausted
    return {
        success: false,
        statusCode: lastStatusCode,
        error: lastError?.message ?? 'Unknown error',
        attempts: retryPolicy.maxRetries + 1,
        durationMs: Date.now() - startTime,
    };
}
/**
 * Webhook delivery error
 */
export class WebhookDeliveryError extends Error {
    statusCode;
    attempts;
    isRetryable;
    constructor(message, options) {
        super(message);
        this.name = 'WebhookDeliveryError';
        this.statusCode = options.statusCode;
        this.attempts = options.attempts;
        this.isRetryable = options.isRetryable;
    }
}
//# sourceMappingURL=delivery.js.map