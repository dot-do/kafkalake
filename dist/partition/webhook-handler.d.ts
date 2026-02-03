/**
 * Webhook Handler for Partition Durable Object
 *
 * Handles webhook subscription management and notification delivery.
 * Proxies webhook-related requests to the WebhookDO and delivers
 * notifications when new messages are produced.
 *
 * @module partition/webhook-handler
 */
import type { KafkaLakeMessage, Logger } from '../types.js';
/**
 * Message retrieval callback interface for webhooks
 */
export interface WebhookMessageRetriever {
    /**
     * Get messages starting from a specific offset
     *
     * @param startOffset - Offset to start reading from (inclusive)
     * @param limit - Maximum number of messages to return
     * @returns Array of messages
     */
    getMessagesFrom(startOffset: bigint, limit: number): KafkaLakeMessage[];
}
/**
 * Webhook context for the handler
 */
export interface WebhookContext {
    /** Topic name */
    topic: string;
    /** Partition number */
    partition: number;
}
/**
 * Webhook Handler for webhook subscription and notification
 *
 * Manages webhook subscriptions by proxying requests to WebhookDO
 * and delivers notifications when new messages are produced.
 */
export declare class WebhookHandler {
    /** Webhook DO namespace */
    private webhookNamespace?;
    /** Message retriever callback */
    private messageRetriever;
    /** Webhook context */
    private context;
    /** Structured logger */
    private logger;
    constructor(webhookNamespace: DurableObjectNamespace | undefined, messageRetriever: WebhookMessageRetriever, context: WebhookContext, logger?: Logger);
    /**
     * Update the webhook context (e.g., after initialization)
     */
    updateContext(context: Partial<WebhookContext>): void;
    /**
     * Get the WebhookDO stub for this topic
     *
     * WebhookDO handles push-based delivery of messages to external endpoints.
     * One WebhookDO instance exists per topic (not per partition).
     *
     * @returns DurableObjectStub for the topic's WebhookDO, or null if unavailable
     */
    private getWebhookStub;
    /**
     * Check if webhook functionality is available
     */
    isAvailable(): boolean;
    /**
     * Handle webhook-related HTTP requests
     *
     * Routes webhook requests to the appropriate WebhookDO endpoint.
     *
     * @param request - HTTP request
     * @param path - Request path
     * @param url - Parsed URL
     * @returns Response or null if the path doesn't match webhook routes
     */
    handleWebhookRequest(request: Request, path: string, url: URL): Promise<Response | null>;
    /**
     * Notify WebhookDO about new messages for webhook delivery
     *
     * Sends a notification to the topic's WebhookDO with the new messages.
     * WebhookDO handles delivery to all subscribed webhook endpoints.
     *
     * @param startOffset - Offset of the first new message
     */
    notifyWebhookDO(startOffset: bigint): Promise<void>;
}
//# sourceMappingURL=webhook-handler.d.ts.map