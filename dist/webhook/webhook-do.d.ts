/**
 * Webhook Durable Object for KafkaLake
 *
 * Handles:
 * - Webhook subscription CRUD operations
 * - Message filtering and batching
 * - Delivery coordination and retry logic
 * - Independent lifecycle from PartitionDO
 *
 * Architecture:
 * - One WebhookDO per topic (keyed by topic name)
 * - PartitionDO notifies WebhookDO when new messages arrive
 * - WebhookDO manages all subscriptions for that topic
 */
/**
 * Environment bindings for the Webhook DO
 */
export interface WebhookEnv {
}
/**
 * Webhook Durable Object
 *
 * Manages webhook subscriptions for a single topic.
 * Receives notifications from PartitionDO when messages are produced.
 */
export declare class WebhookDO implements DurableObject {
    private state;
    private env;
    private initialized;
    private topic;
    private webhookManager?;
    private logger;
    constructor(state: DurableObjectState, env: WebhookEnv);
    /**
     * Initialize the WebhookDO
     */
    private initialize;
    /**
     * Set the topic for this WebhookDO
     */
    private setTopic;
    /**
     * Load webhook subscriptions from storage
     */
    private loadSubscriptions;
    /**
     * Save webhook subscriptions to storage
     */
    private saveSubscriptions;
    /**
     * HTTP fetch handler for the Durable Object
     */
    fetch(request: Request): Promise<Response>;
}
export default WebhookDO;
//# sourceMappingURL=webhook-do.d.ts.map