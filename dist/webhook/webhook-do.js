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
import { toOffset, toTimestampNs, toPartitionId } from '../types/branded-types.js';
import { noopLogger } from '../logging/index.js';
import { WebhookManager } from './index.js';
import { serializeBigIntAsNumber } from '../utils/bigint-serialization.js';
/**
 * Custom JSON stringifier that handles BigInt values
 */
function stringifyWithBigInt(obj) {
    return serializeBigIntAsNumber(obj);
}
/**
 * Create JSON Response with BigInt support
 */
function jsonResponse(data, init) {
    const body = stringifyWithBigInt(data);
    return new Response(body, {
        ...init,
        headers: {
            'Content-Type': 'application/json',
            ...init?.headers,
        },
    });
}
/**
 * Deserialize BigInt values from JSON
 * Messages come with bigint fields as strings that need to be converted back
 */
function deserializeMessage(msg) {
    return {
        _offset: toOffset(typeof msg._offset === 'string' ? BigInt(msg._offset) : BigInt(msg._offset)),
        _ts: toTimestampNs(typeof msg._ts === 'string' ? BigInt(msg._ts) : BigInt(msg._ts)),
        _partition: toPartitionId(msg._partition),
        _key: msg._key,
        _value: msg._value,
    };
}
/**
 * Webhook Durable Object
 *
 * Manages webhook subscriptions for a single topic.
 * Receives notifications from PartitionDO when messages are produced.
 */
export class WebhookDO {
    state;
    env;
    initialized = false;
    topic = '';
    webhookManager;
    logger;
    constructor(state, env) {
        this.state = state;
        this.env = env;
        this.logger = noopLogger;
        // Initialize on first access
        this.state.blockConcurrencyWhile(async () => {
            await this.initialize();
        });
    }
    /**
     * Initialize the WebhookDO
     */
    async initialize() {
        if (this.initialized)
            return;
        // Load topic name from storage
        const storedTopic = await this.state.storage.get('topic');
        if (storedTopic) {
            this.topic = storedTopic;
            this.webhookManager = new WebhookManager(this.topic);
            // Load persisted subscriptions
            await this.loadSubscriptions();
        }
        this.initialized = true;
    }
    /**
     * Set the topic for this WebhookDO
     */
    async setTopic(topic) {
        if (!this.topic) {
            this.topic = topic;
            this.webhookManager = new WebhookManager(topic);
            await this.state.storage.put('topic', topic);
        }
    }
    /**
     * Load webhook subscriptions from storage
     */
    async loadSubscriptions() {
        const stored = await this.state.storage.get('subscriptions');
        if (stored && this.webhookManager) {
            try {
                const data = JSON.parse(stored);
                const loadedManager = WebhookManager.fromJSON(data);
                // Copy subscriptions to our manager
                for (const sub of loadedManager.getAllSubscriptions()) {
                    this.webhookManager.subscribe(sub.config, sub.offset);
                }
            }
            catch {
                // Ignore parse errors, start fresh
            }
        }
    }
    /**
     * Save webhook subscriptions to storage
     */
    async saveSubscriptions() {
        if (this.webhookManager) {
            await this.state.storage.put('subscriptions', JSON.stringify(this.webhookManager.toJSON()));
        }
    }
    /**
     * HTTP fetch handler for the Durable Object
     */
    async fetch(request) {
        const url = new URL(request.url);
        const path = url.pathname;
        try {
            // POST /subscribe - Register a webhook subscription
            if (request.method === 'POST' && path === '/subscribe') {
                const body = await request.json();
                // Initialize topic if not set
                await this.setTopic(body.topic);
                if (!this.webhookManager) {
                    return jsonResponse({ error: 'Webhook manager not initialized' }, { status: 500 });
                }
                const startOffset = body.startOffset ? BigInt(body.startOffset) : 0n;
                try {
                    const subscriptionId = this.webhookManager.subscribe(body, startOffset);
                    await this.saveSubscriptions();
                    return jsonResponse({
                        subscriptionId,
                        topic: this.topic,
                        startOffset: startOffset.toString(),
                    });
                }
                catch (error) {
                    return jsonResponse({ error: error instanceof Error ? error.message : 'Failed to subscribe' }, { status: 400 });
                }
            }
            // GET /subscriptions - List all subscriptions
            if (request.method === 'GET' && path === '/subscriptions') {
                if (!this.webhookManager) {
                    return jsonResponse({ subscriptions: [] });
                }
                const subscriptions = this.webhookManager.getAllSubscriptions().map((sub) => ({
                    ...sub,
                    offset: sub.offset.toString(),
                }));
                return jsonResponse({ subscriptions });
            }
            // GET /subscriptions/:id - Get a specific subscription
            if (request.method === 'GET' && path.startsWith('/subscriptions/') && !path.includes('/stats') && !path.includes('/pause') && !path.includes('/resume')) {
                if (!this.webhookManager) {
                    return jsonResponse({ error: 'No subscriptions found' }, { status: 404 });
                }
                const subscriptionId = path.slice('/subscriptions/'.length);
                const subscription = this.webhookManager.getSubscription(subscriptionId);
                if (subscription) {
                    return jsonResponse({
                        ...subscription,
                        offset: subscription.offset.toString(),
                    });
                }
                return jsonResponse({ error: 'Subscription not found' }, { status: 404 });
            }
            // DELETE /subscriptions/:id - Delete a subscription
            if (request.method === 'DELETE' && path.startsWith('/subscriptions/')) {
                if (!this.webhookManager) {
                    return jsonResponse({ error: 'Subscription not found' }, { status: 404 });
                }
                const subscriptionId = path.slice('/subscriptions/'.length);
                const removed = this.webhookManager.unsubscribe(subscriptionId);
                if (removed) {
                    await this.saveSubscriptions();
                    return jsonResponse({ success: true, subscriptionId });
                }
                return jsonResponse({ error: 'Subscription not found' }, { status: 404 });
            }
            // POST /subscriptions/:id/pause - Pause a subscription
            if (request.method === 'POST' && path.endsWith('/pause')) {
                if (!this.webhookManager) {
                    return jsonResponse({ error: 'No subscriptions found' }, { status: 404 });
                }
                const subscriptionId = path.slice('/subscriptions/'.length, -'/pause'.length);
                this.webhookManager.pause(subscriptionId);
                await this.saveSubscriptions();
                return jsonResponse({ success: true, subscriptionId, active: false });
            }
            // POST /subscriptions/:id/resume - Resume a subscription
            if (request.method === 'POST' && path.endsWith('/resume')) {
                if (!this.webhookManager) {
                    return jsonResponse({ error: 'No subscriptions found' }, { status: 404 });
                }
                const subscriptionId = path.slice('/subscriptions/'.length, -'/resume'.length);
                this.webhookManager.resume(subscriptionId);
                await this.saveSubscriptions();
                return jsonResponse({ success: true, subscriptionId, active: true });
            }
            // GET /subscriptions/:id/stats - Get subscription statistics
            if (request.method === 'GET' && path.endsWith('/stats')) {
                if (!this.webhookManager) {
                    return jsonResponse({ error: 'No subscriptions found' }, { status: 404 });
                }
                const subscriptionId = path.slice('/subscriptions/'.length, -'/stats'.length);
                const stats = this.webhookManager.getStats(subscriptionId);
                if (stats) {
                    return jsonResponse({
                        ...stats,
                        currentOffset: stats.currentOffset.toString(),
                    });
                }
                return jsonResponse({ error: 'Subscription not found' }, { status: 404 });
            }
            // POST /notify - Receive message notifications from PartitionDO
            if (request.method === 'POST' && path === '/notify') {
                if (!this.webhookManager) {
                    // No subscriptions to notify
                    return jsonResponse({ processed: 0 });
                }
                const body = await request.json();
                // Deserialize messages
                const messages = body.messages.map(deserializeMessage);
                // Process messages through webhook manager
                const results = await this.webhookManager.processMessages(messages);
                await this.saveSubscriptions();
                // Convert results to JSON-serializable format
                const responseResults = {};
                for (const [id, result] of results) {
                    responseResults[id] = {
                        ...result,
                        lastOffset: result.lastOffset?.toString(),
                    };
                }
                return jsonResponse({
                    processed: messages.length,
                    results: responseResults,
                });
            }
            // POST /flush - Flush all pending batches
            if (request.method === 'POST' && path === '/flush') {
                if (!this.webhookManager) {
                    return jsonResponse({ results: {} });
                }
                const results = await this.webhookManager.flushAll();
                await this.saveSubscriptions();
                // Convert results to JSON-serializable format
                const responseResults = {};
                for (const [id, result] of results) {
                    responseResults[id] = {
                        ...result,
                        lastOffset: result.lastOffset?.toString(),
                    };
                }
                return jsonResponse({ results: responseResults });
            }
            return new Response('Not Found', { status: 404 });
        }
        catch (error) {
            this.logger.error('WebhookDO error', error);
            return Response.json({
                error: error instanceof Error ? error.message : 'Unknown error',
                code: 'INTERNAL_ERROR',
            }, { status: 500 });
        }
    }
}
export default WebhookDO;
//# sourceMappingURL=webhook-do.js.map