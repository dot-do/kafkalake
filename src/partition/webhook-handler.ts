/**
 * Webhook Handler for Partition Durable Object
 *
 * Handles webhook subscription management and notification delivery.
 * Proxies webhook-related requests to the WebhookDO and WebhookQueueDO.
 *
 * Architecture:
 * - WebhookDO: Manages subscriptions and batching
 * - WebhookQueueDO: Persists pending deliveries with retry logic
 *
 * @module partition/webhook-handler
 */

import type { KafkaLakeMessage, Logger } from '../types.js'
import { noopLogger } from '../logging/index.js'
import { stringifyWithBigInt, jsonResponse } from './http-router.js'

// =============================================================================
// Type Definitions
// =============================================================================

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
  getMessagesFrom(startOffset: bigint, limit: number): KafkaLakeMessage[]
}

/**
 * Webhook context for the handler
 */
export interface WebhookContext {
  /** Topic name */
  topic: string
  /** Partition number */
  partition: number
}

// =============================================================================
// Webhook Handler
// =============================================================================

/**
 * Webhook Handler for webhook subscription and notification
 *
 * Manages webhook subscriptions by proxying requests to WebhookDO
 * and delivers notifications when new messages are produced.
 * Queue status and retry operations are proxied to WebhookQueueDO.
 */
export class WebhookHandler {
  /** Webhook DO namespace */
  private webhookNamespace?: DurableObjectNamespace | undefined

  /** Webhook Queue DO namespace for reliable delivery */
  private webhookQueueNamespace?: DurableObjectNamespace | undefined

  /** Message retriever callback */
  private messageRetriever: WebhookMessageRetriever

  /** Webhook context */
  private context: WebhookContext

  /** Structured logger */
  private logger: Logger

  constructor(
    webhookNamespace: DurableObjectNamespace | undefined,
    messageRetriever: WebhookMessageRetriever,
    context: WebhookContext,
    logger: Logger = noopLogger,
    webhookQueueNamespace?: DurableObjectNamespace | undefined,
  ) {
    this.webhookNamespace = webhookNamespace
    this.webhookQueueNamespace = webhookQueueNamespace
    this.messageRetriever = messageRetriever
    this.context = context
    this.logger = logger
  }

  /**
   * Update the webhook context (e.g., after initialization)
   */
  updateContext(context: Partial<WebhookContext>): void {
    if (context.topic !== undefined) {
      this.context.topic = context.topic
    }
    if (context.partition !== undefined) {
      this.context.partition = context.partition
    }
  }

  /**
   * Get the WebhookDO stub for this topic
   *
   * WebhookDO handles push-based delivery of messages to external endpoints.
   * One WebhookDO instance exists per topic (not per partition).
   *
   * @returns DurableObjectStub for the topic's WebhookDO, or null if unavailable
   */
  private getWebhookStub(): DurableObjectStub | null {
    if (!this.webhookNamespace || !this.context.topic) return null
    const id = this.webhookNamespace.idFromName(this.context.topic)
    return this.webhookNamespace.get(id)
  }

  /**
   * Get the WebhookQueueDO stub for this topic
   *
   * WebhookQueueDO handles persistent queue storage and reliable retry logic.
   * One WebhookQueueDO instance exists per topic (not per partition).
   *
   * @returns DurableObjectStub for the topic's WebhookQueueDO, or null if unavailable
   */
  private getWebhookQueueStub(): DurableObjectStub | null {
    if (!this.webhookQueueNamespace || !this.context.topic) return null
    const id = this.webhookQueueNamespace.idFromName(this.context.topic)
    return this.webhookQueueNamespace.get(id)
  }

  /**
   * Check if webhook functionality is available
   */
  isAvailable(): boolean {
    return this.getWebhookStub() !== null
  }

  /**
   * Check if webhook queue functionality is available
   */
  isQueueAvailable(): boolean {
    return this.getWebhookQueueStub() !== null
  }

  // ===========================================================================
  // HTTP Request Handling
  // ===========================================================================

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
  async handleWebhookRequest(request: Request, path: string, url: URL): Promise<Response | null> {
    const webhookStub = this.getWebhookStub()

    // POST /webhooks/subscribe - Register a webhook subscription
    if (request.method === 'POST' && path === '/webhooks/subscribe') {
      if (!webhookStub) {
        return jsonResponse({ error: 'WebhookDO not available' }, { status: 503 })
      }

      const body = await request.json() as Record<string, unknown>
      // Add topic to the body for WebhookDO
      body.topic = this.context.topic

      return webhookStub.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(body),
        })
      )
    }

    // POST /webhooks/flush - Flush all pending webhook deliveries
    if (request.method === 'POST' && path === '/webhooks/flush') {
      if (!webhookStub) {
        return jsonResponse({ results: {} })
      }

      return webhookStub.fetch(
        new Request('http://webhook/flush', { method: 'POST' })
      )
    }

    // GET /webhooks - List all webhook subscriptions
    if (request.method === 'GET' && path === '/webhooks') {
      if (!webhookStub) {
        return jsonResponse({ subscriptions: [] })
      }

      return webhookStub.fetch(
        new Request('http://webhook/subscriptions', { method: 'GET' })
      )
    }

    // DELETE /webhooks/:id - Unsubscribe a webhook
    if (request.method === 'DELETE' && path.startsWith('/webhooks/')) {
      if (!webhookStub) {
        return jsonResponse({ error: 'WebhookDO not available' }, { status: 503 })
      }

      const subscriptionId = path.slice('/webhooks/'.length)
      return webhookStub.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}`, {
          method: 'DELETE',
        })
      )
    }

    // GET /webhooks/:id/stats - Get webhook statistics
    if (request.method === 'GET' && path.endsWith('/stats')) {
      if (!webhookStub) {
        return jsonResponse({ error: 'WebhookDO not available' }, { status: 503 })
      }

      const subscriptionId = path.slice('/webhooks/'.length, -'/stats'.length)
      return webhookStub.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/stats`, { method: 'GET' })
      )
    }

    // POST /webhooks/:id/pause - Pause a webhook subscription
    if (request.method === 'POST' && path.endsWith('/pause')) {
      if (!webhookStub) {
        return jsonResponse({ error: 'WebhookDO not available' }, { status: 503 })
      }

      const subscriptionId = path.slice('/webhooks/'.length, -'/pause'.length)
      return webhookStub.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/pause`, { method: 'POST' })
      )
    }

    // POST /webhooks/:id/resume - Resume a webhook subscription
    if (request.method === 'POST' && path.endsWith('/resume')) {
      if (!webhookStub) {
        return jsonResponse({ error: 'WebhookDO not available' }, { status: 503 })
      }

      const subscriptionId = path.slice('/webhooks/'.length, -'/resume'.length)
      return webhookStub.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/resume`, { method: 'POST' })
      )
    }

    // GET /webhooks/:id - Get a specific webhook subscription
    if (request.method === 'GET' && path.startsWith('/webhooks/') && !path.includes('/stats')) {
      if (!webhookStub) {
        return jsonResponse({ error: 'WebhookDO not available' }, { status: 503 })
      }

      const subscriptionId = path.slice('/webhooks/'.length)
      return webhookStub.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}`, { method: 'GET' })
      )
    }

    // =========================================================================
    // Webhook Queue Routes
    // =========================================================================

    const webhookQueueStub = this.getWebhookQueueStub()

    // GET /webhook-queue/:id/status - Get queue entry status
    if (request.method === 'GET' && path.startsWith('/webhook-queue/') && path.endsWith('/status')) {
      if (!webhookQueueStub) {
        return jsonResponse({ error: 'WebhookQueueDO not available' }, { status: 503 })
      }

      const entryId = path.slice('/webhook-queue/'.length, -'/status'.length)
      return webhookQueueStub.fetch(
        new Request(`http://webhook-queue/status/${entryId}`, { method: 'GET' })
      )
    }

    // GET /webhook-queue/stats - Get queue statistics
    if (request.method === 'GET' && path === '/webhook-queue/stats') {
      if (!webhookQueueStub) {
        return jsonResponse({ error: 'WebhookQueueDO not available' }, { status: 503 })
      }

      return webhookQueueStub.fetch(
        new Request('http://webhook-queue/stats', { method: 'GET' })
      )
    }

    // GET /webhook-queue/dead-letter - List dead letter entries
    if (request.method === 'GET' && path === '/webhook-queue/dead-letter') {
      if (!webhookQueueStub) {
        return jsonResponse({ error: 'WebhookQueueDO not available' }, { status: 503 })
      }

      const limit = url.searchParams.get('limit') ?? '100'
      return webhookQueueStub.fetch(
        new Request(`http://webhook-queue/dead-letter?limit=${limit}`, { method: 'GET' })
      )
    }

    // POST /webhook-queue/:id/retry - Manually retry a dead letter entry
    if (request.method === 'POST' && path.startsWith('/webhook-queue/') && path.endsWith('/retry')) {
      if (!webhookQueueStub) {
        return jsonResponse({ error: 'WebhookQueueDO not available' }, { status: 503 })
      }

      const entryId = path.slice('/webhook-queue/'.length, -'/retry'.length)
      return webhookQueueStub.fetch(
        new Request(`http://webhook-queue/retry/${entryId}`, { method: 'POST' })
      )
    }

    // DELETE /webhook-queue/:id - Delete a queue entry
    if (request.method === 'DELETE' && path.startsWith('/webhook-queue/')) {
      if (!webhookQueueStub) {
        return jsonResponse({ error: 'WebhookQueueDO not available' }, { status: 503 })
      }

      const entryId = path.slice('/webhook-queue/'.length)
      return webhookQueueStub.fetch(
        new Request(`http://webhook-queue/entry/${entryId}`, { method: 'DELETE' })
      )
    }

    // No matching route
    return null
  }

  // ===========================================================================
  // Notification Methods
  // ===========================================================================

  /**
   * Notify WebhookDO about new messages for webhook delivery
   *
   * Sends a notification to the topic's WebhookDO with the new messages.
   * WebhookDO handles delivery to all subscribed webhook endpoints.
   *
   * @param startOffset - Offset of the first new message
   */
  async notifyWebhookDO(startOffset: bigint): Promise<void> {
    const webhookStub = this.getWebhookStub()
    if (!webhookStub) return

    // Get messages from the start offset for webhook delivery
    const messages = this.messageRetriever.getMessagesFrom(startOffset, 1000)
    if (messages.length === 0) return

    // Send notification to WebhookDO
    try {
      await webhookStub.fetch(
        new Request('http://webhook/notify', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: stringifyWithBigInt({
            topic: this.context.topic,
            partition: this.context.partition,
            startOffset: startOffset.toString(),
            messages: messages.map((m) => ({
              _offset: m._offset.toString(),
              _ts: m._ts.toString(),
              _partition: m._partition,
              _key: m._key,
              _value: m._value,
            })),
          }),
        })
      )
    } catch (error) {
      this.logger.error('Failed to notify WebhookDO', error)
    }
  }
}
