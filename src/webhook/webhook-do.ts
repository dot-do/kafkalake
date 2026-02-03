/**
 * Webhook Durable Object for KafkaLake
 *
 * Handles:
 * - Webhook subscription CRUD operations
 * - Message filtering and batching
 * - Delivery coordination via WebhookQueueDO
 * - Independent lifecycle from PartitionDO
 *
 * Architecture:
 * - One WebhookDO per topic (keyed by topic name)
 * - PartitionDO notifies WebhookDO when new messages arrive
 * - WebhookDO manages all subscriptions for that topic
 * - Deliveries are enqueued to WebhookQueueDO for reliable retry handling
 */

import type {
  KafkaLakeMessage,
  WebhookConfig,
  WebhookDeliveryResult,
  WebhookSubscriptionState,
  WebhookEnqueueResult,
  QueryFilter,
  Logger,
} from '../types.js'
import { toOffset, toTimestampNs, toPartitionId } from '../types/branded-types.js'
import { noopLogger } from '../logging/index.js'
import { WebhookManager, filterMessages } from './index.js'
import { serializeBigIntAsNumber, serializeBigInt } from '../utils/bigint-serialization.js'
import { DEFAULT_CONFIG } from '../config.js'

/**
 * Environment bindings for the Webhook DO
 */
export interface WebhookEnv {
  /** WebhookQueueDO namespace for reliable delivery */
  WEBHOOK_QUEUE?: DurableObjectNamespace
}

/**
 * Custom JSON stringifier that handles BigInt values
 */
function stringifyWithBigInt(obj: object): string {
  return serializeBigIntAsNumber(obj)
}

/**
 * Create JSON Response with BigInt support
 */
function jsonResponse(data: object, init?: ResponseInit): Response {
  const body = stringifyWithBigInt(data)
  return new Response(body, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      ...init?.headers,
    },
  })
}

/**
 * Deserialize BigInt values from JSON
 * Messages come with bigint fields as strings that need to be converted back
 */
function deserializeMessage(msg: Record<string, unknown>): KafkaLakeMessage {
  return {
    _offset: toOffset(typeof msg._offset === 'string' ? BigInt(msg._offset) : BigInt(msg._offset as number)),
    _ts: toTimestampNs(typeof msg._ts === 'string' ? BigInt(msg._ts) : BigInt(msg._ts as number)),
    _partition: toPartitionId(msg._partition as number),
    _key: msg._key as string | number | Uint8Array | undefined,
    _value: msg._value,
  }
}

/**
 * Webhook Durable Object
 *
 * Manages webhook subscriptions for a single topic.
 * Receives notifications from PartitionDO when messages are produced.
 * Enqueues deliveries to WebhookQueueDO for reliable retry handling.
 */
export class WebhookDO implements DurableObject {
  private state: DurableObjectState
  private env: WebhookEnv
  private initialized: boolean = false
  private topic: string = ''
  private webhookManager?: WebhookManager
  private logger: Logger

  constructor(state: DurableObjectState, env: WebhookEnv) {
    this.state = state
    this.env = env
    this.logger = noopLogger

    // Initialize on first access
    this.state.blockConcurrencyWhile(async () => {
      await this.initialize()
    })
  }

  /**
   * Get the WebhookQueueDO stub for this topic
   */
  private getQueueStub(): DurableObjectStub | null {
    if (!this.env.WEBHOOK_QUEUE || !this.topic) return null
    const id = this.env.WEBHOOK_QUEUE.idFromName(this.topic)
    return this.env.WEBHOOK_QUEUE.get(id)
  }

  /**
   * Enqueue a webhook delivery to the queue DO
   */
  private async enqueueDelivery(
    subscription: WebhookSubscriptionState,
    messages: KafkaLakeMessage[]
  ): Promise<WebhookEnqueueResult | null> {
    const queueStub = this.getQueueStub()
    if (!queueStub) {
      // Queue not available, fall back to fire-and-forget behavior
      this.logger.warn('WebhookQueueDO not available, webhook delivery may be lost on failure')
      return null
    }

    const firstMessage = messages[0]
    const lastMessage = messages[messages.length - 1]

    // Build the payload that will be delivered
    const payload = {
      webhookUrl: subscription.config.webhookUrl,
      secret: subscription.config.secret,
      headers: subscription.config.headers,
      messages: messages,
      topic: this.topic,
      subscriptionId: subscription.config.id,
      metadata: {
        topic: this.topic,
        partition: firstMessage?._partition ?? 0,
        firstOffset: firstMessage?._offset ?? 0n,
        lastOffset: lastMessage?._offset ?? 0n,
        messageCount: messages.length,
      },
    }

    try {
      const response = await queueStub.fetch(
        new Request('http://webhook-queue/enqueue', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookId: subscription.config.id,
            topic: this.topic,
            payload: serializeBigInt(payload),
            maxRetries: subscription.config.retryPolicy?.maxRetries ?? DEFAULT_CONFIG.webhookQueue.maxRetries,
          }),
        })
      )

      if (!response.ok) {
        const errorBody = await response.text()
        this.logger.error('Failed to enqueue webhook delivery', { status: response.status, body: errorBody })
        return { success: false, entryId: '', error: errorBody }
      }

      return await response.json() as WebhookEnqueueResult
    } catch (error) {
      this.logger.error('Error enqueuing webhook delivery', error)
      return { success: false, entryId: '', error: error instanceof Error ? error.message : 'Unknown error' }
    }
  }

  /**
   * Initialize the WebhookDO
   */
  private async initialize(): Promise<void> {
    if (this.initialized) return

    // Load topic name from storage
    const storedTopic = await this.state.storage.get<string>('topic')
    if (storedTopic) {
      this.topic = storedTopic
      this.webhookManager = new WebhookManager(this.topic)

      // Load persisted subscriptions
      await this.loadSubscriptions()
    }

    this.initialized = true
  }

  /**
   * Set the topic for this WebhookDO
   */
  private async setTopic(topic: string): Promise<void> {
    if (!this.topic) {
      this.topic = topic
      this.webhookManager = new WebhookManager(topic)
      await this.state.storage.put('topic', topic)
    }
  }

  /**
   * Load webhook subscriptions from storage
   */
  private async loadSubscriptions(): Promise<void> {
    const stored = await this.state.storage.get<string>('subscriptions')
    if (stored && this.webhookManager) {
      try {
        const data = JSON.parse(stored)
        const loadedManager = WebhookManager.fromJSON(data)
        // Copy subscriptions to our manager
        for (const sub of loadedManager.getAllSubscriptions()) {
          this.webhookManager.subscribe(sub.config, sub.offset)
        }
      } catch {
        // Ignore parse errors, start fresh
      }
    }
  }

  /**
   * Save webhook subscriptions to storage
   */
  private async saveSubscriptions(): Promise<void> {
    if (this.webhookManager) {
      await this.state.storage.put(
        'subscriptions',
        JSON.stringify(this.webhookManager.toJSON())
      )
    }
  }

  /**
   * HTTP fetch handler for the Durable Object
   */
  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url)
    const path = url.pathname

    try {
      // POST /subscribe - Register a webhook subscription
      if (request.method === 'POST' && path === '/subscribe') {
        const body = await request.json() as WebhookConfig & {
          topic: string
          startOffset?: string
        }

        // Initialize topic if not set
        await this.setTopic(body.topic)

        if (!this.webhookManager) {
          return jsonResponse({ error: 'Webhook manager not initialized' }, { status: 500 })
        }

        const startOffset = body.startOffset ? BigInt(body.startOffset) : 0n

        try {
          const subscriptionId = this.webhookManager.subscribe(body, startOffset)
          await this.saveSubscriptions()

          return jsonResponse({
            subscriptionId,
            topic: this.topic,
            startOffset: startOffset.toString(),
          })
        } catch (error) {
          return jsonResponse(
            { error: error instanceof Error ? error.message : 'Failed to subscribe' },
            { status: 400 }
          )
        }
      }

      // GET /subscriptions - List all subscriptions
      if (request.method === 'GET' && path === '/subscriptions') {
        if (!this.webhookManager) {
          return jsonResponse({ subscriptions: [] })
        }

        const subscriptions = this.webhookManager.getAllSubscriptions().map((sub) => ({
          ...sub,
          offset: sub.offset.toString(),
        }))

        return jsonResponse({ subscriptions })
      }

      // GET /subscriptions/:id - Get a specific subscription
      if (request.method === 'GET' && path.startsWith('/subscriptions/') && !path.includes('/stats') && !path.includes('/pause') && !path.includes('/resume')) {
        if (!this.webhookManager) {
          return jsonResponse({ error: 'No subscriptions found' }, { status: 404 })
        }

        const subscriptionId = path.slice('/subscriptions/'.length)
        const subscription = this.webhookManager.getSubscription(subscriptionId)

        if (subscription) {
          return jsonResponse({
            ...subscription,
            offset: subscription.offset.toString(),
          })
        }

        return jsonResponse({ error: 'Subscription not found' }, { status: 404 })
      }

      // DELETE /subscriptions/:id - Delete a subscription
      if (request.method === 'DELETE' && path.startsWith('/subscriptions/')) {
        if (!this.webhookManager) {
          return jsonResponse({ error: 'Subscription not found' }, { status: 404 })
        }

        const subscriptionId = path.slice('/subscriptions/'.length)
        const removed = this.webhookManager.unsubscribe(subscriptionId)

        if (removed) {
          await this.saveSubscriptions()
          return jsonResponse({ success: true, subscriptionId })
        }

        return jsonResponse({ error: 'Subscription not found' }, { status: 404 })
      }

      // POST /subscriptions/:id/pause - Pause a subscription
      if (request.method === 'POST' && path.endsWith('/pause')) {
        if (!this.webhookManager) {
          return jsonResponse({ error: 'No subscriptions found' }, { status: 404 })
        }

        const subscriptionId = path.slice('/subscriptions/'.length, -'/pause'.length)
        this.webhookManager.pause(subscriptionId)
        await this.saveSubscriptions()

        return jsonResponse({ success: true, subscriptionId, active: false })
      }

      // POST /subscriptions/:id/resume - Resume a subscription
      if (request.method === 'POST' && path.endsWith('/resume')) {
        if (!this.webhookManager) {
          return jsonResponse({ error: 'No subscriptions found' }, { status: 404 })
        }

        const subscriptionId = path.slice('/subscriptions/'.length, -'/resume'.length)
        this.webhookManager.resume(subscriptionId)
        await this.saveSubscriptions()

        return jsonResponse({ success: true, subscriptionId, active: true })
      }

      // GET /subscriptions/:id/stats - Get subscription statistics
      if (request.method === 'GET' && path.endsWith('/stats')) {
        if (!this.webhookManager) {
          return jsonResponse({ error: 'No subscriptions found' }, { status: 404 })
        }

        const subscriptionId = path.slice('/subscriptions/'.length, -'/stats'.length)
        const stats = this.webhookManager.getStats(subscriptionId)

        if (stats) {
          return jsonResponse({
            ...stats,
            currentOffset: stats.currentOffset.toString(),
          })
        }

        return jsonResponse({ error: 'Subscription not found' }, { status: 404 })
      }

      // POST /notify - Receive message notifications from PartitionDO
      if (request.method === 'POST' && path === '/notify') {
        if (!this.webhookManager) {
          // No subscriptions to notify
          return jsonResponse({ processed: 0 })
        }

        const body = await request.json() as {
          topic: string
          partition: number
          startOffset: string
          messages: Array<Record<string, unknown>>
        }

        // Deserialize messages
        const messages = body.messages.map(deserializeMessage)

        // Get active subscriptions
        const activeSubscriptions = this.webhookManager.getActiveSubscriptions()
        const enqueueResults: Record<string, { success: boolean; entryId?: string; error?: string }> = {}

        // For each active subscription, filter messages and enqueue delivery
        for (const subscription of activeSubscriptions) {
          // Filter messages for this subscription (respect offset and filter)
          const filteredMessages = filterMessages(
            messages.filter((m) => m._offset >= subscription.offset),
            subscription.config.filter
          )

          if (filteredMessages.length === 0) continue

          // Batch messages according to subscription config
          const batchSize = subscription.config.batchSize ?? DEFAULT_CONFIG.webhook.defaultBatchSize
          const batches: KafkaLakeMessage[][] = []

          for (let i = 0; i < filteredMessages.length; i += batchSize) {
            batches.push(filteredMessages.slice(i, i + batchSize))
          }

          // Enqueue each batch
          const subscriptionId = subscription.config.id ?? 'unknown'
          for (const batch of batches) {
            const result = await this.enqueueDelivery(subscription, batch)
            if (result) {
              const enqueueResult: { success: boolean; entryId?: string; error?: string } = {
                success: result.success,
              }
              if (result.entryId) {
                enqueueResult.entryId = result.entryId
              }
              if (result.error) {
                enqueueResult.error = result.error
              }
              enqueueResults[subscriptionId] = enqueueResult
            }

            // Update subscription offset to track progress
            const lastOffset = batch[batch.length - 1]?._offset
            if (lastOffset !== undefined) {
              this.webhookManager.updateOffset(subscriptionId, lastOffset + 1n)
            }
          }
        }

        await this.saveSubscriptions()

        return jsonResponse({
          processed: messages.length,
          enqueued: enqueueResults,
        })
      }

      // POST /flush - Flush all pending batches
      if (request.method === 'POST' && path === '/flush') {
        if (!this.webhookManager) {
          return jsonResponse({ results: {} })
        }

        const results = await this.webhookManager.flushAll()
        await this.saveSubscriptions()

        // Convert results to JSON-serializable format
        const responseResults: Record<string, unknown> = {}
        for (const [id, result] of results) {
          responseResults[id] = {
            ...result,
            lastOffset: result.lastOffset?.toString(),
          }
        }

        return jsonResponse({ results: responseResults })
      }

      return new Response('Not Found', { status: 404 })
    } catch (error) {
      this.logger.error('WebhookDO error', error)
      return Response.json(
        {
          error: error instanceof Error ? error.message : 'Unknown error',
          code: 'INTERNAL_ERROR',
        },
        { status: 500 }
      )
    }
  }
}

export default WebhookDO
