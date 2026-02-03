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

import type {
  KafkaLakeMessage,
  QueryFilter,
  WebhookConfig,
  WebhookDeliveryResult,
  WebhookSubscriptionState,
  Logger,
} from '../types.js'
import { ValidationError } from '../errors.js'
import { noopLogger } from '../logging/index.js'
import { matchesMessageFilter } from '../utils/filter-utils.js'
import { deliverWebhook, DEFAULT_RETRY_POLICY } from './delivery.js'
import { DEFAULT_CONFIG } from '../config.js'
import { serializeBigInt } from '../utils/bigint-serialization.js'

/**
 * Generate a unique subscription ID
 */
function generateSubscriptionId(): string {
  return `wh_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`
}

/**
 * Estimate the JSON-serialized byte size of a message.
 *
 * Uses TextEncoder to get accurate UTF-8 byte length for the
 * JSON-serialized message with BigInt handling.
 *
 * @param message - Message to estimate size for
 * @returns Estimated byte size
 */
function estimateMessageByteSize<T>(message: KafkaLakeMessage<T>): number {
  // Serialize the message to get accurate byte size
  const serialized = serializeBigInt(message)
  return new TextEncoder().encode(serialized).length
}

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
export function matchesFilter<T>(
  message: KafkaLakeMessage<T>,
  filter?: QueryFilter
): boolean {
  return matchesMessageFilter(message, filter)
}

/**
 * Filter messages based on a query filter
 *
 * @param messages - Messages to filter
 * @param filter - Optional filter to apply
 * @returns Filtered messages
 */
export function filterMessages<T>(
  messages: KafkaLakeMessage<T>[],
  filter?: QueryFilter
): KafkaLakeMessage<T>[] {
  if (!filter) return messages
  return messages.filter((msg) => matchesFilter(msg, filter))
}

/**
 * Webhook subscription manager
 *
 * Manages webhook subscriptions for a topic, handles batching,
 * filtering, and delivery coordination.
 */
export class WebhookManager {
  private subscriptions: Map<string, WebhookSubscriptionState> = new Map()
  private topic: string
  private pendingBatches: Map<string, KafkaLakeMessage[]> = new Map()
  /** Track the cumulative byte size of pending batches */
  private pendingBatchBytes: Map<string, number> = new Map()
  private batchTimers: Map<string, ReturnType<typeof setTimeout>> = new Map()
  private deliveryInProgress: Map<string, boolean> = new Map()
  private logger: Logger

  constructor(topic: string, logger: Logger = noopLogger) {
    this.topic = topic
    this.logger = logger
  }

  /**
   * Subscribe to the topic with a webhook
   *
   * @param config - Webhook configuration
   * @param startOffset - Starting offset for delivery (default: 0)
   * @returns Subscription ID
   */
  subscribe(config: WebhookConfig, startOffset: bigint = 0n): string {
    const id = config.id ?? generateSubscriptionId()

    // Validate URL
    try {
      new URL(config.webhookUrl)
    } catch {
      throw new ValidationError(`Invalid webhook URL: ${config.webhookUrl}`)
    }

    // Warn about missing secret unless explicitly marked as insecure
    if (!config.secret && !config.insecure) {
      this.logger.warn(
        `Security warning: Webhook subscription "${id}" registered without a secret. ` +
          `Webhook deliveries will not be signed and cannot be verified. ` +
          `Set a 'secret' for production use, or 'insecure: true' to suppress this warning.`
      )
    }

    const now = Date.now()
    const state: WebhookSubscriptionState = {
      config: {
        ...config,
        id,
        batchSize: config.batchSize ?? DEFAULT_CONFIG.webhook.defaultBatchSize,
        maxPayloadBytes: config.maxPayloadBytes ?? DEFAULT_CONFIG.webhook.defaultMaxPayloadBytes,
        batchTimeoutMs: config.batchTimeoutMs ?? DEFAULT_CONFIG.webhook.defaultBatchTimeoutMs,
        active: config.active ?? true,
        retryPolicy: {
          ...DEFAULT_RETRY_POLICY,
          ...config.retryPolicy,
        },
      },
      topic: this.topic,
      offset: startOffset,
      createdAt: now,
      updatedAt: now,
      successCount: 0,
      failureCount: 0,
    }

    this.subscriptions.set(id, state)
    this.pendingBatches.set(id, [])
    this.pendingBatchBytes.set(id, 0)

    return id
  }

  /**
   * Unsubscribe a webhook
   *
   * @param subscriptionId - Subscription to remove
   * @returns True if subscription was found and removed
   */
  unsubscribe(subscriptionId: string): boolean {
    // Clear any pending timer
    const timer = this.batchTimers.get(subscriptionId)
    if (timer) {
      clearTimeout(timer)
      this.batchTimers.delete(subscriptionId)
    }

    this.pendingBatches.delete(subscriptionId)
    this.pendingBatchBytes.delete(subscriptionId)
    return this.subscriptions.delete(subscriptionId)
  }

  /**
   * Get a subscription by ID
   *
   * @param subscriptionId - Subscription ID
   * @returns Subscription state or undefined
   */
  getSubscription(subscriptionId: string): WebhookSubscriptionState | undefined {
    return this.subscriptions.get(subscriptionId)
  }

  /**
   * Get all subscriptions
   *
   * @returns Array of all subscription states
   */
  getAllSubscriptions(): WebhookSubscriptionState[] {
    return Array.from(this.subscriptions.values())
  }

  /**
   * Get active subscriptions
   *
   * @returns Array of active subscription states
   */
  getActiveSubscriptions(): WebhookSubscriptionState[] {
    return Array.from(this.subscriptions.values()).filter((s) => s.config.active)
  }

  /**
   * Pause a subscription
   *
   * @param subscriptionId - Subscription to pause
   */
  pause(subscriptionId: string): void {
    const state = this.subscriptions.get(subscriptionId)
    if (state) {
      state.config.active = false
      state.updatedAt = Date.now()
    }
  }

  /**
   * Resume a paused subscription
   *
   * @param subscriptionId - Subscription to resume
   */
  resume(subscriptionId: string): void {
    const state = this.subscriptions.get(subscriptionId)
    if (state) {
      state.config.active = true
      state.updatedAt = Date.now()
    }
  }

  /**
   * Update subscription offset
   *
   * @param subscriptionId - Subscription ID
   * @param offset - New offset
   */
  updateOffset(subscriptionId: string, offset: bigint): void {
    const state = this.subscriptions.get(subscriptionId)
    if (state) {
      state.offset = offset
      state.updatedAt = Date.now()
    }
  }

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
  async processMessages<T>(
    messages: KafkaLakeMessage<T>[]
  ): Promise<Map<string, WebhookDeliveryResult>> {
    const results = new Map<string, WebhookDeliveryResult>()

    for (const [subscriptionId, state] of this.subscriptions) {
      if (!state.config.active) continue

      // Filter messages for this subscription
      const filtered = filterMessages(
        messages.filter((m) => m._offset >= state.offset),
        state.config.filter
      )

      if (filtered.length === 0) continue

      // Get current pending state
      const pending = this.pendingBatches.get(subscriptionId) ?? []
      let pendingBytes = this.pendingBatchBytes.get(subscriptionId) ?? 0

      // Get limits from config
      const batchSize = state.config.batchSize ?? DEFAULT_CONFIG.webhook.defaultBatchSize
      const maxPayloadBytes = state.config.maxPayloadBytes ?? DEFAULT_CONFIG.webhook.defaultMaxPayloadBytes

      // Add messages one by one, checking both count and byte limits
      for (const message of filtered) {
        const messageBytes = estimateMessageByteSize(message)

        // Check if adding this message would exceed limits
        // Always allow at least one message per batch (even if it exceeds the limit)
        const wouldExceedCount = pending.length >= batchSize
        const wouldExceedBytes = pending.length > 0 && (pendingBytes + messageBytes) > maxPayloadBytes

        if (wouldExceedCount || wouldExceedBytes) {
          // Deliver current batch before adding this message
          this.pendingBatches.set(subscriptionId, pending)
          this.pendingBatchBytes.set(subscriptionId, pendingBytes)

          const result = await this.deliverBatch(subscriptionId)
          if (result) {
            results.set(subscriptionId, result)
          }

          // Reset for new batch (deliverBatch already clears these, but be explicit)
          pending.length = 0
          pendingBytes = 0
        }

        // Add message to batch
        pending.push(message as KafkaLakeMessage<unknown>)
        pendingBytes += messageBytes
      }

      // Update pending state
      this.pendingBatches.set(subscriptionId, pending)
      this.pendingBatchBytes.set(subscriptionId, pendingBytes)

      // Check if batch should be delivered immediately (full by count or bytes)
      if (pending.length >= batchSize || pendingBytes >= maxPayloadBytes) {
        const result = await this.deliverBatch(subscriptionId)
        if (result) {
          results.set(subscriptionId, result)
        }
      } else if (pending.length > 0) {
        // Start batch timeout timer if not already running
        this.scheduleBatchTimeout(subscriptionId, state.config.batchTimeoutMs ?? DEFAULT_CONFIG.webhook.defaultBatchTimeoutMs)
      }
    }

    return results
  }

  /**
   * Schedule a batch timeout for a subscription
   */
  private scheduleBatchTimeout(subscriptionId: string, timeoutMs: number): void {
    // Don't schedule if already has a timer
    if (this.batchTimers.has(subscriptionId)) return

    const timer = setTimeout(async () => {
      this.batchTimers.delete(subscriptionId)
      await this.deliverBatch(subscriptionId)
    }, timeoutMs)

    this.batchTimers.set(subscriptionId, timer)
  }

  /**
   * Deliver a pending batch for a subscription
   *
   * @param subscriptionId - Subscription ID
   * @returns Delivery result or undefined if no batch to deliver
   */
  async deliverBatch(subscriptionId: string): Promise<WebhookDeliveryResult | undefined> {
    const state = this.subscriptions.get(subscriptionId)
    if (!state) return undefined

    const pending = this.pendingBatches.get(subscriptionId)
    if (!pending || pending.length === 0) return undefined

    // Prevent concurrent deliveries for same subscription
    if (this.deliveryInProgress.get(subscriptionId)) {
      return undefined
    }

    this.deliveryInProgress.set(subscriptionId, true)

    // Clear timer if exists
    const timer = this.batchTimers.get(subscriptionId)
    if (timer) {
      clearTimeout(timer)
      this.batchTimers.delete(subscriptionId)
    }

    // Take the batch and clear pending (including byte tracking)
    const batch = [...pending]
    this.pendingBatches.set(subscriptionId, [])
    this.pendingBatchBytes.set(subscriptionId, 0)

    try {
      // Deliver the batch
      const result = await deliverWebhook(
        state.config,
        this.topic,
        batch,
        subscriptionId
      )

      // Update state based on result
      state.updatedAt = Date.now()

      if (result.success && result.lastOffset !== undefined) {
        state.offset = result.lastOffset + 1n
        state.lastDeliveryAt = Date.now()
        state.successCount++
        state.lastError = undefined
      } else {
        state.failureCount++
        state.lastError = result.error
      }

      return result
    } finally {
      this.deliveryInProgress.set(subscriptionId, false)
    }
  }

  /**
   * Flush all pending batches for all subscriptions
   *
   * @returns Map of subscription ID to delivery result
   */
  async flushAll(): Promise<Map<string, WebhookDeliveryResult>> {
    const results = new Map<string, WebhookDeliveryResult>()

    for (const subscriptionId of this.subscriptions.keys()) {
      const result = await this.deliverBatch(subscriptionId)
      if (result) {
        results.set(subscriptionId, result)
      }
    }

    return results
  }

  /**
   * Get subscription statistics
   *
   * @param subscriptionId - Subscription ID
   * @returns Statistics or undefined if not found
   */
  getStats(subscriptionId: string): {
    successCount: number
    failureCount: number
    pendingCount: number
    currentOffset: bigint
    lastDeliveryAt?: number | undefined
    lastError?: string | undefined
  } | undefined {
    const state = this.subscriptions.get(subscriptionId)
    if (!state) return undefined

    const pending = this.pendingBatches.get(subscriptionId)

    return {
      successCount: state.successCount,
      failureCount: state.failureCount,
      pendingCount: pending?.length ?? 0,
      currentOffset: state.offset,
      lastDeliveryAt: state.lastDeliveryAt,
      lastError: state.lastError,
    }
  }

  /**
   * Serialize subscription state for persistence
   *
   * @returns JSON-serializable state
   */
  toJSON(): {
    topic: string
    subscriptions: Array<{
      config: WebhookConfig
      topic: string
      offset: string
      createdAt: number
      updatedAt: number
      lastDeliveryAt?: number | undefined
      lastError?: string | undefined
      successCount: number
      failureCount: number
    }>
  } {
    return {
      topic: this.topic,
      subscriptions: Array.from(this.subscriptions.values()).map((s) => ({
        ...s,
        offset: s.offset.toString(),
      })),
    }
  }

  /**
   * Restore subscription state from persistence
   *
   * @param data - Previously serialized state
   */
  static fromJSON(data: {
    topic: string
    subscriptions: Array<{
      config: WebhookConfig
      topic: string
      offset: string
      createdAt: number
      updatedAt: number
      lastDeliveryAt?: number
      lastError?: string
      successCount: number
      failureCount: number
    }>
  }): WebhookManager {
    const manager = new WebhookManager(data.topic)

    for (const sub of data.subscriptions) {
      const state: WebhookSubscriptionState = {
        ...sub,
        offset: BigInt(sub.offset),
      }
      manager.subscriptions.set(state.config.id!, state)
      manager.pendingBatches.set(state.config.id!, [])
      manager.pendingBatchBytes.set(state.config.id!, 0)
    }

    return manager
  }
}

// Re-export delivery utilities
export {
  deliverWebhook,
  generateSignature,
  verifySignature,
  calculateDelay,
  DEFAULT_RETRY_POLICY,
  WebhookDeliveryError,
} from './delivery.js'
