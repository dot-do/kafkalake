/**
 * Webhook Queue Durable Object for KafkaLake
 *
 * Provides reliable webhook delivery with:
 * - Persistent queue storage (SQLite)
 * - Exponential backoff retries
 * - Dead letter handling after max retries
 * - Alarm-based processing for scheduled retries
 *
 * Architecture:
 * - One WebhookQueueDO per topic (keyed by topic name)
 * - PartitionDO/WebhookDO enqueues deliveries here
 * - Queue processes entries with alarm-based scheduling
 *
 * @module webhook/queue-do
 */

import type {
  WebhookQueueEntry,
  WebhookQueueEntryStatus,
  WebhookQueueStatus,
  WebhookEnqueueResult,
  KafkaLakeMessage,
  Logger,
} from '../types.js'
import { noopLogger } from '../logging/index.js'
import { DEFAULT_CONFIG } from '../config.js'
import { deliverWebhook, DEFAULT_RETRY_POLICY } from './delivery.js'
import { serializeBigIntAsNumber } from '../utils/bigint-serialization.js'

/**
 * Environment bindings for the WebhookQueue DO
 */
export interface WebhookQueueEnv {
  // No external bindings needed - uses internal SQLite storage
}

/**
 * SQL schema for the webhook queue table
 */
const CREATE_TABLE_SQL = `
  CREATE TABLE IF NOT EXISTS webhook_queue (
    id TEXT PRIMARY KEY,
    webhook_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    payload TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 5,
    status TEXT NOT NULL DEFAULT 'pending',
    next_retry_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    last_attempt_at INTEGER,
    last_error TEXT,
    last_status_code INTEGER
  )
`

const CREATE_INDEX_SQL = `
  CREATE INDEX IF NOT EXISTS idx_webhook_queue_status_retry
  ON webhook_queue (status, next_retry_at)
  WHERE status IN ('pending', 'processing')
`

const CREATE_CLEANUP_INDEX_SQL = `
  CREATE INDEX IF NOT EXISTS idx_webhook_queue_cleanup
  ON webhook_queue (status, created_at)
  WHERE status IN ('completed', 'dead_letter')
`

/**
 * Generate a unique queue entry ID
 */
function generateEntryId(): string {
  return `wqe_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`
}

/**
 * Calculate exponential backoff delay with jitter
 */
function calculateBackoffDelay(attempt: number): number {
  const config = DEFAULT_CONFIG.webhookQueue
  const baseDelay = config.initialDelayMs * Math.pow(config.backoffMultiplier, attempt)
  const jitter = baseDelay * config.jitterFactor * Math.random()
  return Math.min(Math.floor(baseDelay + jitter), config.maxDelayMs)
}

/**
 * Create JSON Response
 */
function jsonResponse(data: object, init?: ResponseInit): Response {
  const body = serializeBigIntAsNumber(data)
  return new Response(body, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      ...init?.headers,
    },
  })
}

/**
 * Convert database row to WebhookQueueEntry
 */
function rowToEntry(row: Record<string, unknown>): WebhookQueueEntry {
  return {
    id: row.id as string,
    webhookId: row.webhook_id as string,
    topic: row.topic as string,
    payload: row.payload as string,
    attempts: row.attempts as number,
    maxRetries: row.max_retries as number,
    status: row.status as WebhookQueueEntryStatus,
    nextRetryAt: row.next_retry_at as number,
    createdAt: row.created_at as number,
    lastAttemptAt: row.last_attempt_at as number | null,
    lastError: row.last_error as string | null,
    lastStatusCode: row.last_status_code as number | null,
  }
}

/**
 * Convert WebhookQueueEntry to WebhookQueueStatus response
 */
function entryToStatus(entry: WebhookQueueEntry): WebhookQueueStatus {
  return {
    id: entry.id,
    webhookId: entry.webhookId,
    status: entry.status,
    attempts: entry.attempts,
    maxRetries: entry.maxRetries,
    nextRetryAt: entry.status === 'pending' || entry.status === 'processing' ? entry.nextRetryAt : null,
    createdAt: entry.createdAt,
    lastAttemptAt: entry.lastAttemptAt,
    lastError: entry.lastError,
    lastStatusCode: entry.lastStatusCode,
  }
}

/**
 * Webhook Queue Durable Object
 *
 * Manages a persistent queue of webhook deliveries for reliable retry handling.
 */
export class WebhookQueueDO implements DurableObject {
  private state: DurableObjectState
  private env: WebhookQueueEnv
  private initialized: boolean = false
  private topic: string = ''
  private logger: Logger

  constructor(state: DurableObjectState, env: WebhookQueueEnv) {
    this.state = state
    this.env = env
    this.logger = noopLogger

    // Initialize database on first access
    this.state.blockConcurrencyWhile(async () => {
      await this.initialize()
    })
  }

  /**
   * Initialize the database schema
   */
  private async initialize(): Promise<void> {
    if (this.initialized) return

    // Create tables and indexes
    this.state.storage.sql.exec(CREATE_TABLE_SQL)
    this.state.storage.sql.exec(CREATE_INDEX_SQL)
    this.state.storage.sql.exec(CREATE_CLEANUP_INDEX_SQL)

    // Load topic name from storage
    const storedTopic = await this.state.storage.get<string>('topic')
    if (storedTopic) {
      this.topic = storedTopic
    }

    this.initialized = true
  }

  /**
   * Set the topic for this queue
   */
  private async setTopic(topic: string): Promise<void> {
    if (!this.topic) {
      this.topic = topic
      await this.state.storage.put('topic', topic)
    }
  }

  /**
   * Enqueue a new webhook delivery
   */
  private enqueue(
    webhookId: string,
    topic: string,
    payload: string,
    maxRetries?: number
  ): WebhookEnqueueResult {
    const id = generateEntryId()
    const now = Date.now()
    const retries = maxRetries ?? DEFAULT_CONFIG.webhookQueue.maxRetries

    try {
      this.state.storage.sql.exec(
        `INSERT INTO webhook_queue (
          id, webhook_id, topic, payload, attempts, max_retries, status, next_retry_at, created_at
        ) VALUES (?, ?, ?, ?, 0, ?, 'pending', ?, ?)`,
        id,
        webhookId,
        topic,
        payload,
        retries,
        now,
        now
      )

      // Schedule alarm to process queue
      this.scheduleAlarm(now)

      return { success: true, entryId: id }
    } catch (error) {
      this.logger.error('Failed to enqueue webhook delivery', error)
      return {
        success: false,
        entryId: id,
        error: error instanceof Error ? error.message : 'Unknown error',
      }
    }
  }

  /**
   * Get queue entry by ID
   */
  private getEntry(id: string): WebhookQueueEntry | null {
    const cursor = this.state.storage.sql.exec(
      'SELECT * FROM webhook_queue WHERE id = ?',
      id
    )
    const row = cursor.one() as Record<string, unknown> | null
    return row ? rowToEntry(row) : null
  }

  /**
   * Get pending entries ready for processing
   */
  private getPendingEntries(limit: number): WebhookQueueEntry[] {
    const now = Date.now()
    const cursor = this.state.storage.sql.exec(
      `SELECT * FROM webhook_queue
       WHERE status = 'pending' AND next_retry_at <= ?
       ORDER BY next_retry_at ASC
       LIMIT ?`,
      now,
      limit
    )
    return cursor.toArray().map((row) => rowToEntry(row as Record<string, unknown>))
  }

  /**
   * Update entry after delivery attempt
   */
  private updateEntryAfterAttempt(
    id: string,
    success: boolean,
    statusCode: number | undefined,
    error: string | undefined
  ): void {
    const now = Date.now()
    const entry = this.getEntry(id)
    if (!entry) return

    const newAttempts = entry.attempts + 1

    if (success) {
      // Mark as completed
      this.state.storage.sql.exec(
        `UPDATE webhook_queue SET
          status = 'completed',
          attempts = ?,
          last_attempt_at = ?,
          last_status_code = ?,
          last_error = NULL
         WHERE id = ?`,
        newAttempts,
        now,
        statusCode ?? null,
        id
      )
    } else if (newAttempts >= entry.maxRetries) {
      // Move to dead letter
      this.state.storage.sql.exec(
        `UPDATE webhook_queue SET
          status = 'dead_letter',
          attempts = ?,
          last_attempt_at = ?,
          last_status_code = ?,
          last_error = ?
         WHERE id = ?`,
        newAttempts,
        now,
        statusCode ?? null,
        error ?? null,
        id
      )
      this.logger.warn(`Webhook delivery ${id} moved to dead letter after ${newAttempts} attempts`)
    } else {
      // Schedule retry with exponential backoff
      const nextRetryAt = now + calculateBackoffDelay(newAttempts)
      this.state.storage.sql.exec(
        `UPDATE webhook_queue SET
          status = 'pending',
          attempts = ?,
          next_retry_at = ?,
          last_attempt_at = ?,
          last_status_code = ?,
          last_error = ?
         WHERE id = ?`,
        newAttempts,
        nextRetryAt,
        now,
        statusCode ?? null,
        error ?? null,
        id
      )

      // Schedule alarm for next retry
      this.scheduleAlarm(nextRetryAt)
    }
  }

  /**
   * Mark entry as processing
   */
  private markAsProcessing(id: string): void {
    this.state.storage.sql.exec(
      `UPDATE webhook_queue SET status = 'processing' WHERE id = ?`,
      id
    )
  }

  /**
   * Clean up old completed and dead letter entries
   */
  private cleanupOldEntries(): void {
    const now = Date.now()
    const config = DEFAULT_CONFIG.webhookQueue

    // Delete old completed entries
    const completedCutoff = now - config.completedRetentionMs
    this.state.storage.sql.exec(
      `DELETE FROM webhook_queue WHERE status = 'completed' AND created_at < ?`,
      completedCutoff
    )

    // Delete old dead letter entries
    const deadLetterCutoff = now - config.deadLetterRetentionMs
    this.state.storage.sql.exec(
      `DELETE FROM webhook_queue WHERE status = 'dead_letter' AND created_at < ?`,
      deadLetterCutoff
    )
  }

  /**
   * Schedule an alarm for queue processing
   */
  private scheduleAlarm(targetTime: number): void {
    // Only schedule if alarm is not already set or this is earlier
    this.state.storage.getAlarm().then((currentAlarm) => {
      if (!currentAlarm || targetTime < currentAlarm) {
        this.state.storage.setAlarm(targetTime)
      }
    })
  }

  /**
   * Process the queue (called by alarm)
   */
  async alarm(): Promise<void> {
    const config = DEFAULT_CONFIG.webhookQueue
    const entries = this.getPendingEntries(config.maxEntriesPerCycle)

    for (const entry of entries) {
      // Mark as processing to prevent duplicate processing
      this.markAsProcessing(entry.id)

      try {
        // Parse the payload
        const payload = JSON.parse(entry.payload) as {
          webhookUrl: string
          secret?: string
          headers?: Record<string, string>
          messages: KafkaLakeMessage[]
          topic: string
          subscriptionId: string
        }

        // Attempt delivery
        // Build config with optional fields only if defined
        const webhookConfig: Parameters<typeof deliverWebhook>[0] = {
          webhookUrl: payload.webhookUrl,
          retryPolicy: {
            ...DEFAULT_RETRY_POLICY,
            maxRetries: 0, // Single attempt, we handle retries at queue level
          },
        }
        if (payload.secret !== undefined) {
          webhookConfig.secret = payload.secret
        }
        if (payload.headers !== undefined) {
          webhookConfig.headers = payload.headers
        }

        const result = await deliverWebhook(
          webhookConfig,
          payload.topic,
          payload.messages,
          payload.subscriptionId
        )

        this.updateEntryAfterAttempt(
          entry.id,
          result.success,
          result.statusCode,
          result.error
        )
      } catch (error) {
        this.updateEntryAfterAttempt(
          entry.id,
          false,
          undefined,
          error instanceof Error ? error.message : 'Unknown error'
        )
      }
    }

    // Check if there are more pending entries and schedule next alarm
    const nextPending = this.state.storage.sql.exec(
      `SELECT MIN(next_retry_at) as next_time FROM webhook_queue WHERE status = 'pending'`
    ).one() as { next_time: number | null } | null

    if (nextPending?.next_time) {
      this.scheduleAlarm(nextPending.next_time)
    }

    // Periodically clean up old entries
    this.cleanupOldEntries()
  }

  /**
   * HTTP fetch handler for the Durable Object
   */
  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url)
    const path = url.pathname

    try {
      // POST /enqueue - Enqueue a new webhook delivery
      if (request.method === 'POST' && path === '/enqueue') {
        const body = await request.json() as {
          webhookId: string
          topic: string
          payload: string
          maxRetries?: number
        }

        // Initialize topic if not set
        await this.setTopic(body.topic)

        const result = this.enqueue(
          body.webhookId,
          body.topic,
          body.payload,
          body.maxRetries
        )

        return jsonResponse(result, { status: result.success ? 200 : 500 })
      }

      // GET /status/:id - Get queue entry status
      if (request.method === 'GET' && path.startsWith('/status/')) {
        const entryId = path.slice('/status/'.length)
        const entry = this.getEntry(entryId)

        if (!entry) {
          return jsonResponse({ error: 'Entry not found' }, { status: 404 })
        }

        return jsonResponse(entryToStatus(entry))
      }

      // GET /stats - Get queue statistics
      if (request.method === 'GET' && path === '/stats') {
        const stats = this.state.storage.sql.exec(`
          SELECT
            COUNT(*) FILTER (WHERE status = 'pending') as pending,
            COUNT(*) FILTER (WHERE status = 'processing') as processing,
            COUNT(*) FILTER (WHERE status = 'completed') as completed,
            COUNT(*) FILTER (WHERE status = 'dead_letter') as dead_letter,
            COUNT(*) as total
          FROM webhook_queue
        `).one() as Record<string, number> | null

        return jsonResponse({
          topic: this.topic,
          pending: stats?.pending ?? 0,
          processing: stats?.processing ?? 0,
          completed: stats?.completed ?? 0,
          deadLetter: stats?.dead_letter ?? 0,
          total: stats?.total ?? 0,
        })
      }

      // GET /dead-letter - List dead letter entries
      if (request.method === 'GET' && path === '/dead-letter') {
        const limit = parseInt(url.searchParams.get('limit') ?? '100', 10)
        const cursor = this.state.storage.sql.exec(
          `SELECT * FROM webhook_queue WHERE status = 'dead_letter' ORDER BY created_at DESC LIMIT ?`,
          limit
        )
        const entries = cursor.toArray().map((row) => entryToStatus(rowToEntry(row as Record<string, unknown>)))
        return jsonResponse({ entries })
      }

      // POST /retry/:id - Manually retry a dead letter entry
      if (request.method === 'POST' && path.startsWith('/retry/')) {
        const entryId = path.slice('/retry/'.length)
        const entry = this.getEntry(entryId)

        if (!entry) {
          return jsonResponse({ error: 'Entry not found' }, { status: 404 })
        }

        if (entry.status !== 'dead_letter') {
          return jsonResponse({ error: 'Can only retry dead letter entries' }, { status: 400 })
        }

        // Reset to pending with new retry count
        const now = Date.now()
        this.state.storage.sql.exec(
          `UPDATE webhook_queue SET
            status = 'pending',
            attempts = 0,
            max_retries = ?,
            next_retry_at = ?,
            last_error = NULL,
            last_status_code = NULL
           WHERE id = ?`,
          DEFAULT_CONFIG.webhookQueue.maxRetries,
          now,
          entryId
        )

        // Schedule alarm
        this.scheduleAlarm(now)

        return jsonResponse({ success: true, entryId })
      }

      // DELETE /entry/:id - Delete a queue entry
      if (request.method === 'DELETE' && path.startsWith('/entry/')) {
        const entryId = path.slice('/entry/'.length)
        this.state.storage.sql.exec('DELETE FROM webhook_queue WHERE id = ?', entryId)
        return jsonResponse({ success: true, entryId })
      }

      return new Response('Not Found', { status: 404 })
    } catch (error) {
      this.logger.error('WebhookQueueDO error', error)
      return jsonResponse(
        {
          error: error instanceof Error ? error.message : 'Unknown error',
          code: 'INTERNAL_ERROR',
        },
        { status: 500 }
      )
    }
  }
}

export default WebhookQueueDO
