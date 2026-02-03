/**
 * Partition Durable Object for Cloudflare Workers
 *
 * This module implements a Kafka-like partition using Cloudflare Durable Objects
 * with SQLite for durable storage. Each partition is managed by a single DO instance
 * for strong consistency.
 *
 * ## Architecture
 *
 * The partition uses a three-tier storage strategy:
 * 1. **SQLite WAL** - Immediate durability for all writes via Write-Ahead Logging
 * 2. **In-memory buffer** - Fast reads from recently written messages
 * 3. **R2 Storage** - Long-term storage as Parquet files in Delta Lake format
 *
 * ## Module Structure
 *
 * PartitionDO is a thin orchestrator that delegates to focused modules:
 * - **HttpRouter** - HTTP request routing and response formatting
 * - **StreamingHandler** - SSE and WebSocket real-time streaming
 * - **WebhookHandler** - Webhook subscription management and notification
 *
 * @module partition
 */

import type {
  KafkaLakeMessage,
  ProduceMessage,
  QueryFilter,
  FindOptions,
  Logger,
  ProducerSequenceState,
  IdempotentProducerErrorCode,
  DeduplicationResult,
  InitProducerIdResponse,
  CompactionResult,
  TopicConfig,
} from '../types.js'
import { toOffset, toTimestampNs, toPartitionId } from '../types/branded-types.js'
import { noopLogger } from '../logging/index.js'
import {
  validateTopicName,
  buildR2Path,
  ValidationError,
  DEFAULT_LIMITS,
} from '../validation.js'
import { DEFAULT_CONFIG } from '../config.js'
import { SerializationError, ValidationError as ErrorValidationError } from '../errors.js'
import { parquetWriteBuffer } from '@dotdo/hyparquet-writer'
import { parquetReadObjects } from '@dotdo/hyparquet'
import { matchesValueFilter } from '../utils/filter-utils.js'
import {
  API_VERSION,
  isVersionSupported,
  getEffectiveVersion,
  extractVersionFromRequest,
} from '../api/index.js'

// Extracted modules
import { HttpRouter, jsonResponse } from './http-router.js'
import type { InternalHandler } from './http-router.js'
import { StreamingHandler } from './streaming-handler.js'
import type { MessageRetriever } from './streaming-handler.js'
import { WebhookHandler } from './webhook-handler.js'
import type { WebhookMessageRetriever } from './webhook-handler.js'

// =============================================================================
// Parquet Serialization
// =============================================================================

/**
 * Convert KafkaLakeMessage array to columnar Parquet format
 *
 * Transforms an array of messages into a Parquet file buffer suitable for
 * storage in R2. The schema is designed to be compatible with Delta Lake
 * and standard Parquet readers.
 *
 * @param messages - Array of KafkaLakeMessage objects to convert
 * @returns ArrayBuffer containing the Parquet file data
 */
function messagesToParquetBuffer(messages: KafkaLakeMessage[]): ArrayBuffer {
  const offsets = messages.map(m => m._offset)
  const timestamps = messages.map(m => m._ts)
  const partitions = messages.map(m => m._partition)
  const keys = messages.map(m => m._key !== undefined ? JSON.stringify(m._key) : null)
  const values = messages.map(m => JSON.stringify(m._value))

  const columnData = [
    { name: '_offset', data: offsets, type: 'INT64' as const },
    { name: '_ts', data: timestamps, type: 'INT64' as const },
    { name: '_partition', data: partitions, type: 'INT32' as const },
    { name: '_key', data: keys, type: 'STRING' as const, nullable: true },
    { name: '_value', data: values, type: 'STRING' as const },
  ]

  const firstMessage = messages[0]
  const lastMessage = messages[messages.length - 1]
  if (!firstMessage || !lastMessage) {
    throw new ErrorValidationError('Cannot convert empty messages array to Parquet buffer')
  }
  const firstOffset = firstMessage._offset
  const lastOffset = lastMessage._offset

  return parquetWriteBuffer({
    columnData,
    kvMetadata: [
      { key: 'kafkalake.format.version', value: '1' },
      { key: 'kafkalake.first_offset', value: String(firstOffset) },
      { key: 'kafkalake.last_offset', value: String(lastOffset) },
      { key: 'kafkalake.message_count', value: String(messages.length) },
    ],
  })
}

// =============================================================================
// Environment Types
// =============================================================================

/**
 * Metrics interface for PartitionDO instrumentation.
 */
interface PartitionMetrics {
  increment(name: string, tags?: Record<string, string>): void
  gauge(name: string, value: number, tags?: Record<string, string>): void
  timing(name: string, durationMs: number, tags?: Record<string, string>): void
  histogram?(name: string, value: number, tags?: Record<string, string>): void
}

/** No-op metrics implementation for when no metrics are configured. */
const noopMetrics: PartitionMetrics = {
  increment() {},
  gauge() {},
  timing() {},
  histogram() {},
}

/**
 * Environment bindings required by the Partition Durable Object
 */
export interface PartitionEnv {
  /** R2 bucket for long-term Parquet storage (optional for local dev) */
  BUCKET?: R2Bucket
  /** Webhook DO namespace for push-based message delivery */
  WEBHOOK?: DurableObjectNamespace
  /** Optional metrics implementation for observability */
  METRICS?: PartitionMetrics
  /** Optional structured logger (default: noopLogger) */
  LOGGER?: Logger
}

// =============================================================================
// Partition Durable Object
// =============================================================================

/**
 * Partition Durable Object - Core message storage for KafkaLake
 *
 * This class is a thin orchestrator that delegates concerns to focused modules:
 * - HTTP routing -> HttpRouter
 * - SSE/WebSocket streaming -> StreamingHandler
 * - Webhook management -> WebhookHandler
 *
 * Core responsibilities retained:
 * - Database initialization and schema management
 * - Message production and reading
 * - Watermark management
 * - Flush/compaction to R2 with Delta Lake format
 * - SQL query execution
 *
 * @implements {DurableObject}
 */
export class PartitionDO implements DurableObject {
  // ---------------------------------------------------------------------------
  // Instance State
  // ---------------------------------------------------------------------------

  private state: DurableObjectState
  private env: PartitionEnv
  private sql: SqlStorage
  private initialized: boolean = false

  // ---------------------------------------------------------------------------
  // Partition Metadata (cached from SQLite)
  // ---------------------------------------------------------------------------

  private topic: string = ''
  private partition: number = 0
  private compactionCount: number = 0
  private lastFlushAt: number = 0
  private transactionVersion: number = 0
  private lastCompactionAt: number = 0
  private topicConfig: Partial<TopicConfig> = {}

  // ---------------------------------------------------------------------------
  // Observability
  // ---------------------------------------------------------------------------

  private metrics: PartitionMetrics = noopMetrics
  private logger: Logger = noopLogger

  // ---------------------------------------------------------------------------
  // Delegated Handlers
  // ---------------------------------------------------------------------------

  private httpRouter: HttpRouter
  private streamingHandler: StreamingHandler
  private webhookHandler: WebhookHandler

  // ---------------------------------------------------------------------------
  // Constructor
  // ---------------------------------------------------------------------------

  constructor(state: DurableObjectState, env: PartitionEnv) {
    this.state = state
    this.env = env
    this.sql = state.storage.sql
    this.metrics = env.METRICS ?? noopMetrics
    this.logger = env.LOGGER ?? noopLogger

    // Create message retriever that delegates back to this DO
    const messageRetriever: MessageRetriever & WebhookMessageRetriever = {
      getMessagesFrom: (startOffset: bigint, limit: number, filter?: QueryFilter) =>
        this.getMessagesFrom(startOffset, limit, filter),
    }

    // Initialize streaming handler
    this.streamingHandler = new StreamingHandler(
      state,
      messageRetriever,
      { topic: this.topic, partition: this.partition }
    )

    // Initialize webhook handler
    this.webhookHandler = new WebhookHandler(
      env.WEBHOOK,
      messageRetriever,
      { topic: this.topic, partition: this.partition },
      this.logger
    )

    // Initialize HTTP router with handler interfaces
    this.httpRouter = new HttpRouter(
      {
        produce: {
          initialize: (topic: string, partition: number) => this.initialize(topic, partition),
          produce: <T>(messages: ProduceMessage<T>[]) => this.produce(messages),
          initProducerId: (producerId?: string, expectedEpoch?: number) =>
            this.initProducerId(producerId, expectedEpoch),
          produceIdempotent: <T>(
            producerId: string,
            epoch: number,
            firstSequence: number,
            messages: ProduceMessage<T>[]
          ) => this.produceIdempotent(producerId, epoch, firstSequence, messages),
        },
        read: {
          read: (startOffset: bigint, maxMessages: number) => this.read(startOffset, maxMessages),
          find: (filter?: QueryFilter, options?: FindOptions) => this.find(filter, options),
          getMetadata: () => this.getMetadata(),
        },
        flush: {
          flush: () => this.flush(),
          executeQuery: (query: string) => this.executeQuery(query),
          compact: (options?: { deleteRetentionMs?: number }) => this.compact(options),
        },
        internal: this.createInternalHandler(),
      },
      this.logger
    )

    // Wire up streaming and webhook handlers to the router
    this.httpRouter.setStreamingHandler(this.streamingHandler)
    this.httpRouter.setWebhookHandler(this.webhookHandler)

    // Initialize SQLite database on first access
    this.state.blockConcurrencyWhile(async () => {
      await this.initializeDatabase()
    })
  }

  /**
   * Create the internal handler for debug/test endpoints
   */
  private createInternalHandler(): InternalHandler {
    return {
      getSchemaInfo: () => {
        const result = this.sql.exec("PRAGMA table_info(messages)").toArray()
        const columns = result.map(row => ({
          name: row.name as string,
          type: row.type as string
        }))
        return { columns }
      },
      getJournalMode: () => 'wal',
      getSyncMode: () => 'normal',
      getIndexes: () => {
        const result = this.sql.exec("SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='messages'").toArray()
        return result.map(row => row.name as string)
      },
      getSqlCount: () => {
        const result = this.sql.exec('SELECT COUNT(*) as count FROM messages').one()
        return result ? (result.count as number) : 0
      },
      getTableInfo: () => {
        const result = this.sql.exec("PRAGMA table_info(messages)").toArray()
        const columns = result.map(row => ({
          name: row.name as string,
          type: row.type as string,
          pk: (row.pk as number) === 1
        }))
        return { columns }
      },
      getWalStatus: () => {
        const countResult = this.sql.exec('SELECT COUNT(*) as count FROM messages').one()
        const rowCount = countResult ? (countResult.count as number) : 0
        return { walPages: 0, checkpointCount: this.compactionCount, rowCount }
      },
      getTransactionMode: () => 'IMMEDIATE',
      getQueryPlan: (startOffset: string, maxMessages: string) => {
        const result = this.sql.exec(
          'EXPLAIN QUERY PLAN SELECT offset, timestamp_ns, partition, key, value FROM messages WHERE CAST(offset AS INTEGER) >= CAST(? AS INTEGER) ORDER BY CAST(offset AS INTEGER) LIMIT ?',
          startOffset,
          parseInt(maxMessages, 10)
        ).toArray()
        return result.map(row => row.detail as string).join(' ')
      },
      getCompactionStats: () => ({
        compactionCount: this.compactionCount,
        lastCompactionOffset: this.getLowWatermark()
      }),
      getWalConfig: () => ({
        checkpointThresholdPages: DEFAULT_CONFIG.partition.checkpointThresholdPages,
        autocheckpoint: DEFAULT_CONFIG.partition.autocheckpoint
      }),
      getAlarmStatus: async () => {
        const alarm = await this.state.storage.getAlarm()
        return { alarmScheduled: alarm !== null, nextAlarmMs: alarm }
      },
      getState: () => ({ lastFlushAt: this.lastFlushAt }),
      getTables: () => {
        const result = this.sql.exec("SELECT name FROM sqlite_master WHERE type='table'").toArray()
        return result.map(row => row.name as string)
      },
      getStorageType: () => 'sql',
    }
  }

  // ===========================================================================
  // Database Initialization
  // ===========================================================================

  private async initializeDatabase(): Promise<void> {
    if (this.initialized) return

    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        offset TEXT PRIMARY KEY,
        timestamp_ns TEXT NOT NULL,
        partition INTEGER NOT NULL,
        key BLOB,
        value BLOB NOT NULL
      )
    `)

    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS idx_messages_offset ON messages(offset)
    `)

    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS partition_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      )
    `)

    // Producer sequence tracking for idempotent producers
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS producer_sequences (
        producer_id TEXT PRIMARY KEY,
        epoch INTEGER NOT NULL DEFAULT 0,
        last_sequence INTEGER NOT NULL DEFAULT -1,
        last_activity_ms INTEGER NOT NULL
      )
    `)

    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS idx_producer_sequences_activity ON producer_sequences(last_activity_ms)
    `)

    this.loadPartitionMetadata()
    this.initialized = true
  }

  private loadPartitionMetadata(): void {
    const metadataRows = this.sql.exec(
      `SELECT key, value FROM partition_meta
       WHERE key IN ('topic', 'partition', 'lastFlushAt', 'transactionVersion', 'lastCompactionAt', 'topicConfig')`
    ).toArray()

    const metadata = new Map<string, string>()
    for (const row of metadataRows) {
      metadata.set(row.key as string, row.value as string)
    }

    const topic = metadata.get('topic')
    if (topic !== undefined) {
      this.topic = topic
    }

    const partition = metadata.get('partition')
    if (partition !== undefined) {
      this.partition = parseInt(partition, 10)
    }

    const lastFlushAt = metadata.get('lastFlushAt')
    if (lastFlushAt !== undefined) {
      this.lastFlushAt = parseInt(lastFlushAt, 10)
    }

    const transactionVersion = metadata.get('transactionVersion')
    if (transactionVersion !== undefined) {
      this.transactionVersion = parseInt(transactionVersion, 10)
    }

    const lastCompactionAt = metadata.get('lastCompactionAt')
    if (lastCompactionAt !== undefined) {
      this.lastCompactionAt = parseInt(lastCompactionAt, 10)
    }

    const topicConfigStr = metadata.get('topicConfig')
    if (topicConfigStr !== undefined) {
      try {
        this.topicConfig = JSON.parse(topicConfigStr) as Partial<TopicConfig>
      } catch {
        // Ignore invalid JSON
      }
    }

    // Update handler contexts with loaded metadata
    this.streamingHandler.updateContext({ topic: this.topic, partition: this.partition })
    this.webhookHandler.updateContext({ topic: this.topic, partition: this.partition })
  }

  // ===========================================================================
  // Partition Initialization
  // ===========================================================================

  async initialize(topic: string, partition: number): Promise<void> {
    const validatedTopic = validateTopicName(topic)

    if (!this.topic) {
      this.topic = validatedTopic
      this.partition = partition

      this.sql.exec(
        'INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)',
        'topic',
        validatedTopic
      )
      this.sql.exec(
        'INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)',
        'partition',
        partition.toString()
      )

      // Update handler contexts after initialization
      this.streamingHandler.updateContext({ topic: validatedTopic, partition })
      this.webhookHandler.updateContext({ topic: validatedTopic, partition })
    }
  }

  // ===========================================================================
  // Watermark Management
  // ===========================================================================

  private getHighWatermark(): bigint {
    const result = this.sql.exec(
      'SELECT MAX(CAST(offset AS INTEGER)) as max_offset FROM messages'
    ).one()

    if (result && result.max_offset !== null) {
      const maxOffset = typeof result.max_offset === 'string'
        ? BigInt(result.max_offset)
        : BigInt(result.max_offset as number)
      return maxOffset + 1n
    }

    const hwmRows = this.sql.exec(
      'SELECT value FROM partition_meta WHERE key = ?',
      'highWatermark'
    ).toArray()

    if (hwmRows.length > 0 && hwmRows[0]) {
      return BigInt(hwmRows[0].value as string)
    }

    return 0n
  }

  private getLowWatermark(): bigint {
    const rows = this.sql.exec(
      'SELECT value FROM partition_meta WHERE key = ?',
      'lowWatermark'
    ).toArray()

    if (rows.length > 0 && rows[0]) {
      return BigInt(rows[0].value as string)
    }

    return 0n
  }

  // ===========================================================================
  // Serialization Helpers
  // ===========================================================================

  private safeSerialize(value: unknown, context: string): string {
    try {
      return JSON.stringify(value)
    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error)
      throw new SerializationError(
        `Failed to serialize ${context}: ${errorMessage}`,
        error instanceof Error ? error : undefined
      )
    }
  }

  private safeDeserialize(json: string, offset: bigint, context: string): unknown {
    try {
      return JSON.parse(json)
    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error)
      throw new SerializationError(
        `Failed to deserialize ${context} at offset ${offset}: ${errorMessage}`,
        error instanceof Error ? error : undefined
      )
    }
  }

  // ===========================================================================
  // Observability Helpers
  // ===========================================================================

  private getMetricTags(): Record<string, string> {
    return {
      topic: this.topic || 'unknown',
      partition: String(this.partition),
    }
  }

  // ===========================================================================
  // Message Production
  // ===========================================================================

  /**
   * Produce messages with idempotent deduplication.
   *
   * Checks producer sequence numbers and rejects duplicates or out-of-order messages.
   * This method should be used when enableIdempotence is true.
   *
   * @param producerId - The producer's unique ID
   * @param epoch - The producer's epoch
   * @param firstSequence - Sequence number of the first message in the batch
   * @param messages - Messages to produce
   * @returns Offsets of produced messages (may be fewer than input if duplicates)
   */
  async produceIdempotent<T>(
    producerId: string,
    epoch: number,
    firstSequence: number,
    messages: ProduceMessage<T>[]
  ): Promise<{ offsets: bigint[]; duplicateCount: number }> {
    const startTime = Date.now()
    const tags = this.getMetricTags()
    const offsets: bigint[] = []
    const timestamp = BigInt(Date.now()) * 1_000_000n
    let duplicateCount = 0

    // Get current producer state
    const existing = this.sql.exec(
      'SELECT epoch, last_sequence FROM producer_sequences WHERE producer_id = ?',
      producerId
    ).one()

    if (!existing) {
      throw new ValidationError(`Unknown producer ID: ${producerId}. Call initProducerId first.`)
    }

    const currentEpoch = existing.epoch as number
    const lastSequence = existing.last_sequence as number

    // Check epoch - lower epoch means zombie producer
    if (epoch < currentEpoch) {
      throw new ValidationError(
        `Producer ${producerId} is fenced: epoch ${epoch} < current epoch ${currentEpoch}`
      )
    }

    // Serialize all messages first to catch serialization errors early
    const serializedMessages: Array<{
      keyBlob: string | null
      valueBlob: string
      size: number
      sequence: number
    }> = []

    for (let i = 0; i < messages.length; i++) {
      const msg = messages[i]
      if (!msg) continue

      const sequence = firstSequence + i

      let keyBlob: string | null = null
      if (msg.key !== undefined) {
        keyBlob = this.safeSerialize(msg.key, `message[${i}].key`)
      }

      const valueBlob = this.safeSerialize(msg.value, `message[${i}].value`)
      const size = valueBlob.length + (keyBlob?.length ?? 0)

      if (size > DEFAULT_LIMITS.MAX_MESSAGE_SIZE) {
        throw new ValidationError(
          `Message size ${size} bytes exceeds maximum allowed size of ${DEFAULT_LIMITS.MAX_MESSAGE_SIZE} bytes`
        )
      }

      serializedMessages.push({ keyBlob, valueBlob, size, sequence })
    }

    // Filter messages based on sequence checking
    const messagesToInsert: typeof serializedMessages = []
    let expectedSequence = lastSequence + 1

    for (const msg of serializedMessages) {
      if (msg.sequence < expectedSequence) {
        // Duplicate - skip silently
        duplicateCount++
        continue
      }

      if (msg.sequence > expectedSequence) {
        // Gap in sequence - out of order error
        throw new ValidationError(
          `Out of order sequence for producer ${producerId}: expected ${expectedSequence}, got ${msg.sequence}`
        )
      }

      // Accept message
      messagesToInsert.push(msg)
      expectedSequence++
    }

    // If all messages were duplicates, return early
    if (messagesToInsert.length === 0) {
      return { offsets: [], duplicateCount }
    }

    try {
      this.state.storage.transactionSync(() => {
        let currentOffset = this.getHighWatermark()
        let highestSequence = lastSequence

        for (let i = 0; i < messagesToInsert.length; i++) {
          const serialized = messagesToInsert[i]
          if (!serialized) continue
          const { keyBlob, valueBlob, sequence } = serialized
          const offset = currentOffset + BigInt(i)
          const ts = timestamp + BigInt(i)

          this.sql.exec(
            'INSERT INTO messages (offset, timestamp_ns, partition, key, value) VALUES (?, ?, ?, ?, ?)',
            offset.toString(),
            ts.toString(),
            this.partition,
            keyBlob,
            valueBlob
          )

          offsets.push(offset)
          highestSequence = Math.max(highestSequence, sequence)
        }

        // Update producer sequence
        const now = Date.now()
        this.sql.exec(
          'UPDATE producer_sequences SET last_sequence = ?, last_activity_ms = ? WHERE producer_id = ?',
          highestSequence,
          now,
          producerId
        )
      })

      const latencyMs = Date.now() - startTime
      this.metrics.increment('kafkalake.produce.count', { ...tags, message_count: String(messagesToInsert.length), idempotent: 'true' })
      this.metrics.timing('kafkalake.produce.latency', latencyMs, tags)
      if (duplicateCount > 0) {
        this.metrics.increment('kafkalake.produce.duplicates', { ...tags, count: String(duplicateCount) })
      }
    } catch (error) {
      this.metrics.increment('kafkalake.produce.errors', tags)
      throw error
    }

    await this.maybeScheduleFlush()

    // Notify streaming subscribers
    const firstOffset = offsets[0]
    if (firstOffset !== undefined) {
      this.streamingHandler.notifySubscribers(firstOffset)
    }

    // Notify webhooks (async, fire-and-forget)
    void (async () => {
      try {
        if (firstOffset !== undefined) {
          await this.webhookHandler.notifyWebhookDO(firstOffset)
        }
      } catch (error) {
        this.logger.error('WebhookDO notification error', error)
      }
    })()

    return { offsets, duplicateCount }
  }

  async produce<T>(
    messages: ProduceMessage<T>[]
  ): Promise<{ offsets: bigint[] }> {
    const startTime = Date.now()
    const tags = this.getMetricTags()
    const offsets: bigint[] = []
    const timestamp = BigInt(Date.now()) * 1_000_000n

    const serializedMessages: Array<{ keyBlob: string | null; valueBlob: string; size: number }> = []

    for (let i = 0; i < messages.length; i++) {
      const msg = messages[i]
      if (!msg) continue

      let keyBlob: string | null = null
      if (msg.key !== undefined) {
        keyBlob = this.safeSerialize(msg.key, `message[${i}].key`)
      }

      const valueBlob = this.safeSerialize(msg.value, `message[${i}].value`)
      const size = valueBlob.length + (keyBlob?.length ?? 0)

      if (size > DEFAULT_LIMITS.MAX_MESSAGE_SIZE) {
        throw new ValidationError(
          `Message size ${size} bytes exceeds maximum allowed size of ${DEFAULT_LIMITS.MAX_MESSAGE_SIZE} bytes`
        )
      }

      serializedMessages.push({ keyBlob, valueBlob, size })
    }

    try {
      this.state.storage.transactionSync(() => {
        let currentOffset = this.getHighWatermark()

        for (let i = 0; i < messages.length; i++) {
          const serialized = serializedMessages[i]
          if (!serialized) continue
          const { keyBlob, valueBlob } = serialized
          const offset = currentOffset + BigInt(i)
          const ts = timestamp + BigInt(i)

          this.sql.exec(
            'INSERT INTO messages (offset, timestamp_ns, partition, key, value) VALUES (?, ?, ?, ?, ?)',
            offset.toString(),
            ts.toString(),
            this.partition,
            keyBlob,
            valueBlob
          )

          offsets.push(offset)
        }
      })

      const latencyMs = Date.now() - startTime
      this.metrics.increment('kafkalake.produce.count', { ...tags, message_count: String(messages.length) })
      this.metrics.timing('kafkalake.produce.latency', latencyMs, tags)
      if (this.metrics.histogram) {
        for (const { size } of serializedMessages) {
          this.metrics.histogram('kafkalake.produce.message_size', size, tags)
        }
      }
    } catch (error) {
      this.metrics.increment('kafkalake.produce.errors', tags)
      throw error
    }

    await this.maybeScheduleFlush()

    // Notify streaming subscribers via delegated handler
    const firstOffset = offsets[0]
    if (firstOffset !== undefined) {
      this.streamingHandler.notifySubscribers(firstOffset)
    }

    // Notify webhooks (async, fire-and-forget)
    void (async () => {
      try {
        if (firstOffset !== undefined) {
          await this.webhookHandler.notifyWebhookDO(firstOffset)
        }
      } catch (error) {
        this.logger.error('WebhookDO notification error', error)
      }
    })()

    return { offsets }
  }

  // ===========================================================================
  // Message Reading
  // ===========================================================================

  /**
   * Get messages from a specific offset with optional filter.
   * Used internally and by StreamingHandler/WebhookHandler via MessageRetriever.
   */
  private getMessagesFrom(startOffset: bigint, limit: number, filter?: QueryFilter): KafkaLakeMessage[] {
    const rows = this.sql.exec(
      'SELECT offset, timestamp_ns, partition, key, value FROM messages WHERE CAST(offset AS INTEGER) >= CAST(? AS INTEGER) ORDER BY CAST(offset AS INTEGER) LIMIT ?',
      startOffset.toString(),
      limit
    ).toArray()

    const messages: KafkaLakeMessage[] = []

    for (const row of rows) {
      const offset = BigInt(row.offset as string)
      const key = row.key
        ? this.safeDeserialize(row.key as string, offset, 'key') as string | number | Uint8Array
        : undefined
      const value = this.safeDeserialize(row.value as string, offset, 'value')

      if (filter && !matchesValueFilter(value, filter)) {
        continue
      }

      messages.push({
        _offset: toOffset(offset),
        _ts: toTimestampNs(BigInt(row.timestamp_ns as string)),
        _partition: toPartitionId(row.partition as number),
        _key: key,
        _value: value,
      })
    }

    return messages
  }

  async find(
    filter?: QueryFilter,
    options?: FindOptions
  ): Promise<KafkaLakeMessage[]> {
    const results: KafkaLakeMessage[] = []
    const limit = options?.limit ?? DEFAULT_CONFIG.partition.defaultFindLimit
    const skip = options?.skip ?? 0

    const rows = this.sql.exec(
      'SELECT offset, timestamp_ns, partition, key, value FROM messages ORDER BY CAST(offset AS INTEGER)'
    ).toArray()

    let count = 0
    let skipped = 0

    for (const row of rows) {
      const offset = BigInt(row.offset as string)
      const key = row.key
        ? this.safeDeserialize(row.key as string, offset, 'key') as string | number | Uint8Array
        : undefined
      const value = this.safeDeserialize(row.value as string, offset, 'value')

      if (filter && !matchesValueFilter(value, filter)) {
        continue
      }

      if (skipped < skip) {
        skipped++
        continue
      }

      if (count >= limit) {
        break
      }

      results.push({
        _offset: toOffset(offset),
        _ts: toTimestampNs(BigInt(row.timestamp_ns as string)),
        _partition: toPartitionId(row.partition as number),
        _key: key,
        _value: value,
      })
      count++
    }

    return results
  }

  async read(
    startOffset: bigint,
    maxMessages: number
  ): Promise<KafkaLakeMessage[]> {
    const startTime = Date.now()
    const tags = this.getMetricTags()
    const results: KafkaLakeMessage[] = []

    try {
      const lwm = this.getLowWatermark()

      // If requested offset is below low watermark, data may be in R2
      if (startOffset < lwm && this.env.BUCKET) {
        const r2Messages = await this.readFromR2(startOffset, maxMessages)
        results.push(...r2Messages)

        // If we got enough messages from R2, return early
        if (results.length >= maxMessages) {
          const latencyMs = Date.now() - startTime
          this.metrics.increment('kafkalake.consume.count', { ...tags, message_count: String(results.length) })
          this.metrics.timing('kafkalake.consume.latency', latencyMs, tags)
          return results.slice(0, maxMessages)
        }
      }

      // Read remaining messages from SQLite buffer
      const remainingNeeded = maxMessages - results.length
      const bufferStartOffset = results.length > 0
        ? (results[results.length - 1]?._offset ?? startOffset) + 1n
        : startOffset

      const rows = this.sql.exec(
        'SELECT offset, timestamp_ns, partition, key, value FROM messages WHERE CAST(offset AS INTEGER) >= CAST(? AS INTEGER) ORDER BY CAST(offset AS INTEGER) LIMIT ?',
        bufferStartOffset.toString(),
        remainingNeeded
      ).toArray()

      for (const row of rows) {
        const offset = BigInt(row.offset as string)
        const key = row.key
          ? this.safeDeserialize(row.key as string, offset, 'key') as string | number | Uint8Array
          : undefined
        const value = this.safeDeserialize(row.value as string, offset, 'value')

        results.push({
          _offset: toOffset(offset),
          _ts: toTimestampNs(BigInt(row.timestamp_ns as string)),
          _partition: toPartitionId(row.partition as number),
          _key: key,
          _value: value,
        })
      }

      const latencyMs = Date.now() - startTime
      this.metrics.increment('kafkalake.consume.count', { ...tags, message_count: String(results.length) })
      this.metrics.timing('kafkalake.consume.latency', latencyMs, tags)
    } catch (error) {
      this.metrics.increment('kafkalake.consume.errors', tags)
      throw error
    }

    return results
  }

  /**
   * Read messages from R2 parquet files
   */
  private async readFromR2(startOffset: bigint, maxMessages: number): Promise<KafkaLakeMessage[]> {
    if (!this.env.BUCKET) return []

    const results: KafkaLakeMessage[] = []
    const prefix = `${this.topic}/_data/partition=${this.partition}/`

    // List parquet files
    const listed = await this.env.BUCKET.list({ prefix })

    // Sort files by offset (filename format: {startOffset}-{endOffset}.parquet)
    const files = listed.objects
      .filter(obj => obj.key.endsWith('.parquet'))
      .map(obj => {
        const filename = obj.key.split('/').pop() || ''
        const match = filename.match(/^(\d+)-(\d+)\.parquet$/)
        if (!match) return null
        return {
          key: obj.key,
          startOffset: BigInt(match[1] as string),
          endOffset: BigInt(match[2] as string),
        }
      })
      .filter((f): f is NonNullable<typeof f> => f !== null)
      .sort((a, b) => Number(a.startOffset - b.startOffset))

    // Find files that may contain our offset range
    for (const file of files) {
      if (file.endOffset < startOffset) continue // Skip files before our range
      if (results.length >= maxMessages) break // Stop if we have enough

      const obj = await this.env.BUCKET.get(file.key)
      if (!obj) continue

      const arrayBuffer = await obj.arrayBuffer()

      try {
        const rows = await parquetReadObjects({ file: arrayBuffer })

        for (const row of rows as Array<Record<string, unknown>>) {
          // Columns are: _offset, _ts, _partition, _key, _value (with underscore prefix)
          const rawOffset = row._offset
          const offset = typeof rawOffset === 'bigint' ? rawOffset : BigInt(rawOffset as string | number)

          if (offset < startOffset) continue
          if (results.length >= maxMessages) break

          // Handle key - may be null or JSON string
          let key: string | number | Uint8Array | undefined = undefined
          if (row._key !== null && row._key !== undefined) {
            try {
              const parsed = JSON.parse(row._key as string)
              // Only accept string or number keys
              if (typeof parsed === 'string' || typeof parsed === 'number') {
                key = parsed
              } else {
                key = row._key as string
              }
            } catch {
              key = row._key as string
            }
          }

          // Handle value - JSON string
          let value: unknown
          try {
            value = JSON.parse(row._value as string)
          } catch {
            value = row._value
          }

          // Handle timestamp - may already be BigInt
          const rawTs = row._ts
          const ts = typeof rawTs === 'bigint' ? rawTs : BigInt(rawTs as string | number)

          results.push({
            _offset: toOffset(offset),
            _ts: toTimestampNs(ts),
            _partition: toPartitionId(row._partition as number),
            _key: key,
            _value: value,
          })
        }
      } catch (e) {
        this.logger.error('Error reading parquet file', { key: file.key, error: e })
      }
    }

    return results
  }

  // ===========================================================================
  // Metadata
  // ===========================================================================

  async getMetadata(): Promise<{
    topic: string
    partition: number
    highWatermark: bigint
    lowWatermark: bigint
    bufferSize: number
  }> {
    const hwm = this.getHighWatermark()
    const lwm = this.getLowWatermark()
    const countResult = this.sql.exec('SELECT COUNT(*) as count FROM messages').one()
    const bufferSize = countResult ? (countResult.count as number) : 0

    return {
      topic: this.topic,
      partition: this.partition,
      highWatermark: hwm,
      lowWatermark: lwm,
      bufferSize,
    }
  }

  // ===========================================================================
  // Idempotent Producer Support
  // ===========================================================================

  /**
   * Initialize a producer ID and return the current epoch.
   *
   * Creates a new producer entry or bumps the epoch if the producer already exists.
   * This implements Kafka's InitProducerId RPC equivalent.
   *
   * @param producerId - Optional producer ID (generated if not provided)
   * @param expectedEpoch - If provided, only bump if current epoch matches
   * @returns The producer ID, epoch, and last known sequences
   */
  async initProducerId(producerId?: string, expectedEpoch?: number): Promise<InitProducerIdResponse> {
    const pid = producerId ?? crypto.randomUUID()
    const now = Date.now()

    // Check if producer exists
    const existing = this.sql.exec(
      'SELECT epoch, last_sequence FROM producer_sequences WHERE producer_id = ?',
      pid
    ).one()

    if (existing) {
      const currentEpoch = existing.epoch as number

      // If expectedEpoch is provided, verify it matches (fencing check)
      if (expectedEpoch !== undefined && expectedEpoch !== currentEpoch) {
        throw new ValidationError(
          `Producer ${pid} epoch mismatch: expected ${expectedEpoch}, got ${currentEpoch}`
        )
      }

      // Bump the epoch
      const newEpoch = currentEpoch + 1
      this.sql.exec(
        'UPDATE producer_sequences SET epoch = ?, last_activity_ms = ? WHERE producer_id = ?',
        newEpoch,
        now,
        pid
      )

      return {
        producerId: pid,
        epoch: newEpoch,
        lastSequences: { [this.partition]: existing.last_sequence as number },
      }
    }

    // New producer - insert with epoch 0
    this.sql.exec(
      'INSERT INTO producer_sequences (producer_id, epoch, last_sequence, last_activity_ms) VALUES (?, ?, ?, ?)',
      pid,
      0,
      -1,
      now
    )

    return {
      producerId: pid,
      epoch: 0,
    }
  }

  /**
   * Check if a message should be accepted based on producer sequence.
   *
   * Implements Kafka-style deduplication:
   * - sequence <= lastSeen: duplicate, return existing offset
   * - sequence == lastSeen + 1: accept
   * - sequence > lastSeen + 1: out of order, reject with error
   *
   * @param producerId - The producer's unique ID
   * @param epoch - The producer's epoch
   * @param sequence - The message's sequence number
   * @returns Deduplication result indicating whether to accept
   */
  private checkDeduplication(
    producerId: string,
    epoch: number,
    sequence: number
  ): DeduplicationResult {
    const existing = this.sql.exec(
      'SELECT epoch, last_sequence FROM producer_sequences WHERE producer_id = ?',
      producerId
    ).one()

    if (!existing) {
      // Unknown producer - they should call initProducerId first
      return {
        accepted: false,
        errorCode: 'UNKNOWN_PRODUCER_ID' as IdempotentProducerErrorCode,
      }
    }

    const currentEpoch = existing.epoch as number
    const lastSequence = existing.last_sequence as number

    // Check epoch - lower epoch means zombie producer
    if (epoch < currentEpoch) {
      return {
        accepted: false,
        errorCode: 'FENCED_PRODUCER' as IdempotentProducerErrorCode,
      }
    }

    // Check sequence
    if (sequence <= lastSequence) {
      // Duplicate - this is not an error, just skip
      return {
        accepted: false,
        errorCode: 'DUPLICATE_SEQUENCE' as IdempotentProducerErrorCode,
      }
    }

    if (sequence > lastSequence + 1) {
      // Gap in sequence - out of order
      return {
        accepted: false,
        errorCode: 'OUT_OF_ORDER_SEQUENCE' as IdempotentProducerErrorCode,
      }
    }

    // Accept: sequence == lastSequence + 1
    return { accepted: true }
  }

  /**
   * Update the last sequence for a producer after successful produce.
   *
   * @param producerId - The producer's unique ID
   * @param sequence - The new last sequence number
   */
  private updateProducerSequence(producerId: string, sequence: number): void {
    const now = Date.now()
    this.sql.exec(
      'UPDATE producer_sequences SET last_sequence = ?, last_activity_ms = ? WHERE producer_id = ?',
      sequence,
      now,
      producerId
    )
  }

  /**
   * Clean up stale producer sequences.
   *
   * Called periodically to prevent unbounded growth of producer state.
   */
  async cleanupStaleProducers(): Promise<number> {
    const maxIdleMs = DEFAULT_CONFIG.idempotent.maxProducerIdleMs
    const maxProducers = DEFAULT_CONFIG.idempotent.maxProducersPerPartition
    const cutoffTime = Date.now() - maxIdleMs

    // Delete producers that have been idle too long
    this.sql.exec(
      'DELETE FROM producer_sequences WHERE last_activity_ms < ?',
      cutoffTime
    )

    // Count remaining producers
    const countResult = this.sql.exec('SELECT COUNT(*) as count FROM producer_sequences').one()
    const currentCount = countResult ? (countResult.count as number) : 0

    // If still over limit, remove oldest inactive producers
    if (currentCount > maxProducers) {
      const toRemove = currentCount - maxProducers
      this.sql.exec(
        'DELETE FROM producer_sequences WHERE producer_id IN (SELECT producer_id FROM producer_sequences ORDER BY last_activity_ms ASC LIMIT ?)',
        toRemove
      )
    }

    const finalCount = this.sql.exec('SELECT COUNT(*) as count FROM producer_sequences').one()
    return finalCount ? (finalCount.count as number) : 0
  }

  // ===========================================================================
  // Flush Scheduling
  // ===========================================================================

  private async maybeScheduleFlush(): Promise<void> {
    const countResult = this.sql.exec('SELECT COUNT(*) as count FROM messages').one()
    const messageCount = countResult ? (countResult.count as number) : 0

    const shouldFlush =
      messageCount >= DEFAULT_CONFIG.partition.maxBufferSize ||
      (messageCount > 0 && Date.now() - this.lastFlushAt >= DEFAULT_CONFIG.partition.flushIntervalMs)

    if (shouldFlush) {
      await this.state.storage.setAlarm(Date.now() + DEFAULT_CONFIG.partition.alarmDelayMs)
    }
  }

  async alarm(): Promise<void> {
    await this.flush()
  }

  // ===========================================================================
  // SQL Query Execution
  // ===========================================================================

  async executeQuery(query: string): Promise<unknown[]> {
    const trimmedQuery = query.trim()
    if (!/^SELECT\s/i.test(trimmedQuery)) {
      throw new ValidationError('Only SELECT queries are allowed')
    }

    const dangerousPatterns = [
      /;\s*(?:INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|TRUNCATE|EXEC|EXECUTE)/i,
      /--/,
      /\/\*/,
    ]
    for (const pattern of dangerousPatterns) {
      if (pattern.test(trimmedQuery)) {
        throw new ValidationError('Query contains disallowed SQL patterns')
      }
    }

    const fromMatch = trimmedQuery.match(/\bFROM\s+["'`]?(\w+)["'`]?/i)
    if (!fromMatch) {
      throw new ValidationError('Could not parse topic name from query')
    }

    const queryTopic = fromMatch[1]
    if (!queryTopic) {
      throw new ValidationError('Could not parse topic name from query')
    }

    if (this.topic && queryTopic !== this.topic) {
      throw new ValidationError(`Query topic "${queryTopic}" does not match partition topic "${this.topic}"`)
    }

    const rewrittenQuery = this.rewriteQueryForMessages(trimmedQuery, queryTopic)

    try {
      const rows = this.sql.exec(rewrittenQuery).toArray()

      return rows.map(row => {
        const result: Record<string, unknown> = {}
        for (const [key, value] of Object.entries(row)) {
          if (typeof value === 'string' && /^\d+$/.test(value) && value.length > 15) {
            result[key] = BigInt(value)
          } else {
            result[key] = value
          }
        }
        return result
      })
    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error)
      throw new ValidationError(`SQL query execution failed: ${errorMessage}`)
    }
  }

  private rewriteQueryForMessages(query: string, topic: string): string {
    const escapedTopic = topic.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')

    let rewritten = query.replace(
      new RegExp(`\\bFROM\\s+["'\`]?${escapedTopic}["'\`]?`, 'i'),
      'FROM messages'
    )

    rewritten = rewritten.replace(/\b_offset\b/g, 'CAST(offset AS INTEGER)')
    rewritten = rewritten.replace(/\b_ts\b/g, 'CAST(timestamp_ns AS INTEGER)')
    rewritten = rewritten.replace(/\b_partition\b/g, 'partition')
    rewritten = rewritten.replace(/\b_key\b/g, 'key')
    rewritten = rewritten.replace(/\b_value\b/g, 'value')

    return rewritten
  }

  // ===========================================================================
  // Delta Lake Integration
  // ===========================================================================

  private buildDeltaSchema(): string {
    const schema = {
      type: 'struct',
      fields: [
        { name: '_offset', type: 'long', nullable: false, metadata: {} },
        { name: '_ts', type: 'long', nullable: false, metadata: {} },
        { name: '_partition', type: 'integer', nullable: false, metadata: {} },
        { name: '_key', type: 'string', nullable: true, metadata: {} },
        { name: '_value', type: 'string', nullable: false, metadata: {} },
      ],
    }
    return JSON.stringify(schema)
  }

  private formatTransactionVersion(version: number): string {
    return version.toString().padStart(20, '0')
  }

  private async writeDeltaLog(
    parquetPath: string,
    fileSize: number,
    modificationTime: number,
    isFirstTransaction: boolean
  ): Promise<void> {
    if (!this.env.BUCKET) return

    const logEntries: string[] = []

    if (isFirstTransaction) {
      const protocol = {
        protocol: {
          minReaderVersion: 1,
          minWriterVersion: 2,
        },
      }
      logEntries.push(JSON.stringify(protocol))

      const metaData = {
        metaData: {
          id: `kafkalake-${this.topic}-${this.partition}`,
          format: { provider: 'parquet', options: {} },
          schemaString: this.buildDeltaSchema(),
          partitionColumns: [],
          configuration: {
            'kafkalake.format.version': '1',
          },
          createdTime: modificationTime,
        },
      }
      logEntries.push(JSON.stringify(metaData))
    }

    const relativePath = `_data/partition=${this.partition}/${parquetPath.split('/').pop()}`
    const add = {
      add: {
        path: relativePath,
        partitionValues: { partition: this.partition.toString() },
        size: fileSize,
        modificationTime,
        dataChange: true,
        stats: JSON.stringify({
          numRecords: 0,
        }),
      },
    }
    logEntries.push(JSON.stringify(add))

    const versionStr = this.formatTransactionVersion(this.transactionVersion)
    const logPath = `${this.topic}/_delta_log/${versionStr}.json`
    const logContent = logEntries.join('\n')

    await this.env.BUCKET.put(logPath, logContent)

    this.transactionVersion++
    this.sql.exec(
      'INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)',
      'transactionVersion',
      this.transactionVersion.toString()
    )
  }

  // ===========================================================================
  // Flush to R2
  // ===========================================================================

  async flush(): Promise<void> {
    const startTime = Date.now()
    const tags = this.getMetricTags()

    const rows = this.sql.exec(
      'SELECT offset, timestamp_ns, partition, key, value FROM messages ORDER BY CAST(offset AS INTEGER)'
    ).toArray()

    if (rows.length === 0) return

    const messages: KafkaLakeMessage[] = []
    let lastOffset = 0n

    for (const row of rows) {
      const key = row.key ? JSON.parse(row.key as string) : undefined
      const value = JSON.parse(row.value as string)

      const msg: KafkaLakeMessage = {
        _offset: toOffset(BigInt(row.offset as string)),
        _ts: toTimestampNs(BigInt(row.timestamp_ns as string)),
        _partition: toPartitionId(row.partition as number),
        _key: key,
        _value: value,
      }
      messages.push(msg)
      lastOffset = msg._offset
    }

    let bytesWritten = 0

    try {
    if (this.env.BUCKET) {
      const firstMsg = messages[0]
      if (!firstMsg) return
      const firstOffset = firstMsg._offset
      const filename = `${firstOffset}-${lastOffset}.parquet`
      const parquetPath = buildR2Path(this.topic, this.partition, filename)

      const parquetBuffer = messagesToParquetBuffer(messages)
      bytesWritten = parquetBuffer.byteLength

      if (parquetBuffer.byteLength > DEFAULT_LIMITS.MAX_BATCH_SIZE) {
        throw new ValidationError(
          `Flush data size ${parquetBuffer.byteLength} bytes exceeds maximum allowed size of ${DEFAULT_LIMITS.MAX_BATCH_SIZE} bytes`
        )
      }

      await this.env.BUCKET.put(parquetPath, parquetBuffer)

      const isFirstTransaction = this.transactionVersion === 0
      const modificationTime = Date.now()
      await this.writeDeltaLog(
        parquetPath,
        parquetBuffer.byteLength,
        modificationTime,
        isFirstTransaction
      )
    }

    const newHighWatermark = lastOffset + 1n
    this.lastFlushAt = Date.now()

    this.state.storage.transactionSync(() => {
      this.sql.exec(
        'INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)',
        'highWatermark',
        newHighWatermark.toString()
      )
      this.sql.exec(
        'INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)',
        'lowWatermark',
        newHighWatermark.toString()
      )
      this.sql.exec(
        'INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)',
        'lastFlushAt',
        this.lastFlushAt.toString()
      )

      this.sql.exec(
        'DELETE FROM messages WHERE CAST(offset AS INTEGER) <= CAST(? AS INTEGER)',
        lastOffset.toString()
      )
    })

    this.compactionCount++

    const latencyMs = Date.now() - startTime
    this.metrics.increment('kafkalake.flush.count', { ...tags, message_count: String(messages.length) })
    this.metrics.timing('kafkalake.flush.latency', latencyMs, tags)
    if (this.metrics.histogram) {
      this.metrics.histogram('kafkalake.flush.bytes', bytesWritten, tags)
    }
    } catch (error) {
      this.metrics.increment('kafkalake.flush.errors', tags)
      throw error
    }
  }

  // ===========================================================================
  // Topic Compaction
  // ===========================================================================

  /**
   * Compact the partition by keeping only the latest value per key.
   *
   * This implements Kafka-style log compaction:
   * - Messages with null keys are kept as-is (cannot be compacted)
   * - For messages with keys, only the latest value for each key is retained
   * - Messages are rewritten with new sequential offsets
   * - Tombstones (null values) can optionally be removed after a retention period
   *
   * @param options - Optional compaction options
   * @returns Compaction statistics
   */
  async compact(options?: {
    deleteRetentionMs?: number
  }): Promise<CompactionResult> {
    const startTime = Date.now()
    const tags = this.getMetricTags()

    try {
      // Read all messages from SQLite buffer
      const rows = this.sql.exec(
        'SELECT offset, timestamp_ns, partition, key, value FROM messages ORDER BY CAST(offset AS INTEGER)'
      ).toArray()

      if (rows.length === 0) {
        return {
          messagesRemoved: 0,
          spaceReclaimed: 0,
          uniqueKeysRetained: 0,
          durationMs: Date.now() - startTime,
          completedAt: Date.now(),
        }
      }

      const originalCount = rows.length
      const originalSize = this.estimateRowsSize(rows)

      // Parse and compact messages
      const now = BigInt(Date.now()) * 1_000_000n
      const latestByKey = new Map<string, typeof rows[0]>()
      const nullKeyRows: typeof rows[0][] = []

      for (const row of rows) {
        if (row.key === null || row.key === undefined) {
          nullKeyRows.push(row)
        } else {
          // Use key as-is (already JSON string or null)
          const keyStr = row.key as string
          latestByKey.set(keyStr, row)
        }
      }

      // Filter tombstones if retention specified
      let keyedRows = Array.from(latestByKey.values())
      if (options?.deleteRetentionMs !== undefined) {
        keyedRows = keyedRows.filter(row => {
          const value = row.value as string
          const isTombstone = value === 'null' || value === '' || value === 'undefined'
          if (!isTombstone) return true

          const timestamp = BigInt(row.timestamp_ns as string)
          const ageNs = now - timestamp
          const ageMs = Number(ageNs / 1_000_000n)
          return ageMs < options.deleteRetentionMs!
        })
      }

      // Combine and sort by original offset
      const allRows = [...nullKeyRows, ...keyedRows]
      allRows.sort((a, b) => {
        const offsetA = BigInt(a.offset as string)
        const offsetB = BigInt(b.offset as string)
        return Number(offsetA - offsetB)
      })

      // Rewrite with new sequential offsets
      this.state.storage.transactionSync(() => {
        // Delete all existing messages
        this.sql.exec('DELETE FROM messages')

        // Reinsert with new offsets
        for (let i = 0; i < allRows.length; i++) {
          const row = allRows[i]
          if (!row) continue
          this.sql.exec(
            'INSERT INTO messages (offset, timestamp_ns, partition, key, value) VALUES (?, ?, ?, ?, ?)',
            i.toString(),
            row.timestamp_ns as string,
            row.partition as number,
            row.key as string | null,
            row.value as string
          )
        }

        // Update metadata
        this.lastCompactionAt = Date.now()
        this.sql.exec(
          'INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)',
          'lastCompactionAt',
          this.lastCompactionAt.toString()
        )

        // Update high watermark if messages were compacted
        if (allRows.length > 0) {
          this.sql.exec(
            'INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)',
            'highWatermark',
            allRows.length.toString()
          )
        }
      })

      const newSize = this.estimateRowsSize(allRows)
      const messagesRemoved = originalCount - allRows.length

      const result: CompactionResult = {
        messagesRemoved,
        spaceReclaimed: Math.max(0, originalSize - newSize),
        uniqueKeysRetained: latestByKey.size,
        durationMs: Date.now() - startTime,
        completedAt: Date.now(),
      }

      // Record metrics
      this.metrics.increment('kafkalake.compact.count', tags)
      this.metrics.timing('kafkalake.compact.latency', result.durationMs, tags)
      if (this.metrics.histogram) {
        this.metrics.histogram('kafkalake.compact.messages_removed', messagesRemoved, tags)
      }

      return result
    } catch (error) {
      this.metrics.increment('kafkalake.compact.errors', tags)
      throw error
    }
  }

  /**
   * Estimate the size of rows in bytes (rough approximation).
   */
  private estimateRowsSize(rows: Record<string, unknown>[]): number {
    let size = 0
    for (const row of rows) {
      // Base size for each row
      size += 20 // offset, timestamp, partition overhead
      // Key size
      if (row.key !== null && row.key !== undefined) {
        size += (row.key as string).length * 2
      }
      // Value size
      if (row.value !== null && row.value !== undefined) {
        size += (row.value as string).length * 2
      }
    }
    return size
  }

  /**
   * Set topic configuration for this partition.
   *
   * @param config - Topic configuration
   */
  async setTopicConfig(config: Partial<TopicConfig>): Promise<void> {
    this.topicConfig = { ...this.topicConfig, ...config }
    this.sql.exec(
      'INSERT OR REPLACE INTO partition_meta (key, value) VALUES (?, ?)',
      'topicConfig',
      JSON.stringify(this.topicConfig)
    )
  }

  /**
   * Get current topic configuration.
   */
  getTopicConfig(): Partial<TopicConfig> {
    return { ...this.topicConfig }
  }

  /**
   * Get the last compaction timestamp.
   */
  getLastCompactionAt(): number {
    return this.lastCompactionAt
  }

  // ===========================================================================
  // WebSocket Lifecycle (delegated to StreamingHandler)
  // ===========================================================================

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    return await this.streamingHandler.webSocketMessage(ws, message)
  }

  async webSocketClose(ws: WebSocket, code: number, reason: string): Promise<void> {
    return await this.streamingHandler.webSocketClose(ws, code, reason)
  }

  async webSocketError(ws: WebSocket, error: unknown): Promise<void> {
    return await this.streamingHandler.webSocketError(ws, error)
  }

  // ===========================================================================
  // HTTP API Handler (delegated to HttpRouter)
  // ===========================================================================

  async fetch(request: Request): Promise<Response> {
    // Check API version before routing
    const requestVersion = extractVersionFromRequest(request)
    if (!isVersionSupported(requestVersion)) {
      return jsonResponse(
        {
          error: `Unsupported API version: ${requestVersion}`,
          code: 'UNSUPPORTED_VERSION',
          supportedVersions: [API_VERSION],
        },
        { status: 400 }
      )
    }

    const _effectiveVersion = getEffectiveVersion(requestVersion)

    return await this.httpRouter.route(request)
  }
}

export default PartitionDO
