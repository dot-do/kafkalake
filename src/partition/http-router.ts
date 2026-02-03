/**
 * HTTP Router for Partition Durable Object
 *
 * Handles HTTP request routing, validation, and response formatting.
 * Separates routing concerns from core partition business logic.
 *
 * @module partition/http-router
 */

import type { Logger } from '../types.js'
import { noopLogger } from '../logging/index.js'
import { serializeBigIntAsNumber } from '../utils/bigint-serialization.js'
import {
  validateRequestSize,
  validateBatchSize,
  ValidationError,
} from '../validation.js'
import {
  validateProduceRequest,
  validateQueryRequest,
  validateSQLQueryRequest,
} from '../validation/request-validators.js'
import { SerializationError } from '../errors.js'
import type {
  ProduceMessage,
  QueryFilter,
  FindOptions,
  KafkaLakeMessage,
  InitProducerIdResponse,
} from '../types.js'
import {
  VERSION_HEADER,
  API_VERSION,
} from '../api/index.js'

// =============================================================================
// JSON Serialization Utilities
// =============================================================================

/**
 * Serialize an object to JSON with BigInt support
 *
 * JavaScript's native JSON.stringify() throws on BigInt values. This function
 * uses a safe encoding strategy to serialize BigInt as raw numeric values
 * (not quoted strings) for proper numeric handling by consumers.
 *
 * @param obj - Object to serialize (may contain BigInt values)
 * @returns JSON string with BigInt values as unquoted numbers
 */
export function stringifyWithBigInt(obj: object): string {
  return serializeBigIntAsNumber(obj)
}

/**
 * Create an HTTP Response with JSON body and BigInt support
 *
 * Convenience function for returning JSON responses from API endpoints
 * with proper Content-Type header and BigInt serialization.
 *
 * @param data - Object to serialize as JSON response body
 * @param init - Optional Response initialization options
 * @returns Response object with JSON body and application/json content type
 */
export function jsonResponse(data: object, init?: ResponseInit): Response {
  const body = stringifyWithBigInt(data)
  return new Response(body, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      [VERSION_HEADER]: API_VERSION,
      ...init?.headers,
    },
  })
}

// =============================================================================
// Route Handler Types
// =============================================================================

/**
 * Handler for produce requests
 */
export interface ProduceHandler {
  initialize(topic: string, partition: number): Promise<void>
  produce<T>(messages: ProduceMessage<T>[]): Promise<{ offsets: bigint[] }>
  initProducerId(producerId?: string, expectedEpoch?: number): Promise<InitProducerIdResponse>
  produceIdempotent<T>(
    producerId: string,
    epoch: number,
    firstSequence: number,
    messages: ProduceMessage<T>[]
  ): Promise<{ offsets: bigint[]; duplicateCount: number }>
}

/**
 * Handler for read requests
 */
export interface ReadHandler {
  read(startOffset: bigint, maxMessages: number): Promise<KafkaLakeMessage[]>
  find(filter?: QueryFilter, options?: FindOptions): Promise<KafkaLakeMessage[]>
  getMetadata(): Promise<{
    topic: string
    partition: number
    highWatermark: bigint
    lowWatermark: bigint
    bufferSize: number
  }>
}

/**
 * Handler for flush/query requests
 */
export interface FlushHandler {
  flush(): Promise<void>
  executeQuery(query: string): Promise<unknown[]>
  compact(options?: { deleteRetentionMs?: number }): Promise<{
    messagesRemoved: number
    spaceReclaimed: number
    uniqueKeysRetained: number
    durationMs: number
    completedAt: number
  }>
}

/**
 * Handler for internal/debug endpoints
 */
export interface InternalHandler {
  getSchemaInfo(): { columns: { name: string; type: string }[] }
  getJournalMode(): string
  getSyncMode(): string
  getIndexes(): string[]
  getSqlCount(): number
  getTableInfo(): { columns: { name: string; type: string; pk: boolean }[] }
  getWalStatus(): { walPages: number; checkpointCount: number; rowCount: number }
  getTransactionMode(): string
  getQueryPlan(startOffset: string, maxMessages: string): string
  getCompactionStats(): { compactionCount: number; lastCompactionOffset: bigint }
  getWalConfig(): { checkpointThresholdPages: number; autocheckpoint: number }
  getAlarmStatus(): Promise<{ alarmScheduled: boolean; nextAlarmMs: number | null }>
  getState(): { lastFlushAt: number }
  getTables(): string[]
  getStorageType(): string
}

/**
 * Combined handlers interface for HTTP router
 */
export interface HttpRouterHandlers {
  produce: ProduceHandler
  read: ReadHandler
  flush: FlushHandler
  internal: InternalHandler
}

// =============================================================================
// HTTP Router
// =============================================================================

/**
 * HTTP Router for Partition DO
 *
 * Routes incoming HTTP requests to appropriate handlers based on
 * method and path. Handles request validation and error responses.
 */
export class HttpRouter {
  private handlers: HttpRouterHandlers
  private logger: Logger
  private streamingHandler?: {
    handleSSEStream(request: Request, url: URL): Response
    handleWebSocketUpgrade(request: Request, url: URL): Response
  }
  private webhookHandler?: {
    handleWebhookRequest(request: Request, path: string, url: URL): Promise<Response | null>
  }

  constructor(handlers: HttpRouterHandlers, logger: Logger = noopLogger) {
    this.handlers = handlers
    this.logger = logger
  }

  /**
   * Set the streaming handler for SSE and WebSocket endpoints
   */
  setStreamingHandler(handler: {
    handleSSEStream(request: Request, url: URL): Response
    handleWebSocketUpgrade(request: Request, url: URL): Response
  }): void {
    this.streamingHandler = handler
  }

  /**
   * Set the webhook handler for webhook endpoints
   */
  setWebhookHandler(handler: {
    handleWebhookRequest(request: Request, path: string, url: URL): Promise<Response | null>
  }): void {
    this.webhookHandler = handler
  }

  /**
   * Route an incoming HTTP request
   *
   * @param request - HTTP request to route
   * @returns HTTP response
   */
  async route(request: Request): Promise<Response> {
    const url = new URL(request.url)
    const path = url.pathname

    try {
      // Main API endpoints
      if (request.method === 'POST' && path === '/produce') {
        return await this.handleProduce(request)
      }

      if (request.method === 'GET' && path === '/read') {
        return await this.handleRead(url)
      }

      if (request.method === 'GET' && path === '/metadata') {
        return await this.handleMetadata()
      }

      if (request.method === 'POST' && path === '/find') {
        return await this.handleFind(request)
      }

      if (request.method === 'POST' && path === '/flush') {
        return await this.handleFlush()
      }

      if (request.method === 'POST' && path === '/query') {
        return await this.handleQuery(request)
      }

      if (request.method === 'POST' && path === '/compact') {
        return await this.handleCompact(request)
      }

      // Idempotent producer endpoints
      if (request.method === 'POST' && path === '/init-producer-id') {
        return await this.handleInitProducerId(request)
      }

      if (request.method === 'POST' && path === '/produce-idempotent') {
        return await this.handleProduceIdempotent(request)
      }

      // SSE streaming endpoint
      if (request.method === 'GET' && path === '/stream') {
        if (!this.streamingHandler) {
          return new Response('Streaming not available', { status: 501 })
        }
        return await this.streamingHandler.handleSSEStream(request, url)
      }

      // WebSocket endpoint
      if (request.method === 'GET' && path === '/ws') {
        if (!this.streamingHandler) {
          return new Response('WebSocket not available', { status: 501 })
        }
        const upgradeHeader = request.headers.get('Upgrade')
        if (upgradeHeader !== 'websocket') {
          return new Response('Expected websocket upgrade', { status: 426 })
        }
        return await this.streamingHandler.handleWebSocketUpgrade(request, url)
      }

      // Webhook endpoints - delegate to webhook handler
      if (path.startsWith('/webhooks')) {
        if (this.webhookHandler) {
          const response = await this.webhookHandler.handleWebhookRequest(request, path, url)
          if (response) {
            return response
          }
        }
        return jsonResponse({ error: 'WebhookDO not available' }, { status: 503 })
      }

      // Internal test endpoints
      if (path.startsWith('/internal/')) {
        return await this.handleInternal(request, path, url)
      }

      return new Response('Not Found', {
        status: 404,
        headers: { [VERSION_HEADER]: API_VERSION },
      })
    } catch (error) {
      return this.handleError(error)
    }
  }

  // ---------------------------------------------------------------------------
  // Main API Handlers
  // ---------------------------------------------------------------------------

  private async handleProduce(request: Request): Promise<Response> {
    // Validate request size from Content-Length header
    const contentLength = request.headers.get('Content-Length') ?? undefined
    validateRequestSize(contentLength)

    // Parse and validate request body
    const rawBody = await request.json()
    const body = validateProduceRequest(rawBody)

    // Validate batch size
    validateBatchSize(body.messages)

    // Initialize if needed (includes topic name validation)
    await this.handlers.produce.initialize(body.topic, body.partition)

    // Produce messages
    const result = await this.handlers.produce.produce(body.messages as ProduceMessage[])
    return jsonResponse(result)
  }

  private async handleRead(url: URL): Promise<Response> {
    const startOffset = BigInt(url.searchParams.get('startOffset') ?? '0')
    const maxMessages = parseInt(url.searchParams.get('maxMessages') ?? '100', 10)

    const messages = await this.handlers.read.read(startOffset, maxMessages)
    return jsonResponse({ messages })
  }

  private async handleMetadata(): Promise<Response> {
    const metadata = await this.handlers.read.getMetadata()
    return jsonResponse(metadata)
  }

  private async handleFind(request: Request): Promise<Response> {
    // Parse and validate request body
    const rawBody = await request.json()
    const body = validateQueryRequest(rawBody)

    const messages = await this.handlers.read.find(body.filter, body.options)
    return jsonResponse({ messages })
  }

  private async handleFlush(): Promise<Response> {
    await this.handlers.flush.flush()
    return jsonResponse({ success: true })
  }

  private async handleQuery(request: Request): Promise<Response> {
    const rawBody = await request.json()
    const body = validateSQLQueryRequest(rawBody)
    const rows = await this.handlers.flush.executeQuery(body.query)
    return jsonResponse({ rows })
  }

  private async handleCompact(request: Request): Promise<Response> {
    // Parse optional request body for compaction options
    let options: { deleteRetentionMs?: number } | undefined
    try {
      const rawBody = await request.json() as { deleteRetentionMs?: number }
      if (rawBody && typeof rawBody === 'object') {
        options = {}
        if (typeof rawBody.deleteRetentionMs === 'number') {
          options.deleteRetentionMs = rawBody.deleteRetentionMs
        }
      }
    } catch {
      // No body or invalid JSON - use default options
    }

    const result = await this.handlers.flush.compact(options)
    return jsonResponse(result)
  }

  // ---------------------------------------------------------------------------
  // Idempotent Producer Handlers
  // ---------------------------------------------------------------------------

  private async handleInitProducerId(request: Request): Promise<Response> {
    const rawBody = await request.json() as {
      producerId?: string
      expectedEpoch?: number
    }

    const result = await this.handlers.produce.initProducerId(
      rawBody.producerId,
      rawBody.expectedEpoch
    )

    return jsonResponse(result)
  }

  private async handleProduceIdempotent(request: Request): Promise<Response> {
    // Validate request size from Content-Length header
    const contentLength = request.headers.get('Content-Length') ?? undefined
    validateRequestSize(contentLength)

    // Parse request body
    const rawBody = await request.json() as {
      topic: string
      partition: number
      producerId: string
      epoch: number
      firstSequence: number
      messages: ProduceMessage[]
    }

    // Validate required fields
    if (!rawBody.producerId || typeof rawBody.producerId !== 'string') {
      throw new ValidationError('producerId is required for idempotent produce')
    }
    if (typeof rawBody.epoch !== 'number') {
      throw new ValidationError('epoch is required for idempotent produce')
    }
    if (typeof rawBody.firstSequence !== 'number') {
      throw new ValidationError('firstSequence is required for idempotent produce')
    }
    if (!Array.isArray(rawBody.messages)) {
      throw new ValidationError('messages must be an array')
    }

    // Validate batch size
    validateBatchSize(rawBody.messages)

    // Initialize if needed
    await this.handlers.produce.initialize(rawBody.topic, rawBody.partition)

    // Produce with idempotency
    const result = await this.handlers.produce.produceIdempotent(
      rawBody.producerId,
      rawBody.epoch,
      rawBody.firstSequence,
      rawBody.messages
    )

    return jsonResponse(result)
  }

  // ---------------------------------------------------------------------------
  // Internal Endpoint Handlers
  // ---------------------------------------------------------------------------

  private async handleInternal(request: Request, path: string, url: URL): Promise<Response> {
    const internal = this.handlers.internal

    if (request.method === 'GET' && path === '/internal/schema') {
      return jsonResponse(internal.getSchemaInfo())
    }

    if (request.method === 'GET' && path === '/internal/journal-mode') {
      return jsonResponse({ journalMode: internal.getJournalMode() })
    }

    if (request.method === 'GET' && path === '/internal/sync-mode') {
      return jsonResponse({ synchronous: internal.getSyncMode() })
    }

    if (request.method === 'GET' && path === '/internal/indexes') {
      return jsonResponse({ indexes: internal.getIndexes() })
    }

    if (request.method === 'GET' && path === '/internal/sql-count') {
      return jsonResponse({ count: internal.getSqlCount() })
    }

    if (request.method === 'GET' && path === '/internal/table-info') {
      return jsonResponse(internal.getTableInfo())
    }

    if (request.method === 'GET' && path === '/internal/wal-status') {
      return jsonResponse(internal.getWalStatus())
    }

    if (request.method === 'POST' && path === '/internal/simulate-crash') {
      // Simulate crash - in Cloudflare DO, WAL is automatically persisted
      return jsonResponse({ success: true })
    }

    if (request.method === 'GET' && path === '/internal/transaction-mode') {
      return jsonResponse({ mode: internal.getTransactionMode() })
    }

    if (request.method === 'POST' && path === '/internal/insert-raw') {
      return jsonResponse({ error: 'Not implemented' }, { status: 400 })
    }

    if (request.method === 'GET' && path === '/internal/query-plan') {
      const startOffset = url.searchParams.get('startOffset') ?? '0'
      const maxMessages = url.searchParams.get('maxMessages') ?? '10'
      const plan = internal.getQueryPlan(startOffset, maxMessages)
      return jsonResponse({ plan })
    }

    if (request.method === 'GET' && path === '/internal/compaction-stats') {
      return jsonResponse(internal.getCompactionStats())
    }

    if (request.method === 'GET' && path === '/internal/wal-config') {
      return jsonResponse(internal.getWalConfig())
    }

    if (request.method === 'GET' && path === '/internal/alarm-status') {
      return jsonResponse(await internal.getAlarmStatus())
    }

    if (request.method === 'GET' && path === '/internal/state') {
      return jsonResponse(internal.getState())
    }

    if (request.method === 'GET' && path === '/internal/tables') {
      return jsonResponse({ tables: internal.getTables() })
    }

    if (request.method === 'GET' && path === '/internal/storage-type') {
      return jsonResponse({ storageType: internal.getStorageType() })
    }

    return new Response('Not Found', { status: 404 })
  }

  // ---------------------------------------------------------------------------
  // Error Handling
  // ---------------------------------------------------------------------------

  private handleError(error: unknown): Response {
    // Return 400 for validation errors
    if (error instanceof ValidationError) {
      return Response.json(
        { error: error.message, code: 'VALIDATION_ERROR' },
        { status: 400 }
      )
    }

    // Return 400 for serialization errors (permanent, non-retryable)
    if (error instanceof SerializationError) {
      return Response.json(
        { error: error.message, code: 'SERIALIZATION_ERROR' },
        { status: 400 }
      )
    }

    this.logger.error('PartitionDO error', error)
    return Response.json(
      {
        error: error instanceof Error ? error.message : 'Unknown error',
        code: 'INTERNAL_ERROR',
      },
      { status: 500 }
    )
  }
}
