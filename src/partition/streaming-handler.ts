/**
 * Streaming Handler for Partition Durable Object
 *
 * Handles Server-Sent Events (SSE) and WebSocket connections for real-time
 * message streaming. Separates streaming concerns from core partition logic.
 *
 * @module partition/streaming-handler
 */

import type { KafkaLakeMessage, QueryFilter } from '../types.js'
import { stringifyWithBigInt } from './http-router.js'
import { DEFAULT_CONFIG } from '../config.js'
import { VERSION_HEADER, API_VERSION } from '../api/index.js'

// =============================================================================
// Type Definitions
// =============================================================================

/**
 * Configuration for SSE (Server-Sent Events) subscribers
 *
 * Tracks the state of each SSE connection including the readable stream
 * controller, current offset position, and optional message filter.
 */
export interface SSESubscriber {
  /** Controller for pushing data to the SSE stream */
  controller: ReadableStreamDefaultController<Uint8Array>
  /** Initial offset to start consuming from */
  startOffset: bigint
  /** Last successfully sent offset (exclusive - next offset to send) */
  lastSentOffset: bigint
  /** Optional filter to apply to messages before sending */
  filter?: QueryFilter | undefined
}

/**
 * WebSocket connection state
 */
export interface WebSocketState {
  /** Starting offset for message consumption */
  startOffset: bigint
  /** Optional filter to apply to messages */
  filter?: QueryFilter | undefined
}

/**
 * Message retrieval callback interface
 */
export interface MessageRetriever {
  /**
   * Get messages starting from a specific offset
   *
   * @param startOffset - Offset to start reading from (inclusive)
   * @param limit - Maximum number of messages to return
   * @param filter - Optional filter to apply to messages
   * @returns Array of matching messages
   */
  getMessagesFrom(startOffset: bigint, limit: number, filter?: QueryFilter): KafkaLakeMessage[]
}

/**
 * Partition context for streaming
 */
export interface StreamingContext {
  /** Topic name */
  topic: string
  /** Partition number */
  partition: number
}

// =============================================================================
// Streaming Handler
// =============================================================================

/**
 * Streaming Handler for SSE and WebSocket connections
 *
 * Manages real-time message streaming to connected clients via SSE or WebSocket.
 * Handles connection lifecycle, message delivery, and cleanup.
 */
export class StreamingHandler {
  /** Active SSE subscribers keyed by unique subscriber ID */
  private sseSubscribers: Map<string, SSESubscriber> = new Map()

  /** Counter for generating unique SSE subscriber IDs */
  private sseSubscriberCounter: number = 0

  /** Active WebSocket connections with their consumption state */
  private webSockets: Map<WebSocket, WebSocketState> = new Map()

  /** Durable Object state for WebSocket management */
  private state: DurableObjectState

  /** Message retriever callback */
  private messageRetriever: MessageRetriever

  /** Partition context */
  private context: StreamingContext

  constructor(
    state: DurableObjectState,
    messageRetriever: MessageRetriever,
    context: StreamingContext
  ) {
    this.state = state
    this.messageRetriever = messageRetriever
    this.context = context
  }

  /**
   * Update the streaming context (e.g., after initialization)
   */
  updateContext(context: Partial<StreamingContext>): void {
    if (context.topic !== undefined) {
      this.context.topic = context.topic
    }
    if (context.partition !== undefined) {
      this.context.partition = context.partition
    }
  }

  // ===========================================================================
  // SSE Streaming
  // ===========================================================================

  /**
   * Handle SSE streaming request
   *
   * Creates a Server-Sent Events stream that pushes messages in real-time.
   * The client receives:
   * 1. A `connected` event with subscriber info
   * 2. Any existing messages from the start offset
   * 3. New messages as they are produced
   *
   * ## Query Parameters
   *
   * - `offset` - Starting offset (default: 0)
   * - `filter` - JSON-encoded query filter for message filtering
   *
   * @param request - HTTP request
   * @param url - Parsed URL with query parameters
   * @returns Response with SSE stream body
   */
  handleSSEStream(request: Request, url: URL): Response {
    const startOffset = BigInt(url.searchParams.get('offset') ?? '0')
    const filterParam = url.searchParams.get('filter')
    const filter = filterParam ? JSON.parse(filterParam) as QueryFilter : undefined

    const subscriberId = `sse-${++this.sseSubscriberCounter}`

    // Create a readable stream for SSE
    const stream = new ReadableStream<Uint8Array>({
      start: (controller) => {
        // Register subscriber
        const subscriber: SSESubscriber = {
          controller,
          startOffset,
          lastSentOffset: startOffset,
          filter,
        }
        this.sseSubscribers.set(subscriberId, subscriber)

        try {
          // Send initial connection event
          const connectEvent = `event: connected\ndata: ${JSON.stringify({ subscriberId, offset: startOffset.toString() })}\n\n`
          controller.enqueue(new TextEncoder().encode(connectEvent))

          // Send any existing messages from the start offset
          this.sendPendingSSEMessages(subscriberId, subscriber)
        } catch (error) {
          // Cleanup subscriber on any error during initialization
          this.sseSubscribers.delete(subscriberId)
          try { controller.close() } catch { /* controller may already be errored */ }
          throw error
        }
      },
      cancel: () => {
        // Client disconnected - remove subscriber
        this.sseSubscribers.delete(subscriberId)
      },
    })

    return new Response(stream, {
      headers: {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        'Connection': 'keep-alive',
        'X-Accel-Buffering': 'no', // Disable nginx buffering
        [VERSION_HEADER]: API_VERSION,
      },
    })
  }

  /**
   * Send pending messages to an SSE subscriber
   *
   * Fetches messages from the subscriber's current offset and pushes them
   * through the SSE stream. Updates the subscriber's offset as messages
   * are sent successfully.
   *
   * @param subscriberId - Unique identifier for the subscriber
   * @param subscriber - Subscriber state including stream controller
   */
  private sendPendingSSEMessages(subscriberId: string, subscriber: SSESubscriber): void {
    try {
      const messages = this.messageRetriever.getMessagesFrom(
        subscriber.lastSentOffset,
        DEFAULT_CONFIG.streaming.maxStreamBatchSize,
        subscriber.filter
      )

      for (const msg of messages) {
        const data = `data: ${stringifyWithBigInt(msg)}\n\n`
        subscriber.controller.enqueue(new TextEncoder().encode(data))
        subscriber.lastSentOffset = msg._offset + 1n
      }
    } catch (error) {
      // Subscriber may have disconnected - clean up
      this.sseSubscribers.delete(subscriberId)
      try { subscriber.controller.close() } catch { /* controller may already be closed/errored */ }
    }
  }

  // ===========================================================================
  // WebSocket Support
  // ===========================================================================

  /**
   * Handle WebSocket upgrade request
   *
   * Creates a WebSocket connection for bidirectional message streaming.
   * Cloudflare Durable Objects support WebSocket hibernation for
   * efficient long-lived connections.
   *
   * ## Query Parameters
   *
   * - `offset` - Starting offset (default: 0)
   * - `filter` - JSON-encoded query filter for message filtering
   *
   * ## Client Messages
   *
   * - `{ action: 'subscribe', offset?, filter? }` - Update subscription
   * - `{ action: 'seek', offset }` - Jump to specific offset
   * - `{ action: 'ping' }` - Heartbeat (returns `{ type: 'pong' }`)
   *
   * @param request - HTTP request with Upgrade header
   * @param url - Parsed URL with query parameters
   * @returns 101 Switching Protocols response
   */
  handleWebSocketUpgrade(request: Request, url: URL): Response {
    const startOffset = BigInt(url.searchParams.get('offset') ?? '0')
    const filterParam = url.searchParams.get('filter')
    const filter = filterParam ? JSON.parse(filterParam) as QueryFilter : undefined

    // Create WebSocket pair
    const pair = new WebSocketPair()
    const [client, server] = Object.values(pair) as [WebSocket, WebSocket]

    // Accept the WebSocket connection
    this.state.acceptWebSocket(server)

    // Store connection config
    this.webSockets.set(server, { startOffset, filter })

    try {
      // Send welcome message (includes API version for client version negotiation)
      server.send(stringifyWithBigInt({
        type: 'connected',
        version: API_VERSION,
        offset: startOffset,
        topic: this.context.topic,
        partition: this.context.partition,
      }))

      // Send any existing messages from the start offset
      this.sendPendingWebSocketMessages(server, startOffset, filter)
    } catch (error) {
      // Cleanup WebSocket state on any error during initialization
      this.webSockets.delete(server)
      try { server.close(1011, 'Internal error during initialization') } catch { /* already closed */ }
      throw error
    }

    return new Response(null, { status: 101, webSocket: client })
  }

  /**
   * Send pending messages to a WebSocket client
   *
   * Fetches messages from the specified offset and sends them through
   * the WebSocket connection. Updates the client's offset as messages
   * are sent successfully.
   *
   * @param ws - WebSocket connection
   * @param startOffset - Offset to start reading from
   * @param filter - Optional filter to apply to messages
   */
  private sendPendingWebSocketMessages(ws: WebSocket, startOffset: bigint, filter?: QueryFilter): void {
    try {
      const config = this.webSockets.get(ws)
      if (!config) return

      const messages = this.messageRetriever.getMessagesFrom(startOffset, DEFAULT_CONFIG.streaming.maxStreamBatchSize, filter)

      for (const msg of messages) {
        ws.send(stringifyWithBigInt({
          type: 'message',
          data: msg,
        }))
        config.startOffset = msg._offset + 1n
      }
    } catch (error) {
      // WebSocket may have closed - clean up
      this.webSockets.delete(ws)
      try { ws.close(1011, 'Error sending messages') } catch { /* already closed */ }
    }
  }

  /**
   * Handle incoming WebSocket messages
   *
   * Called by Cloudflare's WebSocket hibernation API when a client
   * sends a message. Processes subscription updates, seek requests,
   * and ping/pong heartbeats.
   *
   * @param ws - WebSocket connection
   * @param message - Message data (string or binary)
   */
  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    try {
      const data = typeof message === 'string' ? message : new TextDecoder().decode(message)
      const parsed = JSON.parse(data) as {
        action: string
        offset?: string
        filter?: QueryFilter
      }

      const config = this.webSockets.get(ws)
      if (!config) return

      switch (parsed.action) {
        case 'subscribe':
          // Update subscription config
          if (parsed.offset !== undefined) {
            config.startOffset = BigInt(parsed.offset)
          }
          if (parsed.filter !== undefined) {
            config.filter = parsed.filter
          }
          // Send pending messages with new config
          this.sendPendingWebSocketMessages(ws, config.startOffset, config.filter)
          break

        case 'seek':
          // Seek to a specific offset
          if (parsed.offset !== undefined) {
            config.startOffset = BigInt(parsed.offset)
            this.sendPendingWebSocketMessages(ws, config.startOffset, config.filter)
          }
          break

        case 'ping':
          ws.send(JSON.stringify({ type: 'pong' }))
          break

        default:
          ws.send(JSON.stringify({ type: 'error', message: `Unknown action: ${parsed.action}` }))
      }
    } catch (error) {
      // Attempt to send error message to client; if ws.send fails,
      // the WebSocket is broken so clean up the connection state
      try {
        const errorMessage = error instanceof Error ? error.message : String(error)
        ws.send(JSON.stringify({ type: 'error', message: errorMessage }))
      } catch {
        this.webSockets.delete(ws)
        try { ws.close(1011, 'Error processing message') } catch { /* already closed */ }
      }
    }
  }

  /**
   * Handle WebSocket close
   *
   * Called when a WebSocket connection is closed by the client.
   * Cleans up the connection tracking state.
   *
   * @param ws - WebSocket connection
   * @param code - WebSocket close code
   * @param reason - Close reason message
   */
  async webSocketClose(ws: WebSocket, code: number, reason: string): Promise<void> {
    this.webSockets.delete(ws)
  }

  /**
   * Handle WebSocket error
   *
   * Called when a WebSocket connection encounters an error.
   * Cleans up the connection tracking state.
   *
   * @param ws - WebSocket connection
   * @param error - Error that occurred
   */
  async webSocketError(ws: WebSocket, error: unknown): Promise<void> {
    this.webSockets.delete(ws)
  }

  // ===========================================================================
  // Notification Methods
  // ===========================================================================

  /**
   * Notify all subscribers about new messages
   *
   * Called after successful produce to push messages to:
   * - Active SSE connections
   * - Active WebSocket connections
   *
   * @param startOffset - Offset of the first new message
   */
  notifySubscribers(startOffset: bigint): void {
    // Notify SSE subscribers
    for (const [id, subscriber] of this.sseSubscribers) {
      this.sendPendingSSEMessages(id, subscriber)
    }

    // Notify WebSocket clients
    for (const [ws, config] of this.webSockets) {
      this.sendPendingWebSocketMessages(ws, config.startOffset, config.filter)
    }
  }

  // ===========================================================================
  // Accessors
  // ===========================================================================

  /**
   * Get the number of active SSE subscribers
   */
  getSSESubscriberCount(): number {
    return this.sseSubscribers.size
  }

  /**
   * Get the number of active WebSocket connections
   */
  getWebSocketCount(): number {
    return this.webSockets.size
  }
}
