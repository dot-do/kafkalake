/**
 * Streaming Handler for Partition Durable Object
 *
 * Handles Server-Sent Events (SSE) and WebSocket connections for real-time
 * message streaming. Separates streaming concerns from core partition logic.
 *
 * @module partition/streaming-handler
 */
import type { KafkaLakeMessage, QueryFilter } from '../types.js';
/**
 * Configuration for SSE (Server-Sent Events) subscribers
 *
 * Tracks the state of each SSE connection including the readable stream
 * controller, current offset position, and optional message filter.
 */
export interface SSESubscriber {
    /** Controller for pushing data to the SSE stream */
    controller: ReadableStreamDefaultController<Uint8Array>;
    /** Initial offset to start consuming from */
    startOffset: bigint;
    /** Last successfully sent offset (exclusive - next offset to send) */
    lastSentOffset: bigint;
    /** Optional filter to apply to messages before sending */
    filter?: QueryFilter;
}
/**
 * WebSocket connection state
 */
export interface WebSocketState {
    /** Starting offset for message consumption */
    startOffset: bigint;
    /** Optional filter to apply to messages */
    filter?: QueryFilter;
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
    getMessagesFrom(startOffset: bigint, limit: number, filter?: QueryFilter): KafkaLakeMessage[];
}
/**
 * Partition context for streaming
 */
export interface StreamingContext {
    /** Topic name */
    topic: string;
    /** Partition number */
    partition: number;
}
/**
 * Streaming Handler for SSE and WebSocket connections
 *
 * Manages real-time message streaming to connected clients via SSE or WebSocket.
 * Handles connection lifecycle, message delivery, and cleanup.
 */
export declare class StreamingHandler {
    /** Active SSE subscribers keyed by unique subscriber ID */
    private sseSubscribers;
    /** Counter for generating unique SSE subscriber IDs */
    private sseSubscriberCounter;
    /** Active WebSocket connections with their consumption state */
    private webSockets;
    /** Durable Object state for WebSocket management */
    private state;
    /** Message retriever callback */
    private messageRetriever;
    /** Partition context */
    private context;
    constructor(state: DurableObjectState, messageRetriever: MessageRetriever, context: StreamingContext);
    /**
     * Update the streaming context (e.g., after initialization)
     */
    updateContext(context: Partial<StreamingContext>): void;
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
    handleSSEStream(request: Request, url: URL): Response;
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
    private sendPendingSSEMessages;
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
    handleWebSocketUpgrade(request: Request, url: URL): Response;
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
    private sendPendingWebSocketMessages;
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
    webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void>;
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
    webSocketClose(ws: WebSocket, code: number, reason: string): Promise<void>;
    /**
     * Handle WebSocket error
     *
     * Called when a WebSocket connection encounters an error.
     * Cleans up the connection tracking state.
     *
     * @param ws - WebSocket connection
     * @param error - Error that occurred
     */
    webSocketError(ws: WebSocket, error: unknown): Promise<void>;
    /**
     * Notify all subscribers about new messages
     *
     * Called after successful produce to push messages to:
     * - Active SSE connections
     * - Active WebSocket connections
     *
     * @param startOffset - Offset of the first new message
     */
    notifySubscribers(startOffset: bigint): void;
    /**
     * Get the number of active SSE subscribers
     */
    getSSESubscriberCount(): number;
    /**
     * Get the number of active WebSocket connections
     */
    getWebSocketCount(): number;
}
//# sourceMappingURL=streaming-handler.d.ts.map