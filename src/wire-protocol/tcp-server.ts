/**
 * Kafka Wire Protocol TCP Server
 *
 * Implements a TCP server that accepts Kafka wire protocol connections
 * and routes them to the KafkaLake storage layer.
 *
 * Features:
 * - Per-connection state management with SocketStateManager
 * - Buffer management for streaming message extraction
 * - Backpressure handling with high/low water marks
 * - Configurable timeout management
 * - Connection statistics tracking
 * - Graceful shutdown with drain support
 * - TLS/SSL support
 *
 * Kafka Wire Protocol Message Format:
 * - 4-byte big-endian length prefix (excluding the length field itself)
 * - Followed by the message payload
 *
 * Usage:
 *   import { createServer } from '@dotdo/kafkalake/wire-protocol';
 *   const server = createServer({ port: 9092 });
 *   await server.start();
 */

import type { Socket, Server } from 'node:net'
import type { TLSSocket, Server as TLSServer, SecureContextOptions } from 'node:tls'
import {
  createWireProtocolLogger,
  createRequestTimer,
  type WireProtocolLogger,
  type RequestTimer,
} from './logger.js'
import {
  createAuthenticationState,
  type AuthenticationState,
} from './sasl-handler.js'

// Re-export AuthenticationState for consumers
export type { AuthenticationState } from './sasl-handler.js'

// ============================================================================
// Types
// ============================================================================

/**
 * TLS configuration options for secure connections
 */
export interface TlsOptions {
  /** Enable TLS (default: false) */
  enabled: boolean

  /** Path to certificate file or certificate content */
  cert?: string

  /** Path to private key file or key content */
  key?: string

  /** Path to CA certificate file or CA content */
  ca?: string

  /** Passphrase for the private key */
  passphrase?: string

  /** Require client certificates (mTLS) */
  requestCert?: boolean

  /** Reject unauthorized certificates */
  rejectUnauthorized?: boolean
}

/**
 * Backpressure handling configuration
 */
export interface BackpressureConfig {
  /** High water mark - pause reading when buffer exceeds this (default: 16KB) */
  highWaterMark?: number

  /** Low water mark - resume reading when buffer drops below this (default: 8KB) */
  lowWaterMark?: number

  /** Maximum time to wait for drain in ms (default: 30000) */
  drainTimeout?: number
}

/**
 * Buffer pool configuration for memory efficiency
 */
export interface BufferPoolConfig {
  /** Initial buffer size (default: 4KB) */
  initialSize?: number

  /** Maximum buffer size before allocation (default: 1MB) */
  maxSize?: number

  /** Number of buffers to pre-allocate (default: 10) */
  poolSize?: number
}

/**
 * Graceful shutdown configuration
 */
export interface ShutdownConfig {
  /** Maximum time to wait for connections to drain in ms (default: 30000) */
  drainTimeout?: number

  /** Send goaway/closing notice to clients */
  notifyClients?: boolean

  /** Force close after drain timeout */
  forceClose?: boolean
}

/**
 * Connection statistics for monitoring
 */
export interface ConnectionStats {
  /** Connection identifier */
  id: number

  /** Bytes received from client */
  bytesIn: number

  /** Bytes sent to client */
  bytesOut: number

  /** Number of complete messages processed */
  messageCount: number

  /** Connection start timestamp */
  connectedAt: number

  /** Duration in milliseconds */
  durationMs: number

  /** Remote client address */
  remoteAddress?: string | undefined

  /** Remote client port */
  remotePort?: number | undefined

  /** Whether the connection is authenticated */
  authenticated: boolean

  /** Authenticated username (if authenticated) */
  authenticatedUser?: string | undefined
}

/**
 * TCP server configuration options
 */
export interface TcpServerOptions {
  /** Port to listen on (default: 9092) */
  port?: number

  /** Host to bind to (default: '127.0.0.1') */
  host?: string

  /** Enable debug logging */
  debug?: boolean

  /** Enable verbose wire protocol logging */
  verbose?: boolean

  /** Connection idle timeout in ms (default: 30000) */
  idleTimeout?: number

  /** Maximum concurrent connections (default: 1000) */
  maxConnections?: number

  /** TLS/SSL configuration */
  tls?: TlsOptions

  /** Backpressure handling configuration */
  backpressure?: BackpressureConfig

  /** Buffer pool configuration */
  bufferPool?: BufferPoolConfig

  /** Graceful shutdown configuration */
  shutdown?: ShutdownConfig

  /** Message handler callback */
  onMessage?: MessageHandler
}

/**
 * Message handler function type
 * Called when a complete Kafka protocol message is received
 */
export type MessageHandler = (
  message: Uint8Array,
  connectionId: number,
  respond: (response: Uint8Array) => Promise<boolean>
) => Promise<void>

/**
 * Buffer pool statistics
 */
export interface BufferPoolStats {
  /** Number of buffers currently in pool */
  available: number

  /** Total buffers created */
  totalCreated: number

  /** Number of times a buffer was acquired */
  acquireCount: number

  /** Number of times a buffer was released back */
  releaseCount: number

  /** Current total memory allocated */
  totalMemory: number
}

/**
 * TCP server interface
 */
export interface TcpServer {
  /** Start the server */
  start(): Promise<void>

  /** Stop the server gracefully */
  stop(): Promise<void>

  /** Get the server address */
  address(): { port: number; host: string } | null

  /** Check if TLS is enabled */
  isTlsEnabled(): boolean

  /** Get buffer pool stats */
  getBufferPoolStats(): BufferPoolStats | null

  /** Get connection count */
  getConnectionCount(): number

  /** Get statistics for all active connections */
  getConnectionStats(): ConnectionStats[]

  /** Get statistics for a specific connection */
  getConnectionStatsById(connectionId: number): ConnectionStats | null
}

// ============================================================================
// Buffer Pool Implementation
// ============================================================================

/**
 * Pooled buffer for efficient memory reuse
 */
interface PooledBuffer {
  buffer: Uint8Array
  size: number
  inUse: boolean
}

/**
 * Buffer pool for efficient memory allocation
 * Reduces GC pressure by reusing buffers across connections
 */
class BufferPool {
  private readonly pool: PooledBuffer[] = []
  private readonly initialSize: number
  private readonly maxSize: number
  private readonly poolSize: number
  private stats: BufferPoolStats = {
    available: 0,
    totalCreated: 0,
    acquireCount: 0,
    releaseCount: 0,
    totalMemory: 0,
  }

  constructor(config: BufferPoolConfig = {}) {
    this.initialSize = config.initialSize ?? 4096 // 4KB
    this.maxSize = config.maxSize ?? 1048576 // 1MB
    this.poolSize = config.poolSize ?? 10

    // Pre-allocate buffers
    this.preallocate()
  }

  private preallocate(): void {
    for (let i = 0; i < this.poolSize; i++) {
      const buffer = new Uint8Array(this.initialSize)
      this.pool.push({
        buffer,
        size: this.initialSize,
        inUse: false,
      })
      this.stats.totalCreated++
      this.stats.totalMemory += this.initialSize
    }
    this.stats.available = this.pool.length
  }

  /**
   * Acquire a buffer from the pool
   */
  acquire(minSize: number = 0): Uint8Array {
    this.stats.acquireCount++

    // Find a suitable buffer in the pool
    for (const pooled of this.pool) {
      if (!pooled.inUse && pooled.size >= minSize) {
        pooled.inUse = true
        this.stats.available--
        return pooled.buffer
      }
    }

    // No suitable buffer available, create a new one
    const size = Math.max(this.initialSize, minSize)
    if (size <= this.maxSize) {
      const buffer = new Uint8Array(size)
      const pooled: PooledBuffer = {
        buffer,
        size,
        inUse: true,
      }
      this.pool.push(pooled)
      this.stats.totalCreated++
      this.stats.totalMemory += size
      return buffer
    }

    // Requested size exceeds max, allocate without pooling
    return new Uint8Array(size)
  }

  /**
   * Release a buffer back to the pool
   */
  release(buffer: Uint8Array): void {
    this.stats.releaseCount++

    for (const pooled of this.pool) {
      if (pooled.buffer === buffer) {
        pooled.inUse = false
        this.stats.available++
        // Clear buffer for security
        buffer.fill(0)
        return
      }
    }
    // Buffer not from pool, let GC handle it
  }

  /**
   * Get pool statistics
   */
  getStats(): BufferPoolStats {
    return { ...this.stats }
  }

  /**
   * Clear the pool
   */
  clear(): void {
    this.pool.length = 0
    this.stats = {
      available: 0,
      totalCreated: 0,
      acquireCount: 0,
      releaseCount: 0,
      totalMemory: 0,
    }
  }
}

// ============================================================================
// Socket State Manager
// ============================================================================

/**
 * Manages state for a single socket connection
 * Handles buffering, backpressure, and Kafka message framing
 *
 * Kafka Wire Protocol uses a 4-byte big-endian length prefix:
 * - Bytes 0-3: Message length (excluding these 4 bytes)
 * - Bytes 4+: Message payload
 */
export class SocketStateManager {
  readonly connectionId: number
  private buffer: Uint8Array
  private bufferOffset: number = 0
  private isPaused: boolean = false
  private pendingWrites: number = 0

  // Connection statistics
  private _bytesIn: number = 0
  private _bytesOut: number = 0
  private _messageCount: number = 0
  private readonly _connectedAt: number

  // Authentication state for SASL
  private _authState: AuthenticationState

  private readonly socket: Socket | TLSSocket
  private readonly bufferPool: BufferPool
  private readonly backpressureConfig: Required<BackpressureConfig>
  private readonly debug: boolean

  constructor(
    connectionId: number,
    socket: Socket | TLSSocket,
    bufferPool: BufferPool,
    backpressureConfig: BackpressureConfig = {},
    debug: boolean = false
  ) {
    this.connectionId = connectionId
    this.socket = socket
    this.bufferPool = bufferPool
    this.debug = debug
    this._connectedAt = Date.now()
    this.backpressureConfig = {
      highWaterMark: backpressureConfig.highWaterMark ?? 16384, // 16KB
      lowWaterMark: backpressureConfig.lowWaterMark ?? 8192, // 8KB
      drainTimeout: backpressureConfig.drainTimeout ?? 30000,
    }

    // Initialize buffer from pool
    this.buffer = bufferPool.acquire(4096)

    // Initialize authentication state
    this._authState = createAuthenticationState()
  }

  /**
   * Get the authentication state for this connection
   */
  get authState(): AuthenticationState {
    return this._authState
  }

  /**
   * Check if the connection is authenticated
   */
  isAuthenticated(): boolean {
    return this._authState.authenticated
  }

  /**
   * Get the authenticated username (if authenticated)
   */
  getAuthenticatedUser(): string | undefined {
    return this._authState.username
  }

  /**
   * Get connection statistics
   */
  getStats(): ConnectionStats {
    return {
      id: this.connectionId,
      bytesIn: this._bytesIn,
      bytesOut: this._bytesOut,
      messageCount: this._messageCount,
      connectedAt: this._connectedAt,
      durationMs: Date.now() - this._connectedAt,
      remoteAddress: this.socket.remoteAddress,
      remotePort: this.socket.remotePort,
      authenticated: this._authState.authenticated,
      authenticatedUser: this._authState.username,
    }
  }

  /**
   * Append incoming data to the buffer with backpressure handling
   */
  appendData(data: Buffer): void {
    this._bytesIn += data.length
    const requiredSize = this.bufferOffset + data.length

    // Grow buffer if needed
    if (requiredSize > this.buffer.length) {
      const newSize = Math.max(this.buffer.length * 2, requiredSize)
      const newBuffer = this.bufferPool.acquire(newSize)
      newBuffer.set(this.buffer.subarray(0, this.bufferOffset))
      this.bufferPool.release(this.buffer)
      this.buffer = newBuffer
    }

    // Copy data to buffer
    this.buffer.set(new Uint8Array(data), this.bufferOffset)
    this.bufferOffset += data.length

    // Check backpressure
    this.checkBackpressure()
  }

  /**
   * Check and apply backpressure if needed
   */
  private checkBackpressure(): void {
    if (this.bufferOffset >= this.backpressureConfig.highWaterMark && !this.isPaused) {
      this.isPaused = true
      this.socket.pause()
      if (this.debug) {
        console.log(`[${this.connectionId}] Backpressure: paused reading (buffer: ${this.bufferOffset} bytes)`)
      }
    }
  }

  /**
   * Resume reading if buffer is below low water mark
   */
  private checkResume(): void {
    if (this.bufferOffset <= this.backpressureConfig.lowWaterMark && this.isPaused) {
      this.isPaused = false
      this.socket.resume()
      if (this.debug) {
        console.log(`[${this.connectionId}] Backpressure: resumed reading (buffer: ${this.bufferOffset} bytes)`)
      }
    }
  }

  /**
   * Check if a complete Kafka message is available
   *
   * Kafka wire protocol uses a 4-byte big-endian length prefix
   * that specifies the length of the message AFTER the length field
   */
  hasCompleteMessage(): boolean {
    // Need at least 4 bytes for the length prefix
    if (this.bufferOffset < 4) {
      return false
    }

    // Read 4-byte big-endian length
    const view = new DataView(this.buffer.buffer, this.buffer.byteOffset)
    const messageLength = view.getInt32(0, false) // false = big-endian

    // Total message size = 4 bytes length + payload length
    const totalSize = 4 + messageLength

    return this.bufferOffset >= totalSize
  }

  /**
   * Extract a complete Kafka message from the buffer
   *
   * Returns the full message including the 4-byte length prefix
   */
  extractMessage(): Uint8Array | null {
    // Need at least 4 bytes for the length prefix
    if (this.bufferOffset < 4) {
      return null
    }

    // Read 4-byte big-endian length
    const view = new DataView(this.buffer.buffer, this.buffer.byteOffset)
    const messageLength = view.getInt32(0, false) // false = big-endian

    // Validate message length
    if (messageLength < 0) {
      if (this.debug) {
        console.error(`[${this.connectionId}] Invalid message length: ${messageLength}`)
      }
      return null
    }

    // Total message size = 4 bytes length + payload length
    const totalSize = 4 + messageLength

    if (this.bufferOffset < totalSize) {
      return null
    }

    // Extract the complete message (including length prefix)
    const message = this.buffer.slice(0, totalSize)

    // Shift remaining data to the front
    if (this.bufferOffset > totalSize) {
      this.buffer.copyWithin(0, totalSize, this.bufferOffset)
    }
    this.bufferOffset -= totalSize

    // Increment message count
    this._messageCount++

    // Check if we can resume reading
    this.checkResume()

    return message
  }

  /**
   * Get current buffer content
   */
  getBuffer(): Uint8Array {
    return this.buffer.subarray(0, this.bufferOffset)
  }

  /**
   * Get current buffer offset (amount of data in buffer)
   */
  getBufferOffset(): number {
    return this.bufferOffset
  }

  /**
   * Write data with backpressure awareness
   */
  async write(data: Uint8Array): Promise<boolean> {
    if (!this.socket.writable) {
      return false
    }

    this.pendingWrites++
    this._bytesOut += data.length

    return new Promise((resolve) => {
      const canContinue = this.socket.write(Buffer.from(data), (err) => {
        this.pendingWrites--
        if (err) {
          if (this.debug) {
            console.error(`[${this.connectionId}] Write error:`, err)
          }
          resolve(false)
        } else {
          resolve(true)
        }
      })

      // If socket buffer is full, wait for drain
      if (!canContinue) {
        this.socket.once('drain', () => {
          if (this.debug) {
            console.log(`[${this.connectionId}] Socket drained`)
          }
        })
      }
    })
  }

  /**
   * Wait for all pending writes to complete
   */
  async drain(): Promise<void> {
    const startTime = Date.now()
    while (this.pendingWrites > 0) {
      if (Date.now() - startTime > this.backpressureConfig.drainTimeout) {
        throw new Error(`Drain timeout after ${this.backpressureConfig.drainTimeout}ms`)
      }
      await new Promise((resolve) => setTimeout(resolve, 10))
    }
  }

  /**
   * Check if there are pending writes
   */
  hasPendingWrites(): boolean {
    return this.pendingWrites > 0
  }

  /**
   * Check if reading is paused due to backpressure
   */
  isReadPaused(): boolean {
    return this.isPaused
  }

  /**
   * Clean up resources
   */
  cleanup(): void {
    this.bufferPool.release(this.buffer)
    this.buffer = new Uint8Array(0)
    this.bufferOffset = 0
  }
}

// ============================================================================
// Server Factory
// ============================================================================

/**
 * Create a Kafka wire protocol TCP server
 * Supports TLS, backpressure handling, buffer pooling, and graceful shutdown
 */
export function createServer(options: TcpServerOptions = {}): TcpServer {
  const port = options.port ?? 9092
  const host = options.host ?? '127.0.0.1'
  const debug = options.debug ?? false
  const verbose = options.verbose ?? false
  const idleTimeout = options.idleTimeout ?? 30000
  const maxConnections = options.maxConnections ?? 1000

  // Create wire protocol logger
  const wireLogger = createWireProtocolLogger({ verbose: verbose || debug })

  let server: Server | TLSServer | null = null
  let bufferPool: BufferPool | null = null
  let isShuttingDown = false
  let connectionIdCounter = 0

  const socketStateManagers = new Map<number, SocketStateManager>()
  const connectionSockets = new Map<number, Socket | TLSSocket>()
  const connectionTimeouts = new Map<number, ReturnType<typeof setTimeout>>()
  // Track request timers for duration logging
  const requestTimers = new Map<string, RequestTimer>()

  // Configuration
  const tlsConfig = options.tls
  const backpressureConfig = options.backpressure ?? {}
  const bufferPoolConfig = options.bufferPool ?? {}
  const shutdownConfig: Required<ShutdownConfig> = {
    drainTimeout: options.shutdown?.drainTimeout ?? 30000,
    notifyClients: options.shutdown?.notifyClients ?? true,
    forceClose: options.shutdown?.forceClose ?? true,
  }

  const messageHandler = options.onMessage

  /**
   * Reset idle timeout for a connection
   */
  function resetIdleTimeout(connectionId: number): void {
    const existingTimeout = connectionTimeouts.get(connectionId)
    if (existingTimeout) {
      clearTimeout(existingTimeout)
    }

    const timeout = setTimeout(() => {
      const stateManager = socketStateManagers.get(connectionId)
      wireLogger.logConnection({
        connectionId,
        connectionEvent: 'timeout',
        connectionDurationMs: stateManager?.getStats().durationMs ?? idleTimeout,
      })
      closeConnection(connectionId, 'idle timeout')
    }, idleTimeout)

    connectionTimeouts.set(connectionId, timeout)
  }

  /**
   * Clear idle timeout for a connection
   */
  function clearIdleTimeout(connectionId: number): void {
    const timeout = connectionTimeouts.get(connectionId)
    if (timeout) {
      clearTimeout(timeout)
      connectionTimeouts.delete(connectionId)
    }
  }

  /**
   * Close a connection and clean up resources
   */
  function closeConnection(connectionId: number, reason: string): void {
    const socket = connectionSockets.get(connectionId)
    const stateManager = socketStateManagers.get(connectionId)

    if (debug) {
      console.log(`[${connectionId}] Closing connection: ${reason}`)
    }

    // Clear timeout
    clearIdleTimeout(connectionId)

    // Clean up request timers for this connection
    for (const key of requestTimers.keys()) {
      if (key.startsWith(`${connectionId}:`)) {
        requestTimers.delete(key)
      }
    }

    // Clean up state manager
    if (stateManager) {
      stateManager.cleanup()
      socketStateManagers.delete(connectionId)
    }

    // Close socket
    if (socket) {
      socket.destroy()
      connectionSockets.delete(connectionId)
    }
  }

  /**
   * Handle a new socket connection
   */
  function handleConnection(socket: Socket | TLSSocket): void {
    // Reject connections during shutdown
    if (isShuttingDown) {
      socket.end()
      return
    }

    // Check connection limit
    if (connectionSockets.size >= maxConnections) {
      if (debug) {
        console.warn(`[Server] Rejecting connection - max connections (${maxConnections}) reached`)
      }
      socket.end()
      return
    }

    const connectionId = ++connectionIdCounter

    // Create socket state manager for this connection
    if (!bufferPool) {
      throw new Error('Buffer pool not initialized')
    }
    const stateManager = new SocketStateManager(
      connectionId,
      socket,
      bufferPool,
      backpressureConfig,
      debug
    )

    socketStateManagers.set(connectionId, stateManager)
    connectionSockets.set(connectionId, socket)

    // Set initial idle timeout
    resetIdleTimeout(connectionId)

    // Log connection event
    wireLogger.logConnection({
      connectionId,
      remoteAddress: socket.remoteAddress,
      remotePort: socket.remotePort,
      connectionEvent: 'connect',
    })

    if (debug) {
      const protocol = tlsConfig?.enabled ? 'TLS' : 'TCP'
      console.log(`[${connectionId}] ${protocol} client connected from ${socket.remoteAddress}:${socket.remotePort}`)
    }

    socket.on('data', (data) => {
      // Reset idle timeout on activity
      resetIdleTimeout(connectionId)

      // Append data using state manager (handles backpressure)
      stateManager.appendData(data)

      // Process complete messages
      processMessages(stateManager).catch((error) => {
        wireLogger.logError({
          connectionId,
          error: `Error processing messages: ${error instanceof Error ? error.message : String(error)}`,
        })
        closeConnection(connectionId, `error: ${error instanceof Error ? error.message : String(error)}`)
      })
    })

    socket.on('error', (error) => {
      wireLogger.logConnection({
        connectionId,
        connectionEvent: 'error',
        error: error.message,
        connectionDurationMs: stateManager.getStats().durationMs,
      })
      closeConnection(connectionId, `socket error: ${error.message}`)
    })

    socket.on('close', () => {
      const stats = stateManager.getStats()
      wireLogger.logConnection({
        connectionId,
        connectionEvent: 'disconnect',
        connectionDurationMs: stats.durationMs,
        totalMessages: stats.messageCount,
        totalBytesIn: stats.bytesIn,
        totalBytesOut: stats.bytesOut,
      })
      closeConnection(connectionId, 'client disconnected')
    })

    socket.on('end', () => {
      if (debug) {
        console.log(`[${connectionId}] Client initiated graceful close`)
      }
      // Client initiated graceful close
      closeConnection(connectionId, 'client ended')
    })
  }

  /**
   * Parse Kafka request header from message buffer
   * Returns apiKey, apiVersion, correlationId, clientId
   */
  function parseKafkaHeader(buffer: Uint8Array): {
    apiKey: number
    apiVersion: number
    correlationId: number
    clientId?: string | undefined
  } | null {
    // Message format: length(4) + apiKey(2) + apiVersion(2) + correlationId(4) + clientId(2+len)
    if (buffer.length < 12) return null

    const view = new DataView(buffer.buffer, buffer.byteOffset)
    const apiKey = view.getInt16(4, false)
    const apiVersion = view.getInt16(6, false)
    const correlationId = view.getInt32(8, false)

    // Parse client ID (nullable string)
    let clientId: string | undefined
    if (buffer.length > 14) {
      const clientIdLen = view.getInt16(12, false)
      if (clientIdLen > 0 && buffer.length >= 14 + clientIdLen) {
        const decoder = new TextDecoder()
        clientId = decoder.decode(buffer.slice(14, 14 + clientIdLen))
      }
    }

    return { apiKey, apiVersion, correlationId, clientId }
  }

  /**
   * Process all complete messages in the state manager's buffer
   */
  async function processMessages(stateManager: SocketStateManager): Promise<void> {
    while (stateManager.hasCompleteMessage()) {
      const messageBuffer = stateManager.extractMessage()
      if (!messageBuffer) break

      // Parse Kafka header for logging
      const header = parseKafkaHeader(messageBuffer)
      const connectionId = stateManager.connectionId

      // Start request timer
      const timerKey = header
        ? `${connectionId}:${header.correlationId}`
        : `${connectionId}:${Date.now()}`
      const timer = createRequestTimer()
      requestTimers.set(timerKey, timer)

      // Log request
      if (header) {
        wireLogger.logRequest({
          connectionId,
          correlationId: header.correlationId,
          apiKey: header.apiKey,
          apiVersion: header.apiVersion,
          clientId: header.clientId,
          bytes: messageBuffer.length,
        })
      }

      try {
        if (messageHandler) {
          await messageHandler(
            messageBuffer,
            connectionId,
            async (response) => {
              // Log response with duration
              const durationMs = timer.elapsed()
              if (header) {
                wireLogger.logResponse({
                  connectionId,
                  correlationId: header.correlationId,
                  apiKey: header.apiKey,
                  durationMs,
                  bytes: response.length,
                })
              }
              requestTimers.delete(timerKey)
              return stateManager.write(response)
            }
          )
        } else if (debug) {
          // No handler - just log
          console.log(`[${connectionId}] Received message: ${messageBuffer.length} bytes`)
        }
      } catch (error) {
        const durationMs = timer.elapsed()
        const errorMessage = error instanceof Error ? error.message : String(error)
        wireLogger.logError({
          connectionId,
          correlationId: header?.correlationId,
          apiKey: header?.apiKey,
          error: errorMessage,
        })
        if (header) {
          wireLogger.logResponse({
            connectionId,
            correlationId: header.correlationId,
            apiKey: header.apiKey,
            durationMs,
            error: errorMessage,
          })
        }
        requestTimers.delete(timerKey)
        throw error
      }
    }
  }

  /**
   * Graceful shutdown with connection draining
   */
  async function gracefulShutdown(): Promise<void> {
    if (debug) {
      console.log('[Server] Starting graceful shutdown...')
    }

    isShuttingDown = true

    // Stop accepting new connections
    if (server) {
      server.close()
    }

    // Wait for existing connections to drain
    const drainPromises: Promise<void>[] = []
    const startTime = Date.now()

    for (const [id, stateManager] of socketStateManagers) {
      drainPromises.push(
        (async () => {
          try {
            await stateManager.drain()
          } catch (error) {
            if (debug) {
              console.warn(`[${id}] Drain failed:`, error)
            }
          }
        })()
      )
    }

    // Wait for drain with timeout
    await Promise.race([
      Promise.all(drainPromises),
      new Promise<void>((resolve) => setTimeout(resolve, shutdownConfig.drainTimeout)),
    ])

    if (debug) {
      const elapsed = Date.now() - startTime
      console.log(`[Server] Drain completed in ${elapsed}ms`)
    }

    // Clear all timeouts
    for (const [id] of connectionTimeouts) {
      clearIdleTimeout(id)
    }

    // Force close remaining connections if configured
    if (shutdownConfig.forceClose) {
      for (const [id] of connectionSockets) {
        closeConnection(id, 'server shutdown')
      }
    }

    // Clean up buffer pool
    if (bufferPool) {
      bufferPool.clear()
      bufferPool = null
    }

    // Clear maps
    socketStateManagers.clear()
    connectionSockets.clear()
    connectionTimeouts.clear()

    // Final server close
    if (server) {
      const serverToClose = server
      await new Promise<void>((resolve) => {
        serverToClose.close(() => {
          server = null
          resolve()
        })
      })
    }

    if (debug) {
      console.log('[Server] Shutdown complete')
    }
  }

  return {
    async start(): Promise<void> {
      // Initialize buffer pool
      bufferPool = new BufferPool(bufferPoolConfig)

      // Create server (TLS or plain TCP)
      if (tlsConfig?.enabled) {
        const tls = await import('node:tls')

        // Build TLS options
        const tlsOptions: SecureContextOptions & { requestCert?: boolean; rejectUnauthorized?: boolean } = {}

        if (tlsConfig.cert) {
          // Check if it's a path or content
          if (tlsConfig.cert.includes('-----BEGIN')) {
            tlsOptions.cert = tlsConfig.cert
          } else {
            const fs = await import('node:fs')
            tlsOptions.cert = fs.readFileSync(tlsConfig.cert)
          }
        }

        if (tlsConfig.key) {
          if (tlsConfig.key.includes('-----BEGIN')) {
            tlsOptions.key = tlsConfig.key
          } else {
            const fs = await import('node:fs')
            tlsOptions.key = fs.readFileSync(tlsConfig.key)
          }
        }

        if (tlsConfig.ca) {
          if (tlsConfig.ca.includes('-----BEGIN')) {
            tlsOptions.ca = tlsConfig.ca
          } else {
            const fs = await import('node:fs')
            tlsOptions.ca = fs.readFileSync(tlsConfig.ca)
          }
        }

        if (tlsConfig.passphrase) {
          tlsOptions.passphrase = tlsConfig.passphrase
        }

        if (tlsConfig.requestCert !== undefined) {
          tlsOptions.requestCert = tlsConfig.requestCert
        }

        if (tlsConfig.rejectUnauthorized !== undefined) {
          tlsOptions.rejectUnauthorized = tlsConfig.rejectUnauthorized
        }

        return new Promise((resolve, reject) => {
          server = tls.createServer(tlsOptions, handleConnection as (socket: TLSSocket) => void)

          server.on('error', reject)
          server.on('tlsClientError', (error) => {
            if (debug) {
              console.error('[Server] TLS client error:', error)
            }
          })

          server.listen(port, host, () => {
            if (debug) {
              console.log(`KafkaLake TLS server listening on ${host}:${port}`)
              console.log(`Max connections: ${maxConnections}, Idle timeout: ${idleTimeout}ms`)
            }
            resolve()
          })
        })
      } else {
        // Plain TCP server
        const net = await import('node:net')

        return new Promise((resolve, reject) => {
          server = net.createServer(handleConnection as (socket: Socket) => void)

          server.on('error', reject)

          server.listen(port, host, () => {
            if (debug) {
              console.log(`KafkaLake server listening on ${host}:${port}`)
              console.log(`Max connections: ${maxConnections}, Idle timeout: ${idleTimeout}ms`)
            }
            resolve()
          })
        })
      }
    },

    async stop(): Promise<void> {
      await gracefulShutdown()
    },

    address(): { port: number; host: string } | null {
      if (server) {
        const addr = server.address()
        if (addr && typeof addr === 'object') {
          return { port: addr.port, host: addr.address }
        }
      }
      return null
    },

    isTlsEnabled(): boolean {
      return tlsConfig?.enabled ?? false
    },

    getBufferPoolStats(): BufferPoolStats | null {
      return bufferPool?.getStats() ?? null
    },

    getConnectionCount(): number {
      return connectionSockets.size
    },

    getConnectionStats(): ConnectionStats[] {
      const stats: ConnectionStats[] = []
      for (const stateManager of socketStateManagers.values()) {
        stats.push(stateManager.getStats())
      }
      return stats
    },

    getConnectionStatsById(connectionId: number): ConnectionStats | null {
      const stateManager = socketStateManagers.get(connectionId)
      return stateManager?.getStats() ?? null
    },
  }
}

// ============================================================================
// CLI Entry Point
// ============================================================================

/** Default timeout for graceful shutdown in milliseconds */
const DEFAULT_SHUTDOWN_TIMEOUT = 30000

/**
 * Start the server from command line
 */
export async function main(): Promise<void> {
  const port = parseInt(process.env.KAFKALAKE_PORT || '9092', 10)
  const host = process.env.KAFKALAKE_HOST || '127.0.0.1'
  const debug = process.env.KAFKALAKE_DEBUG === 'true'
  const shutdownTimeout = parseInt(process.env.KAFKALAKE_SHUTDOWN_TIMEOUT || String(DEFAULT_SHUTDOWN_TIMEOUT), 10)

  const server = createServer({
    port,
    host,
    debug,
    shutdown: {
      drainTimeout: shutdownTimeout,
      notifyClients: true,
      forceClose: true,
    },
    onMessage: async (message, connectionId, respond) => {
      // Echo server for testing - just echo back the message
      console.log(`[${connectionId}] Received ${message.length} bytes`)
      await respond(message)
    },
  })

  console.log(`Starting KafkaLake server...`)
  console.log(`  Port: ${port}`)
  console.log(`  Host: ${host}`)

  await server.start()

  console.log(`\nKafkaLake is ready!`)
  console.log(`Listening on ${host}:${port}`)

  // Track if shutdown is already in progress to prevent multiple shutdowns
  let isShuttingDown = false

  /**
   * Perform graceful shutdown with timeout
   */
  async function handleShutdown(signal: string): Promise<void> {
    // Prevent multiple shutdown attempts
    if (isShuttingDown) {
      console.log(`Shutdown already in progress, ignoring ${signal}`)
      return
    }
    isShuttingDown = true

    console.log(`\nReceived ${signal}, initiating graceful shutdown...`)

    // Set up force exit timeout
    const forceExitTimer = setTimeout(() => {
      console.error(`Shutdown timeout (${shutdownTimeout}ms) exceeded, forcing exit...`)
      process.exit(1)
    }, shutdownTimeout)

    // Make sure the timer doesn't prevent the process from exiting naturally
    forceExitTimer.unref()

    try {
      await server.stop()
      clearTimeout(forceExitTimer)
      console.log('Graceful shutdown completed')
      process.exit(0)
    } catch (error) {
      clearTimeout(forceExitTimer)
      console.error('Error during shutdown:', error)
      process.exit(1)
    }
  }

  // Handle graceful shutdown signals
  process.on('SIGINT', () => {
    handleShutdown('SIGINT').catch((error) => {
      console.error('Unhandled error during SIGINT shutdown:', error)
      process.exit(1)
    })
  })

  process.on('SIGTERM', () => {
    handleShutdown('SIGTERM').catch((error) => {
      console.error('Unhandled error during SIGTERM shutdown:', error)
      process.exit(1)
    })
  })
}

// Run if executed directly
if (process.argv[1]?.endsWith('tcp-server.ts') || process.argv[1]?.endsWith('tcp-server.js')) {
  main().catch((error) => {
    console.error('Failed to start server:', error)
    process.exit(1)
  })
}
