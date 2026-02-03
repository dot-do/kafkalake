/**
 * Connection Pool for KafkaLake Backend
 *
 * Provides rate limiting and request queuing for HTTP connections.
 * Node.js fetch already handles connection reuse via keep-alive,
 * so this module focuses on:
 * - Limiting concurrent requests to maxConnections
 * - Queuing requests when pool is exhausted
 * - Tracking statistics for monitoring
 * - Cleaning up idle connections after timeout
 *
 * @module wire-protocol/connection-pool
 */

import { CircuitBreaker, type CircuitBreakerConfig } from '../utils/retry.js'

/**
 * Configuration options for the connection pool
 */
export interface ConnectionPoolOptions {
  /** Maximum number of concurrent connections (default: 10) */
  maxConnections?: number
  /** Connection idle timeout in milliseconds (default: 30000) */
  idleTimeoutMs?: number
  /** Request timeout in milliseconds (default: 30000) */
  requestTimeoutMs?: number
  /** Optional circuit breaker configuration */
  circuitBreakerConfig?: Partial<CircuitBreakerConfig>
}

/**
 * Represents a pooled connection slot
 */
export interface PooledConnection {
  /** Unique connection identifier */
  id: string
  /** Whether the connection is currently in use */
  inUse: boolean
  /** Timestamp when the connection was last used */
  lastUsedAt: number
  /** Number of requests served by this connection */
  requestCount: number
}

/**
 * Statistics about the connection pool
 */
export interface ConnectionPoolStats {
  /** Number of connections currently in use */
  activeConnections: number
  /** Number of connections available for reuse */
  idleConnections: number
  /** Total number of connection slots */
  totalConnections: number
  /** Total number of requests served */
  requestsServed: number
  /** Number of requests currently queued */
  queuedRequests: number
  /** Circuit breaker state */
  circuitBreakerState: 'closed' | 'open' | 'half-open'
}

/**
 * Default connection pool configuration
 */
const DEFAULT_OPTIONS: Required<Omit<ConnectionPoolOptions, 'circuitBreakerConfig'>> = {
  maxConnections: 10,
  idleTimeoutMs: 30000,
  requestTimeoutMs: 30000,
}

/**
 * Queued request waiting for a connection slot
 */
interface QueuedRequest {
  resolve: (slot: number) => void
  reject: (error: Error) => void
  timeoutId: ReturnType<typeof setTimeout>
}

/**
 * Connection Pool for managing HTTP connections to a KafkaLake backend
 *
 * This pool limits concurrent requests and queues excess requests until
 * a slot becomes available. It integrates with the circuit breaker for
 * failure protection.
 *
 * @example
 * ```typescript
 * const pool = new ConnectionPool('https://kafkalake.example.com', {
 *   maxConnections: 20,
 *   idleTimeoutMs: 60000,
 *   requestTimeoutMs: 30000,
 * })
 *
 * // Execute requests through the pool
 * const response = await pool.fetch('/topics/my-topic/0/produce', {
 *   method: 'POST',
 *   headers: { 'Content-Type': 'application/json' },
 *   body: JSON.stringify({ messages: [...] }),
 * })
 *
 * // Check pool statistics
 * const stats = pool.getStats()
 * console.log(`Active: ${stats.activeConnections}, Queued: ${stats.queuedRequests}`)
 *
 * // Clean up when done
 * pool.close()
 * ```
 */
export class ConnectionPool {
  private readonly baseUrl: string
  private readonly options: Required<Omit<ConnectionPoolOptions, 'circuitBreakerConfig'>>
  private readonly circuitBreaker: CircuitBreaker
  private readonly connections: Map<number, PooledConnection>
  private readonly requestQueue: QueuedRequest[]
  private totalRequestsServed: number
  private nextConnectionId: number
  private cleanupTimerId: ReturnType<typeof setInterval> | null
  private closed: boolean

  /**
   * Create a new connection pool
   *
   * @param baseUrl - Base URL for the KafkaLake backend
   * @param options - Pool configuration options
   */
  constructor(baseUrl: string, options?: ConnectionPoolOptions) {
    this.baseUrl = baseUrl.replace(/\/$/, '') // Remove trailing slash
    this.options = { ...DEFAULT_OPTIONS, ...options }
    this.circuitBreaker = new CircuitBreaker(options?.circuitBreakerConfig)
    this.connections = new Map()
    this.requestQueue = []
    this.totalRequestsServed = 0
    this.nextConnectionId = 0
    this.cleanupTimerId = null
    this.closed = false

    // Start periodic cleanup of idle connections
    this.startIdleCleanup()
  }

  /**
   * Execute a fetch request using a pooled connection
   *
   * Acquires a connection slot, executes the request, and releases the slot.
   * If no slots are available, the request is queued until one becomes free.
   *
   * @param path - Request path (appended to base URL)
   * @param init - Fetch request options
   * @returns Response from the server
   * @throws Error if pool is closed, circuit breaker is open, or request times out
   */
  async fetch(path: string, init?: RequestInit): Promise<Response> {
    if (this.closed) {
      throw new Error('Connection pool is closed')
    }

    // Check circuit breaker before acquiring a slot
    this.circuitBreaker.canProceed()

    // Acquire a connection slot
    const slot = await this.acquireSlot()

    try {
      // Execute the request with timeout
      const url = `${this.baseUrl}${path}`
      const response = await this.executeWithTimeout(url, init)

      // Record success with circuit breaker
      this.circuitBreaker.recordSuccess()
      this.totalRequestsServed++

      // Update connection statistics
      const connection = this.connections.get(slot)
      if (connection) {
        connection.requestCount++
        connection.lastUsedAt = Date.now()
      }

      return response
    } catch (error) {
      // Record failure with circuit breaker for network/timeout errors
      if (this.isRetryableError(error)) {
        this.circuitBreaker.recordFailure()
      }
      throw error
    } finally {
      // Release the connection slot
      this.releaseSlot(slot)
    }
  }

  /**
   * Get current pool statistics
   *
   * @returns Current statistics about the pool
   */
  getStats(): ConnectionPoolStats {
    let activeConnections = 0
    let idleConnections = 0

    for (const connection of this.connections.values()) {
      if (connection.inUse) {
        activeConnections++
      } else {
        idleConnections++
      }
    }

    return {
      activeConnections,
      idleConnections,
      totalConnections: this.connections.size,
      requestsServed: this.totalRequestsServed,
      queuedRequests: this.requestQueue.length,
      circuitBreakerState: this.circuitBreaker.getState(),
    }
  }

  /**
   * Close the connection pool
   *
   * Stops accepting new requests and cleans up resources.
   * Queued requests will be rejected.
   */
  close(): void {
    if (this.closed) {
      return
    }

    this.closed = true

    // Stop idle cleanup
    if (this.cleanupTimerId !== null) {
      clearInterval(this.cleanupTimerId)
      this.cleanupTimerId = null
    }

    // Reject all queued requests
    const queueError = new Error('Connection pool closed')
    for (const queued of this.requestQueue) {
      clearTimeout(queued.timeoutId)
      queued.reject(queueError)
    }
    this.requestQueue.length = 0

    // Clear all connections
    this.connections.clear()
  }

  /**
   * Acquire a connection slot
   *
   * If a slot is available, returns immediately.
   * Otherwise, queues the request until a slot becomes free.
   */
  private async acquireSlot(): Promise<number> {
    // Try to find an idle connection
    for (const [slot, connection] of this.connections) {
      if (!connection.inUse) {
        connection.inUse = true
        return slot
      }
    }

    // Create a new connection if under limit
    if (this.connections.size < this.options.maxConnections) {
      const slot = this.nextConnectionId++
      const connection: PooledConnection = {
        id: `conn-${slot}`,
        inUse: true,
        lastUsedAt: Date.now(),
        requestCount: 0,
      }
      this.connections.set(slot, connection)
      return slot
    }

    // Queue the request and wait for a slot
    return new Promise<number>((resolve, reject) => {
      const timeoutId = setTimeout(() => {
        // Remove from queue
        const index = this.requestQueue.findIndex((q) => q.resolve === resolve)
        if (index !== -1) {
          this.requestQueue.splice(index, 1)
        }
        reject(new Error(`Request queued for too long (${this.options.requestTimeoutMs}ms)`))
      }, this.options.requestTimeoutMs)

      this.requestQueue.push({ resolve, reject, timeoutId })
    })
  }

  /**
   * Release a connection slot
   *
   * Marks the slot as available and processes queued requests.
   */
  private releaseSlot(slot: number): void {
    const connection = this.connections.get(slot)
    if (!connection) {
      return
    }

    // Check if there are queued requests
    if (this.requestQueue.length > 0) {
      const queued = this.requestQueue.shift()!
      clearTimeout(queued.timeoutId)
      // Keep connection in use and give it to the queued request
      queued.resolve(slot)
      return
    }

    // Mark connection as idle
    connection.inUse = false
    connection.lastUsedAt = Date.now()
  }

  /**
   * Execute a fetch request with timeout
   */
  private async executeWithTimeout(url: string, init?: RequestInit): Promise<Response> {
    const controller = new AbortController()
    const timeoutId = setTimeout(() => controller.abort(), this.options.requestTimeoutMs)

    try {
      const response = await fetch(url, {
        ...init,
        signal: controller.signal,
      })
      return response
    } catch (error) {
      if (error instanceof Error && error.name === 'AbortError') {
        throw new Error(`Request timed out after ${this.options.requestTimeoutMs}ms`)
      }
      throw error
    } finally {
      clearTimeout(timeoutId)
    }
  }

  /**
   * Check if an error is retryable (should affect circuit breaker)
   */
  private isRetryableError(error: unknown): boolean {
    if (!(error instanceof Error)) {
      return false
    }

    const message = error.message.toLowerCase()
    return (
      message.includes('timeout') ||
      message.includes('network') ||
      message.includes('connection') ||
      message.includes('econnrefused') ||
      message.includes('enotfound') ||
      error.name === 'AbortError' ||
      error.name === 'TypeError' // Often indicates network issues in fetch
    )
  }

  /**
   * Start periodic cleanup of idle connections
   */
  private startIdleCleanup(): void {
    // Run cleanup every half the idle timeout
    const cleanupInterval = Math.max(this.options.idleTimeoutMs / 2, 5000)

    this.cleanupTimerId = setInterval(() => {
      this.cleanupIdleConnections()
    }, cleanupInterval)

    // Don't prevent process exit
    if (typeof this.cleanupTimerId === 'object' && 'unref' in this.cleanupTimerId) {
      this.cleanupTimerId.unref()
    }
  }

  /**
   * Clean up idle connections that have exceeded the timeout
   */
  private cleanupIdleConnections(): void {
    const now = Date.now()
    const idleThreshold = now - this.options.idleTimeoutMs

    for (const [slot, connection] of this.connections) {
      // Don't remove connections that are in use
      if (connection.inUse) {
        continue
      }

      // Remove connections that have been idle too long
      if (connection.lastUsedAt < idleThreshold) {
        this.connections.delete(slot)
      }
    }
  }
}

/**
 * Create a new connection pool
 *
 * Factory function for creating connection pools.
 *
 * @param baseUrl - Base URL for the KafkaLake backend
 * @param options - Pool configuration options
 * @returns Configured connection pool instance
 *
 * @example
 * ```typescript
 * const pool = createConnectionPool('https://kafkalake.example.com', {
 *   maxConnections: 20,
 *   requestTimeoutMs: 60000,
 * })
 * ```
 */
export function createConnectionPool(
  baseUrl: string,
  options?: ConnectionPoolOptions
): ConnectionPool {
  return new ConnectionPool(baseUrl, options)
}
