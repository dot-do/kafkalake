/**
 * Tests for Kafka Wire Protocol Connection Pool
 *
 * Tests the connection pooling functionality including:
 * - Pool creation and reuse
 * - Pool exhaustion
 * - Connection lifecycle
 * - Health checks
 * - Pool statistics
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'

// ============================================================================
// Mock HTTP Client Types
// ============================================================================

interface HttpConnection {
  id: number
  endpoint: string
  createdAt: Date
  lastUsedAt: Date
  requestCount: number
  isHealthy: boolean
  inFlight: number
}

interface HttpRequest {
  method: string
  path: string
  headers: Record<string, string>
  body?: unknown
}

interface HttpResponse {
  status: number
  headers: Record<string, string>
  body: unknown
}

// ============================================================================
// Connection Pool Implementation for Testing
// ============================================================================

class ConnectionPool {
  private connections: HttpConnection[] = []
  private available: HttpConnection[] = []
  private waiting: Array<{
    resolve: (conn: HttpConnection) => void
    reject: (error: Error) => void
    timeout: ReturnType<typeof setTimeout>
  }> = []

  private nextId = 1
  private totalCreated = 0
  private totalAcquired = 0
  private totalReleased = 0
  private totalDestroyed = 0

  private readonly endpoint: string
  private readonly minSize: number
  private readonly maxSize: number
  private readonly acquireTimeoutMs: number
  private readonly idleTimeoutMs: number
  private readonly maxRequestsPerConnection: number

  constructor(options: {
    endpoint: string
    minSize?: number
    maxSize?: number
    acquireTimeoutMs?: number
    idleTimeoutMs?: number
    maxRequestsPerConnection?: number
  }) {
    this.endpoint = options.endpoint
    this.minSize = options.minSize ?? 1
    this.maxSize = options.maxSize ?? 10
    this.acquireTimeoutMs = options.acquireTimeoutMs ?? 30000
    this.idleTimeoutMs = options.idleTimeoutMs ?? 60000
    this.maxRequestsPerConnection = options.maxRequestsPerConnection ?? 10000
  }

  /**
   * Initialize pool with minimum connections
   */
  async initialize(): Promise<void> {
    for (let i = 0; i < this.minSize; i++) {
      const conn = this.createConnection()
      this.available.push(conn)
    }
  }

  /**
   * Create a new connection
   */
  private createConnection(): HttpConnection {
    const conn: HttpConnection = {
      id: this.nextId++,
      endpoint: this.endpoint,
      createdAt: new Date(),
      lastUsedAt: new Date(),
      requestCount: 0,
      isHealthy: true,
      inFlight: 0,
    }
    this.connections.push(conn)
    this.totalCreated++
    return conn
  }

  /**
   * Acquire a connection from the pool
   */
  async acquire(): Promise<HttpConnection> {
    // Try to get an available connection
    while (this.available.length > 0) {
      const conn = this.available.pop()!
      if (this.isConnectionUsable(conn)) {
        conn.lastUsedAt = new Date()
        conn.inFlight++
        this.totalAcquired++
        return conn
      }
      // Connection is not usable, destroy it
      this.destroyConnection(conn)
    }

    // Try to create a new connection if under max
    if (this.connections.length < this.maxSize) {
      const conn = this.createConnection()
      conn.inFlight++
      this.totalAcquired++
      return conn
    }

    // Wait for a connection to become available
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        const index = this.waiting.findIndex((w) => w.resolve === resolve)
        if (index !== -1) {
          this.waiting.splice(index, 1)
        }
        reject(new Error('Connection acquire timeout'))
      }, this.acquireTimeoutMs)

      this.waiting.push({ resolve, reject, timeout })
    })
  }

  /**
   * Check if a connection is still usable
   */
  private isConnectionUsable(conn: HttpConnection): boolean {
    if (!conn.isHealthy) return false
    if (conn.requestCount >= this.maxRequestsPerConnection) return false
    return true
  }

  /**
   * Release a connection back to the pool
   */
  release(conn: HttpConnection): void {
    conn.inFlight--
    conn.requestCount++
    conn.lastUsedAt = new Date()
    this.totalReleased++

    // Check if connection should be destroyed
    if (!this.isConnectionUsable(conn)) {
      this.destroyConnection(conn)
      return
    }

    // Check if there are waiting requests
    if (this.waiting.length > 0) {
      const waiter = this.waiting.shift()!
      clearTimeout(waiter.timeout)
      conn.inFlight++
      this.totalAcquired++
      waiter.resolve(conn)
      return
    }

    // Return to available pool
    this.available.push(conn)
  }

  /**
   * Destroy a connection
   */
  private destroyConnection(conn: HttpConnection): void {
    const connIndex = this.connections.indexOf(conn)
    if (connIndex !== -1) {
      this.connections.splice(connIndex, 1)
    }

    const availIndex = this.available.indexOf(conn)
    if (availIndex !== -1) {
      this.available.splice(availIndex, 1)
    }

    this.totalDestroyed++
  }

  /**
   * Mark a connection as unhealthy
   */
  markUnhealthy(conn: HttpConnection): void {
    conn.isHealthy = false
  }

  /**
   * Remove idle connections exceeding minimum size
   */
  evictIdle(): number {
    const now = Date.now()
    let evicted = 0

    // Only evict if we have more than minimum
    while (this.available.length > this.minSize) {
      const conn = this.available[0]!
      const idleTime = now - conn.lastUsedAt.getTime()

      if (idleTime >= this.idleTimeoutMs) {
        this.available.shift()
        this.destroyConnection(conn)
        evicted++
      } else {
        break // Connections are ordered by lastUsedAt
      }
    }

    return evicted
  }

  /**
   * Get pool statistics
   */
  getStats(): {
    size: number
    available: number
    inUse: number
    waiting: number
    totalCreated: number
    totalAcquired: number
    totalReleased: number
    totalDestroyed: number
  } {
    return {
      size: this.connections.length,
      available: this.available.length,
      inUse: this.connections.filter((c) => c.inFlight > 0).length,
      waiting: this.waiting.length,
      totalCreated: this.totalCreated,
      totalAcquired: this.totalAcquired,
      totalReleased: this.totalReleased,
      totalDestroyed: this.totalDestroyed,
    }
  }

  /**
   * Close the pool and all connections
   */
  async close(): Promise<void> {
    // Reject all waiting requests
    for (const waiter of this.waiting) {
      clearTimeout(waiter.timeout)
      waiter.reject(new Error('Pool is closing'))
    }
    this.waiting = []

    // Destroy all connections
    for (const conn of [...this.connections]) {
      this.destroyConnection(conn)
    }
  }

  get size(): number {
    return this.connections.length
  }

  get availableCount(): number {
    return this.available.length
  }

  get waitingCount(): number {
    return this.waiting.length
  }
}

// ============================================================================
// Pool Creation Tests
// ============================================================================

describe('Connection Pool - Creation', () => {
  it('should create pool with default options', () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
    })

    expect(pool.size).toBe(0)
    expect(pool.availableCount).toBe(0)
  })

  it('should create pool with custom options', () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 5,
      maxSize: 20,
      acquireTimeoutMs: 5000,
      idleTimeoutMs: 30000,
      maxRequestsPerConnection: 5000,
    })

    expect(pool.size).toBe(0) // Not initialized yet
  })

  it('should initialize pool with minimum connections', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 3,
    })

    await pool.initialize()

    expect(pool.size).toBe(3)
    expect(pool.availableCount).toBe(3)
  })

  it('should create unique connection IDs', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 0,
      maxSize: 3,
    })

    const conn1 = await pool.acquire()
    const conn2 = await pool.acquire()
    const conn3 = await pool.acquire()

    expect(conn1.id).toBe(1)
    expect(conn2.id).toBe(2)
    expect(conn3.id).toBe(3)

    await pool.close()
  })
})

// ============================================================================
// Connection Acquisition Tests
// ============================================================================

describe('Connection Pool - Acquisition', () => {
  let pool: ConnectionPool

  beforeEach(async () => {
    pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 2,
      maxSize: 5,
      acquireTimeoutMs: 1000,
    })
    await pool.initialize()
  })

  afterEach(async () => {
    await pool.close()
  })

  it('should acquire available connection', async () => {
    const conn = await pool.acquire()

    expect(conn).toBeDefined()
    expect(conn.endpoint).toBe('https://kafkalake.dev')
    expect(pool.availableCount).toBe(1)
  })

  it('should track in-flight requests', async () => {
    const conn = await pool.acquire()

    expect(conn.inFlight).toBe(1)
  })

  it('should reuse released connections', async () => {
    const conn1 = await pool.acquire()
    pool.release(conn1)

    const conn2 = await pool.acquire()

    expect(conn2.id).toBe(conn1.id)
  })

  it('should create new connection when pool is exhausted', async () => {
    const conn1 = await pool.acquire()
    const conn2 = await pool.acquire()
    // Both initial connections in use
    expect(pool.availableCount).toBe(0)

    const conn3 = await pool.acquire()

    expect(conn3).toBeDefined()
    expect(pool.size).toBe(3)
  })

  it('should wait when pool is at max capacity', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 2,
      acquireTimeoutMs: 1000,
    })
    await pool.initialize()

    const conn1 = await pool.acquire()
    const conn2 = await pool.acquire()

    // Start waiting for a connection
    const acquirePromise = pool.acquire()

    // Release one connection after a delay
    setTimeout(() => pool.release(conn1), 100)

    const conn3 = await acquirePromise

    expect(conn3.id).toBe(conn1.id)

    pool.release(conn2)
    pool.release(conn3)
    await pool.close()
  })

  it('should timeout when waiting too long', async () => {
    vi.useFakeTimers()

    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 1,
      acquireTimeoutMs: 100,
    })
    await pool.initialize()

    const conn = await pool.acquire()

    const acquirePromise = pool.acquire()

    // Advance timers past the timeout
    vi.advanceTimersByTime(150)

    await expect(acquirePromise).rejects.toThrow('Connection acquire timeout')

    pool.release(conn)
    await pool.close()

    vi.useRealTimers()
  })

  it('should update lastUsedAt on acquire', async () => {
    // Simply verify the lastUsedAt is recent (within last second)
    const conn = await pool.acquire()

    const now = Date.now()
    expect(conn.lastUsedAt.getTime()).toBeLessThanOrEqual(now)
    expect(conn.lastUsedAt.getTime()).toBeGreaterThan(now - 1000)
  })
})

// ============================================================================
// Connection Release Tests
// ============================================================================

describe('Connection Pool - Release', () => {
  let pool: ConnectionPool

  beforeEach(async () => {
    pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 5,
    })
    await pool.initialize()
  })

  afterEach(async () => {
    await pool.close()
  })

  it('should return connection to available pool', async () => {
    const conn = await pool.acquire()
    expect(pool.availableCount).toBe(0)

    pool.release(conn)

    expect(pool.availableCount).toBe(1)
  })

  it('should decrement in-flight count', async () => {
    const conn = await pool.acquire()
    expect(conn.inFlight).toBe(1)

    pool.release(conn)

    expect(conn.inFlight).toBe(0)
  })

  it('should increment request count', async () => {
    const conn = await pool.acquire()
    expect(conn.requestCount).toBe(0)

    pool.release(conn)

    expect(conn.requestCount).toBe(1)
  })

  it('should update lastUsedAt on release', async () => {
    const conn = await pool.acquire()

    pool.release(conn)

    // Simply verify the lastUsedAt is recent (within last second)
    const now = Date.now()
    expect(conn.lastUsedAt.getTime()).toBeLessThanOrEqual(now)
    expect(conn.lastUsedAt.getTime()).toBeGreaterThan(now - 1000)
  })

  it('should serve waiting requests on release', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 1,
      acquireTimeoutMs: 5000,
    })
    await pool.initialize()

    const conn1 = await pool.acquire()

    const acquirePromise = pool.acquire()

    expect(pool.waitingCount).toBe(1)

    pool.release(conn1)

    const conn2 = await acquirePromise

    expect(pool.waitingCount).toBe(0)
    expect(conn2.id).toBe(conn1.id)

    pool.release(conn2)
    await pool.close()
  })
})

// ============================================================================
// Connection Destruction Tests
// ============================================================================

describe('Connection Pool - Destruction', () => {
  it('should destroy unhealthy connections on release', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 5,
    })
    await pool.initialize()

    const conn = await pool.acquire()
    pool.markUnhealthy(conn)

    const sizeBefore = pool.size
    pool.release(conn)

    expect(pool.size).toBe(sizeBefore - 1)
    expect(pool.availableCount).toBe(0)

    await pool.close()
  })

  it('should destroy connections exceeding max requests', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 0,
      maxSize: 5,
      maxRequestsPerConnection: 2,
    })

    const conn = await pool.acquire()
    pool.release(conn) // requestCount = 1

    const conn2 = await pool.acquire()
    pool.release(conn2) // requestCount = 2

    // Should destroy and create new on next acquire
    const conn3 = await pool.acquire()
    expect(conn3.id).not.toBe(conn.id)
    expect(conn3.requestCount).toBe(0)

    pool.release(conn3)
    await pool.close()
  })

  it('should skip unhealthy connections during acquire', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 2,
      maxSize: 5,
    })
    await pool.initialize()

    const conn1 = await pool.acquire()
    const conn2 = await pool.acquire()

    pool.markUnhealthy(conn1)
    pool.release(conn1)
    pool.release(conn2)

    // Should get conn2, not conn1
    const conn3 = await pool.acquire()
    expect(conn3.id).toBe(conn2.id)

    pool.release(conn3)
    await pool.close()
  })
})

// ============================================================================
// Idle Eviction Tests
// ============================================================================

describe('Connection Pool - Idle Eviction', () => {
  it('should evict idle connections', async () => {
    vi.useFakeTimers()

    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 5,
      idleTimeoutMs: 1000,
    })

    // Manually create connections
    const conn1 = await pool.acquire()
    const conn2 = await pool.acquire()
    const conn3 = await pool.acquire()

    pool.release(conn1)
    pool.release(conn2)
    pool.release(conn3)

    expect(pool.availableCount).toBe(3)

    // Advance time past idle timeout
    vi.advanceTimersByTime(1500)

    const evicted = pool.evictIdle()

    expect(evicted).toBe(2) // Keep minSize (1)
    expect(pool.availableCount).toBe(1)

    await pool.close()
    vi.useRealTimers()
  })

  it('should not evict below minimum size', async () => {
    vi.useFakeTimers()

    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 2,
      maxSize: 5,
      idleTimeoutMs: 1000,
    })
    await pool.initialize()

    vi.advanceTimersByTime(2000)

    const evicted = pool.evictIdle()

    expect(evicted).toBe(0)
    expect(pool.availableCount).toBe(2)

    await pool.close()
    vi.useRealTimers()
  })

  it('should not evict connections not yet timed out', async () => {
    vi.useFakeTimers()

    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 0,
      maxSize: 5,
      idleTimeoutMs: 1000,
    })

    const conn = await pool.acquire()
    pool.release(conn)

    vi.advanceTimersByTime(500) // Only half the timeout

    const evicted = pool.evictIdle()

    expect(evicted).toBe(0)
    expect(pool.availableCount).toBe(1)

    await pool.close()
    vi.useRealTimers()
  })
})

// ============================================================================
// Pool Statistics Tests
// ============================================================================

describe('Connection Pool - Statistics', () => {
  it('should track total connections created', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 0,
      maxSize: 5,
    })

    await pool.acquire()
    await pool.acquire()
    await pool.acquire()

    const stats = pool.getStats()
    expect(stats.totalCreated).toBe(3)

    await pool.close()
  })

  it('should track total acquisitions', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 5,
    })
    await pool.initialize()

    const conn = await pool.acquire()
    pool.release(conn)
    await pool.acquire()

    const stats = pool.getStats()
    expect(stats.totalAcquired).toBe(2)

    await pool.close()
  })

  it('should track total releases', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 5,
    })
    await pool.initialize()

    const conn = await pool.acquire()
    pool.release(conn)
    const conn2 = await pool.acquire()
    pool.release(conn2)

    const stats = pool.getStats()
    expect(stats.totalReleased).toBe(2)

    await pool.close()
  })

  it('should track in-use connections', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 2,
      maxSize: 5,
    })
    await pool.initialize()

    const conn1 = await pool.acquire()
    const conn2 = await pool.acquire()

    let stats = pool.getStats()
    expect(stats.inUse).toBe(2)
    expect(stats.available).toBe(0)

    pool.release(conn1)

    stats = pool.getStats()
    expect(stats.inUse).toBe(1)
    expect(stats.available).toBe(1)

    pool.release(conn2)
    await pool.close()
  })

  it('should track waiting requests', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 1,
      acquireTimeoutMs: 5000,
    })
    await pool.initialize()

    const conn = await pool.acquire()

    // Start waiting
    const acquirePromise = pool.acquire()

    const stats = pool.getStats()
    expect(stats.waiting).toBe(1)

    pool.release(conn)
    await acquirePromise

    expect(pool.getStats().waiting).toBe(0)

    await pool.close()
  })

  it('should track destroyed connections', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 0,
      maxSize: 5,
    })

    const conn = await pool.acquire()
    pool.markUnhealthy(conn)
    pool.release(conn)

    const stats = pool.getStats()
    expect(stats.totalDestroyed).toBe(1)

    await pool.close()
  })
})

// ============================================================================
// Pool Closure Tests
// ============================================================================

describe('Connection Pool - Closure', () => {
  it('should reject waiting requests on close', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 1,
      acquireTimeoutMs: 60000,
    })
    await pool.initialize()

    const conn = await pool.acquire()

    const acquirePromise = pool.acquire()

    await pool.close()

    await expect(acquirePromise).rejects.toThrow('Pool is closing')

    // Don't need to release conn, pool is closed
  })

  it('should destroy all connections on close', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 3,
      maxSize: 5,
    })
    await pool.initialize()

    expect(pool.size).toBe(3)

    await pool.close()

    expect(pool.size).toBe(0)
    expect(pool.availableCount).toBe(0)
  })

  it('should be safe to close multiple times', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 5,
    })
    await pool.initialize()

    await pool.close()
    await pool.close() // Should not throw
  })
})

// ============================================================================
// Connection Health Tests
// ============================================================================

describe('Connection Pool - Health', () => {
  it('should mark connections as unhealthy', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 5,
    })
    await pool.initialize()

    const conn = await pool.acquire()

    expect(conn.isHealthy).toBe(true)

    pool.markUnhealthy(conn)

    expect(conn.isHealthy).toBe(false)

    pool.release(conn)
    await pool.close()
  })

  it('should create new connection after unhealthy one destroyed', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 0,
      maxSize: 5,
    })

    const conn1 = await pool.acquire()
    pool.markUnhealthy(conn1)
    pool.release(conn1)

    const conn2 = await pool.acquire()

    expect(conn2.id).not.toBe(conn1.id)
    expect(conn2.isHealthy).toBe(true)

    pool.release(conn2)
    await pool.close()
  })
})

// ============================================================================
// Concurrent Access Tests
// ============================================================================

describe('Connection Pool - Concurrent Access', () => {
  it('should handle concurrent acquisitions', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 2,
      maxSize: 10,
    })
    await pool.initialize()

    const acquisitions = Array.from({ length: 10 }, () => pool.acquire())
    const connections = await Promise.all(acquisitions)

    expect(connections.length).toBe(10)

    // All connections should be unique
    const ids = new Set(connections.map((c) => c.id))
    expect(ids.size).toBe(10)

    for (const conn of connections) {
      pool.release(conn)
    }

    await pool.close()
  })

  it('should handle concurrent acquire and release', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 2,
      maxSize: 5,
    })
    await pool.initialize()

    // Simulate concurrent operations
    const operations: Promise<void>[] = []

    for (let i = 0; i < 20; i++) {
      operations.push(
        (async () => {
          const conn = await pool.acquire()
          // Simulate some work
          await new Promise((r) => setTimeout(r, Math.random() * 10))
          pool.release(conn)
        })()
      )
    }

    await Promise.all(operations)

    const stats = pool.getStats()
    expect(stats.totalAcquired).toBe(20)
    expect(stats.totalReleased).toBe(20)
    expect(stats.inUse).toBe(0)

    await pool.close()
  })

  it('should handle burst of requests', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 5,
      acquireTimeoutMs: 5000,
    })
    await pool.initialize()

    // Burst of 10 concurrent requests with max 5 connections
    const operations: Promise<void>[] = []

    for (let i = 0; i < 10; i++) {
      operations.push(
        (async () => {
          const conn = await pool.acquire()
          await new Promise((r) => setTimeout(r, 50))
          pool.release(conn)
        })()
      )
    }

    await Promise.all(operations)

    const stats = pool.getStats()
    expect(stats.totalAcquired).toBe(10)
    expect(stats.size).toBeLessThanOrEqual(5)

    await pool.close()
  })
})

// ============================================================================
// Pool Configuration Tests
// ============================================================================

describe('Connection Pool - Configuration', () => {
  it('should respect minSize during initialization', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 5,
      maxSize: 10,
    })

    await pool.initialize()

    expect(pool.size).toBe(5)
    expect(pool.availableCount).toBe(5)

    await pool.close()
  })

  it('should respect maxSize during high load', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 3,
      acquireTimeoutMs: 100,
    })
    await pool.initialize()

    const conn1 = await pool.acquire()
    const conn2 = await pool.acquire()
    const conn3 = await pool.acquire()

    expect(pool.size).toBe(3)

    // Fourth acquire should timeout
    await expect(pool.acquire()).rejects.toThrow('timeout')

    pool.release(conn1)
    pool.release(conn2)
    pool.release(conn3)
    await pool.close()
  })

  it('should respect maxRequestsPerConnection', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 0,
      maxSize: 5,
      maxRequestsPerConnection: 3,
    })

    const conn = await pool.acquire()
    const originalId = conn.id

    pool.release(conn) // 1
    const c2 = await pool.acquire()
    pool.release(c2) // 2
    const c3 = await pool.acquire()
    pool.release(c3) // 3 - should be destroyed

    const c4 = await pool.acquire()

    expect(c4.id).not.toBe(originalId)

    pool.release(c4)
    await pool.close()
  })
})

// ============================================================================
// Connection Properties Tests
// ============================================================================

describe('Connection Pool - Connection Properties', () => {
  it('should set endpoint on connections', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://api.kafkalake.dev/v1',
    })

    const conn = await pool.acquire()

    expect(conn.endpoint).toBe('https://api.kafkalake.dev/v1')

    pool.release(conn)
    await pool.close()
  })

  it('should track createdAt timestamp', async () => {
    const beforeCreate = new Date()

    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
    })

    const conn = await pool.acquire()

    expect(conn.createdAt.getTime()).toBeGreaterThanOrEqual(beforeCreate.getTime())

    pool.release(conn)
    await pool.close()
  })

  it('should initialize requestCount to zero', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
    })

    const conn = await pool.acquire()

    expect(conn.requestCount).toBe(0)

    pool.release(conn)
    await pool.close()
  })

  it('should initialize isHealthy to true', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
    })

    const conn = await pool.acquire()

    expect(conn.isHealthy).toBe(true)

    pool.release(conn)
    await pool.close()
  })
})

// ============================================================================
// Edge Cases Tests
// ============================================================================

describe('Connection Pool - Edge Cases', () => {
  it('should handle zero minSize', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 0,
      maxSize: 5,
    })

    await pool.initialize()

    expect(pool.size).toBe(0)

    const conn = await pool.acquire()
    expect(pool.size).toBe(1)

    pool.release(conn)
    await pool.close()
  })

  it('should handle minSize equal to maxSize', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 3,
      maxSize: 3,
    })

    await pool.initialize()

    expect(pool.size).toBe(3)
    expect(pool.availableCount).toBe(3)

    await pool.close()
  })

  it('should handle rapid acquire/release cycles', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 1,
      maxSize: 2,
    })
    await pool.initialize()

    for (let i = 0; i < 100; i++) {
      const conn = await pool.acquire()
      pool.release(conn)
    }

    const stats = pool.getStats()
    expect(stats.totalAcquired).toBe(100)
    expect(stats.totalReleased).toBe(100)

    await pool.close()
  })

  it('should handle empty pool state after all destroyed', async () => {
    const pool = new ConnectionPool({
      endpoint: 'https://kafkalake.dev',
      minSize: 0,
      maxSize: 5,
      maxRequestsPerConnection: 1,
    })

    const conn = await pool.acquire()
    pool.release(conn)

    // Connection should be destroyed after 1 request
    expect(pool.size).toBe(0)
    expect(pool.availableCount).toBe(0)

    await pool.close()
  })
})
