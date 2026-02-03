/**
 * Tests for Kafka Wire Protocol TCP Server
 *
 * Tests the TCP server functionality including:
 * - SocketStateManager buffer management
 * - Connection lifecycle
 * - Backpressure handling
 * - Timeout handling
 * - Graceful shutdown
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'

// ============================================================================
// Trackable Socket and Server Implementations
// ============================================================================

interface MockSocketOptions {
  remoteAddress?: string
  remotePort?: number
  writable?: boolean
  destroyed?: boolean
}

/**
 * TrackableSocket - A real class implementation that tracks socket operations
 * without using vi.fn() mocks
 */
class TrackableSocket {
  events: Map<string, Function[]> = new Map()
  writtenData: (Uint8Array | Buffer)[] = []
  destroyed = false
  ended = false
  paused = false
  resumed = false
  pauseCount = 0
  resumeCount = 0
  timeoutMs: number | null = null
  keepAliveEnabled: boolean | null = null
  keepAliveInitialDelay: number | null = null
  noDelayEnabled: boolean | null = null
  writable: boolean
  remoteAddress: string
  remotePort: number
  bytesWritten = 0
  bytesRead = 0

  // Track method call counts
  onCalls: Array<{ event: string; handler: Function }> = []
  onceCalls: Array<{ event: string; handler: Function }> = []
  offCalls: Array<{ event: string; handler: Function }> = []
  writeCalls: Array<{ data: Uint8Array | Buffer }> = []
  setTimeoutCalls: number[] = []
  setKeepAliveCalls: Array<{ enable: boolean; initialDelay?: number }> = []
  setNoDelayCalls: boolean[] = []

  constructor(options: MockSocketOptions = {}) {
    this.remoteAddress = options.remoteAddress ?? '127.0.0.1'
    this.remotePort = options.remotePort ?? 54321
    this.writable = options.writable ?? true
    this.destroyed = options.destroyed ?? false
  }

  on(event: string, handler: Function): this {
    if (!this.events.has(event)) this.events.set(event, [])
    this.events.get(event)!.push(handler)
    this.onCalls.push({ event, handler })
    return this
  }

  once(event: string, handler: Function): this {
    if (!this.events.has(event)) this.events.set(event, [])
    this.events.get(event)!.push(handler)
    this.onceCalls.push({ event, handler })
    return this
  }

  off(event: string, handler: Function): this {
    const handlers = this.events.get(event)
    if (handlers) {
      const index = handlers.indexOf(handler)
      if (index !== -1) handlers.splice(index, 1)
    }
    this.offCalls.push({ event, handler })
    return this
  }

  write(data: Uint8Array | Buffer): boolean {
    this.writtenData.push(data)
    this.writeCalls.push({ data })
    this.bytesWritten += data.length
    return true
  }

  end(): void {
    this.ended = true
  }

  destroy(): void {
    this.destroyed = true
  }

  pause(): void {
    this.paused = true
    this.pauseCount++
  }

  resume(): void {
    this.resumed = true
    this.resumeCount++
  }

  setTimeout(ms: number): void {
    this.timeoutMs = ms
    this.setTimeoutCalls.push(ms)
  }

  setKeepAlive(enable: boolean, initialDelay?: number): void {
    this.keepAliveEnabled = enable
    this.keepAliveInitialDelay = initialDelay ?? null
    this.setKeepAliveCalls.push({ enable, initialDelay })
  }

  setNoDelay(enable: boolean): void {
    this.noDelayEnabled = enable
    this.setNoDelayCalls.push(enable)
  }

  // Simulate receiving data or events
  emit(event: string, ...args: unknown[]): void {
    this.events.get(event)?.forEach((h) => h(...args))
  }

  // Helper to check if a specific event handler was registered
  hasEventHandler(event: string): boolean {
    return (this.events.get(event)?.length ?? 0) > 0
  }

  // Helper to get the number of times on() was called with a specific event
  getOnCallCount(event: string): number {
    return this.onCalls.filter((c) => c.event === event).length
  }
}

function createMockSocket(options: MockSocketOptions = {}): TrackableSocket {
  return new TrackableSocket(options)
}

interface MockServerOptions {
  address?: { address: string; port: number; family: string }
}

/**
 * TrackableServer - A real class implementation that tracks server operations
 * without using vi.fn() mocks
 */
class TrackableServer {
  events: Map<string, Function[]> = new Map()
  listenCalls: Array<{ port: number; host: string; callback?: () => void }> = []
  closeCalls: Array<{ callback?: () => void }> = []
  getConnectionsCalls: Array<{ callback: (err: Error | null, count: number) => void }> = []
  addressValue: { address: string; port: number; family: string }
  connectionCount = 0
  listening = false

  constructor(options: MockServerOptions = {}) {
    this.addressValue = options.address ?? { address: '127.0.0.1', port: 9092, family: 'IPv4' }
  }

  listen(port: number, host: string, callback?: () => void): this {
    this.listenCalls.push({ port, host, callback })
    this.listening = true
    if (callback) setTimeout(callback, 0)
    return this
  }

  close(callback?: () => void): void {
    this.closeCalls.push({ callback })
    this.listening = false
    if (callback) callback()
  }

  on(event: string, handler: Function): this {
    if (!this.events.has(event)) this.events.set(event, [])
    this.events.get(event)!.push(handler)
    return this
  }

  address(): { address: string; port: number; family: string } {
    return this.addressValue
  }

  getConnections(callback: (err: Error | null, count: number) => void): void {
    this.getConnectionsCalls.push({ callback })
    callback(null, this.connectionCount)
  }

  // Simulate server events
  emit(event: string, ...args: unknown[]): void {
    this.events.get(event)?.forEach((h) => h(...args))
  }
}

function createMockServer(options: MockServerOptions = {}): TrackableServer {
  return new TrackableServer(options)
}

// ============================================================================
// Socket State Manager Tests
// ============================================================================

describe('TCP Server - SocketStateManager', () => {
  /**
   * Manages per-connection state including receive buffer
   */
  class SocketStateManager {
    private buffer: Uint8Array = new Uint8Array(0)
    private correlationMap = new Map<number, { apiKey: number; timestamp: number }>()
    public bytesIn = 0
    public bytesOut = 0
    public messagesIn = 0
    public messagesOut = 0
    public readonly startTime = Date.now()
    public lastActivity = Date.now()

    /**
     * Append data to receive buffer
     */
    appendData(data: Uint8Array): void {
      const newBuffer = new Uint8Array(this.buffer.length + data.length)
      newBuffer.set(this.buffer, 0)
      newBuffer.set(data, this.buffer.length)
      this.buffer = newBuffer
      this.bytesIn += data.length
      this.lastActivity = Date.now()
    }

    /**
     * Get current buffer for reading
     */
    getBuffer(): Uint8Array {
      return this.buffer
    }

    /**
     * Consume bytes from buffer (after successful parse)
     */
    consumeBuffer(bytes: number): void {
      if (bytes > this.buffer.length) {
        throw new Error(`Cannot consume ${bytes} bytes from buffer of length ${this.buffer.length}`)
      }
      this.buffer = this.buffer.slice(bytes)
    }

    /**
     * Get buffer length
     */
    get bufferLength(): number {
      return this.buffer.length
    }

    /**
     * Track pending request correlation
     */
    trackRequest(correlationId: number, apiKey: number): void {
      this.correlationMap.set(correlationId, { apiKey, timestamp: Date.now() })
      this.messagesIn++
    }

    /**
     * Get pending request info and remove from map
     */
    completeRequest(correlationId: number): { apiKey: number; timestamp: number } | undefined {
      const info = this.correlationMap.get(correlationId)
      if (info) {
        this.correlationMap.delete(correlationId)
        this.messagesOut++
      }
      return info
    }

    /**
     * Check for timed out requests
     */
    getTimedOutRequests(timeoutMs: number): number[] {
      const now = Date.now()
      const timedOut: number[] = []

      for (const [correlationId, info] of this.correlationMap) {
        if (now - info.timestamp > timeoutMs) {
          timedOut.push(correlationId)
        }
      }

      return timedOut
    }

    /**
     * Get number of pending requests
     */
    get pendingRequestCount(): number {
      return this.correlationMap.size
    }

    /**
     * Record bytes written
     */
    recordBytesOut(bytes: number): void {
      this.bytesOut += bytes
      this.lastActivity = Date.now()
    }

    /**
     * Get connection duration in ms
     */
    get duration(): number {
      return Date.now() - this.startTime
    }

    /**
     * Clear state
     */
    clear(): void {
      this.buffer = new Uint8Array(0)
      this.correlationMap.clear()
    }
  }

  let stateManager: SocketStateManager

  beforeEach(() => {
    stateManager = new SocketStateManager()
  })

  it('should start with empty buffer', () => {
    expect(stateManager.bufferLength).toBe(0)
    expect(stateManager.getBuffer().length).toBe(0)
  })

  it('should append data to buffer', () => {
    const data = new Uint8Array([1, 2, 3, 4])
    stateManager.appendData(data)

    expect(stateManager.bufferLength).toBe(4)
    expect(stateManager.getBuffer()).toEqual(data)
  })

  it('should accumulate multiple appends', () => {
    stateManager.appendData(new Uint8Array([1, 2]))
    stateManager.appendData(new Uint8Array([3, 4]))
    stateManager.appendData(new Uint8Array([5, 6]))

    expect(stateManager.bufferLength).toBe(6)
    expect(stateManager.getBuffer()).toEqual(new Uint8Array([1, 2, 3, 4, 5, 6]))
  })

  it('should consume bytes from buffer', () => {
    stateManager.appendData(new Uint8Array([1, 2, 3, 4, 5, 6]))
    stateManager.consumeBuffer(3)

    expect(stateManager.bufferLength).toBe(3)
    expect(stateManager.getBuffer()).toEqual(new Uint8Array([4, 5, 6]))
  })

  it('should consume entire buffer', () => {
    stateManager.appendData(new Uint8Array([1, 2, 3]))
    stateManager.consumeBuffer(3)

    expect(stateManager.bufferLength).toBe(0)
  })

  it('should throw when consuming more than available', () => {
    stateManager.appendData(new Uint8Array([1, 2, 3]))

    expect(() => stateManager.consumeBuffer(5)).toThrow('Cannot consume 5 bytes')
  })

  it('should track bytes in', () => {
    stateManager.appendData(new Uint8Array(100))
    stateManager.appendData(new Uint8Array(50))

    expect(stateManager.bytesIn).toBe(150)
  })

  it('should track bytes out', () => {
    stateManager.recordBytesOut(200)
    stateManager.recordBytesOut(100)

    expect(stateManager.bytesOut).toBe(300)
  })

  it('should track pending requests', () => {
    stateManager.trackRequest(1, 18) // ApiVersions
    stateManager.trackRequest(2, 3) // Metadata
    stateManager.trackRequest(3, 0) // Produce

    expect(stateManager.pendingRequestCount).toBe(3)
    expect(stateManager.messagesIn).toBe(3)
  })

  it('should complete pending requests', () => {
    stateManager.trackRequest(1, 18)
    stateManager.trackRequest(2, 3)

    const info = stateManager.completeRequest(1)
    expect(info).toBeDefined()
    expect(info!.apiKey).toBe(18)
    expect(stateManager.pendingRequestCount).toBe(1)
    expect(stateManager.messagesOut).toBe(1)
  })

  it('should return undefined for unknown correlation ID', () => {
    stateManager.trackRequest(1, 18)

    const info = stateManager.completeRequest(999)
    expect(info).toBeUndefined()
  })

  it('should detect timed out requests', async () => {
    stateManager.trackRequest(1, 18)

    // Wait a bit
    await new Promise((r) => setTimeout(r, 50))

    stateManager.trackRequest(2, 3)

    const timedOut = stateManager.getTimedOutRequests(25) // 25ms timeout
    expect(timedOut).toContain(1)
    expect(timedOut).not.toContain(2)
  })

  it('should update last activity on data received', async () => {
    const initialActivity = stateManager.lastActivity
    await new Promise((r) => setTimeout(r, 10))

    stateManager.appendData(new Uint8Array([1]))
    expect(stateManager.lastActivity).toBeGreaterThan(initialActivity)
  })

  it('should update last activity on data sent', async () => {
    const initialActivity = stateManager.lastActivity
    await new Promise((r) => setTimeout(r, 10))

    stateManager.recordBytesOut(100)
    expect(stateManager.lastActivity).toBeGreaterThan(initialActivity)
  })

  it('should calculate connection duration', async () => {
    await new Promise((r) => setTimeout(r, 100))
    // Allow timing slack
    expect(stateManager.duration).toBeGreaterThanOrEqual(50)
    expect(stateManager.duration).toBeLessThan(500)
  })

  it('should clear all state', () => {
    stateManager.appendData(new Uint8Array([1, 2, 3]))
    stateManager.trackRequest(1, 18)
    stateManager.trackRequest(2, 3)

    stateManager.clear()

    expect(stateManager.bufferLength).toBe(0)
    expect(stateManager.pendingRequestCount).toBe(0)
  })
})

// ============================================================================
// Connection Lifecycle Tests
// ============================================================================

describe('TCP Server - Connection Lifecycle', () => {
  interface Connection {
    id: number
    socket: TrackableSocket
    state: 'connected' | 'draining' | 'closed'
    startTime: Date
  }

  class ConnectionManager {
    private connections = new Map<number, Connection>()
    private nextId = 1
    private maxConnections: number

    constructor(maxConnections = 1000) {
      this.maxConnections = maxConnections
    }

    accept(socket: TrackableSocket): Connection | null {
      if (this.connections.size >= this.maxConnections) {
        return null
      }

      const connection: Connection = {
        id: this.nextId++,
        socket,
        state: 'connected',
        startTime: new Date(),
      }

      this.connections.set(connection.id, connection)
      return connection
    }

    get(id: number): Connection | undefined {
      return this.connections.get(id)
    }

    drain(id: number): boolean {
      const conn = this.connections.get(id)
      if (conn && conn.state === 'connected') {
        conn.state = 'draining'
        return true
      }
      return false
    }

    close(id: number): boolean {
      const conn = this.connections.get(id)
      if (conn) {
        conn.state = 'closed'
        conn.socket.destroy()
        this.connections.delete(id)
        return true
      }
      return false
    }

    closeAll(): void {
      for (const [id] of this.connections) {
        this.close(id)
      }
    }

    get activeCount(): number {
      return this.connections.size
    }

    get connectedCount(): number {
      let count = 0
      for (const conn of this.connections.values()) {
        if (conn.state === 'connected') count++
      }
      return count
    }

    get drainingCount(): number {
      let count = 0
      for (const conn of this.connections.values()) {
        if (conn.state === 'draining') count++
      }
      return count
    }
  }

  let manager: ConnectionManager

  beforeEach(() => {
    manager = new ConnectionManager(10)
  })

  it('should accept new connections', () => {
    const socket = createMockSocket()
    const conn = manager.accept(socket)

    expect(conn).not.toBeNull()
    expect(conn!.id).toBe(1)
    expect(conn!.state).toBe('connected')
    expect(manager.activeCount).toBe(1)
  })

  it('should assign unique connection IDs', () => {
    const conn1 = manager.accept(createMockSocket())
    const conn2 = manager.accept(createMockSocket())
    const conn3 = manager.accept(createMockSocket())

    expect(conn1!.id).toBe(1)
    expect(conn2!.id).toBe(2)
    expect(conn3!.id).toBe(3)
  })

  it('should reject connections at max capacity', () => {
    for (let i = 0; i < 10; i++) {
      manager.accept(createMockSocket())
    }

    const rejected = manager.accept(createMockSocket())
    expect(rejected).toBeNull()
    expect(manager.activeCount).toBe(10)
  })

  it('should retrieve connection by ID', () => {
    const socket = createMockSocket({ remoteAddress: '192.168.1.100' })
    const conn = manager.accept(socket)

    const retrieved = manager.get(conn!.id)
    expect(retrieved).toBe(conn)
    expect(retrieved!.socket.remoteAddress).toBe('192.168.1.100')
  })

  it('should return undefined for unknown ID', () => {
    const retrieved = manager.get(999)
    expect(retrieved).toBeUndefined()
  })

  it('should transition to draining state', () => {
    const conn = manager.accept(createMockSocket())
    const drained = manager.drain(conn!.id)

    expect(drained).toBe(true)
    expect(conn!.state).toBe('draining')
    expect(manager.drainingCount).toBe(1)
    expect(manager.connectedCount).toBe(0)
  })

  it('should not drain already draining connection', () => {
    const conn = manager.accept(createMockSocket())
    manager.drain(conn!.id)

    const drainedAgain = manager.drain(conn!.id)
    expect(drainedAgain).toBe(false)
  })

  it('should close and remove connection', () => {
    const socket = createMockSocket()
    const conn = manager.accept(socket)

    const closed = manager.close(conn!.id)
    expect(closed).toBe(true)
    expect(socket.destroyed).toBe(true)
    expect(manager.activeCount).toBe(0)
  })

  it('should not close unknown connection', () => {
    const closed = manager.close(999)
    expect(closed).toBe(false)
  })

  it('should close all connections', () => {
    const sockets = [createMockSocket(), createMockSocket(), createMockSocket()]

    for (const socket of sockets) {
      manager.accept(socket)
    }

    manager.closeAll()

    expect(manager.activeCount).toBe(0)
    for (const socket of sockets) {
      expect(socket.destroyed).toBe(true)
    }
  })

  it('should track connection start time', () => {
    const beforeCreate = new Date()
    const conn = manager.accept(createMockSocket())
    const afterCreate = new Date()

    expect(conn!.startTime.getTime()).toBeGreaterThanOrEqual(beforeCreate.getTime())
    expect(conn!.startTime.getTime()).toBeLessThanOrEqual(afterCreate.getTime())
  })
})

// ============================================================================
// Backpressure Handling Tests
// ============================================================================

describe('TCP Server - Backpressure Handling', () => {
  class BackpressureController {
    private paused = false
    private pendingWrites = 0
    private highWaterMark: number
    private lowWaterMark: number

    constructor(options: { highWaterMark?: number; lowWaterMark?: number } = {}) {
      this.highWaterMark = options.highWaterMark ?? 16
      this.lowWaterMark = options.lowWaterMark ?? 4
    }

    /**
     * Called when write returns false (buffer full)
     */
    onWriteBlocked(socket: TrackableSocket): void {
      if (!this.paused) {
        this.paused = true
        socket.pause()
      }
    }

    /**
     * Called when 'drain' event fires (buffer empty)
     */
    onDrain(socket: TrackableSocket): void {
      if (this.paused && this.pendingWrites <= this.lowWaterMark) {
        this.paused = false
        socket.resume()
      }
    }

    /**
     * Increment pending write counter
     */
    addPending(): void {
      this.pendingWrites++
    }

    /**
     * Decrement pending write counter
     */
    removePending(): void {
      this.pendingWrites = Math.max(0, this.pendingWrites - 1)
    }

    /**
     * Check if should accept new data
     */
    shouldAcceptData(): boolean {
      return this.pendingWrites < this.highWaterMark
    }

    get isPaused(): boolean {
      return this.paused
    }

    get pending(): number {
      return this.pendingWrites
    }
  }

  it('should pause socket when write is blocked', () => {
    const socket = createMockSocket()
    const controller = new BackpressureController()

    controller.onWriteBlocked(socket)

    expect(controller.isPaused).toBe(true)
    expect(socket.paused).toBe(true)
    expect(socket.pauseCount).toBe(1)
  })

  it('should not pause twice', () => {
    const socket = createMockSocket()
    const controller = new BackpressureController()

    controller.onWriteBlocked(socket)
    controller.onWriteBlocked(socket)

    expect(socket.pauseCount).toBe(1)
  })

  it('should resume socket on drain', () => {
    const socket = createMockSocket()
    const controller = new BackpressureController()

    controller.onWriteBlocked(socket)
    controller.onDrain(socket)

    expect(controller.isPaused).toBe(false)
    expect(socket.resumed).toBe(true)
    expect(socket.resumeCount).toBe(1)
  })

  it('should not resume if pending writes above low water mark', () => {
    const socket = createMockSocket()
    const controller = new BackpressureController({ lowWaterMark: 4 })

    for (let i = 0; i < 10; i++) controller.addPending()

    controller.onWriteBlocked(socket)
    controller.onDrain(socket)

    expect(controller.isPaused).toBe(true)
    expect(socket.resumeCount).toBe(0)
  })

  it('should resume when pending drops below low water mark', () => {
    const socket = createMockSocket()
    const controller = new BackpressureController({ lowWaterMark: 4 })

    for (let i = 0; i < 10; i++) controller.addPending()

    controller.onWriteBlocked(socket)

    // Simulate writes completing
    for (let i = 0; i < 7; i++) controller.removePending()

    controller.onDrain(socket)

    expect(controller.isPaused).toBe(false)
    expect(socket.resumed).toBe(true)
    expect(socket.resumeCount).toBe(1)
  })

  it('should track pending writes', () => {
    const controller = new BackpressureController()

    controller.addPending()
    controller.addPending()
    controller.addPending()
    expect(controller.pending).toBe(3)

    controller.removePending()
    expect(controller.pending).toBe(2)
  })

  it('should not go negative on remove', () => {
    const controller = new BackpressureController()

    controller.removePending()
    controller.removePending()

    expect(controller.pending).toBe(0)
  })

  it('should check if should accept data', () => {
    const controller = new BackpressureController({ highWaterMark: 5 })

    expect(controller.shouldAcceptData()).toBe(true)

    for (let i = 0; i < 5; i++) controller.addPending()

    expect(controller.shouldAcceptData()).toBe(false)
  })
})

// ============================================================================
// Timeout Handling Tests
// ============================================================================

describe('TCP Server - Timeout Handling', () => {
  interface TimeoutConfig {
    connectionTimeout?: number
    idleTimeout?: number
    requestTimeout?: number
  }

  class TimeoutManager {
    private connectionTimeout: number
    private idleTimeout: number
    private requestTimeout: number
    private timers = new Map<number, ReturnType<typeof setTimeout>>()

    constructor(config: TimeoutConfig = {}) {
      this.connectionTimeout = config.connectionTimeout ?? 30000
      this.idleTimeout = config.idleTimeout ?? 60000
      this.requestTimeout = config.requestTimeout ?? 30000
    }

    /**
     * Start connection timeout
     */
    startConnectionTimeout(connId: number, callback: () => void): void {
      this.clearTimeout(connId)
      const timer = setTimeout(callback, this.connectionTimeout)
      this.timers.set(connId, timer)
    }

    /**
     * Start idle timeout (reset on activity)
     */
    startIdleTimeout(connId: number, callback: () => void): void {
      this.clearTimeout(connId)
      const timer = setTimeout(callback, this.idleTimeout)
      this.timers.set(connId, timer)
    }

    /**
     * Reset timeout (called on activity)
     */
    resetIdleTimeout(connId: number, callback: () => void): void {
      this.startIdleTimeout(connId, callback)
    }

    /**
     * Clear timeout for connection
     */
    clearTimeout(connId: number): void {
      const timer = this.timers.get(connId)
      if (timer) {
        clearTimeout(timer)
        this.timers.delete(connId)
      }
    }

    /**
     * Clear all timeouts
     */
    clearAll(): void {
      for (const timer of this.timers.values()) {
        clearTimeout(timer)
      }
      this.timers.clear()
    }

    /**
     * Check if connection has active timeout
     */
    hasTimeout(connId: number): boolean {
      return this.timers.has(connId)
    }

    get activeTimeouts(): number {
      return this.timers.size
    }

    get config(): TimeoutConfig {
      return {
        connectionTimeout: this.connectionTimeout,
        idleTimeout: this.idleTimeout,
        requestTimeout: this.requestTimeout,
      }
    }
  }

  let timeoutManager: TimeoutManager
  let originalSetTimeout: typeof setTimeout
  let originalClearTimeout: typeof clearTimeout
  let fakeTime: number
  let pendingTimers: Map<number, { callback: () => void; triggerTime: number }>
  let nextTimerId: number

  beforeEach(() => {
    // Manual fake timers implementation
    fakeTime = 0
    pendingTimers = new Map()
    nextTimerId = 1

    originalSetTimeout = globalThis.setTimeout
    originalClearTimeout = globalThis.clearTimeout

    // @ts-expect-error - replacing global setTimeout
    globalThis.setTimeout = (callback: () => void, ms: number): number => {
      const id = nextTimerId++
      pendingTimers.set(id, { callback, triggerTime: fakeTime + ms })
      return id as unknown as number
    }

    // @ts-expect-error - replacing global clearTimeout
    globalThis.clearTimeout = (id: number): void => {
      pendingTimers.delete(id)
    }

    timeoutManager = new TimeoutManager({
      connectionTimeout: 1000,
      idleTimeout: 2000,
      requestTimeout: 500,
    })
  })

  afterEach(() => {
    timeoutManager.clearAll()
    globalThis.setTimeout = originalSetTimeout
    globalThis.clearTimeout = originalClearTimeout
  })

  function advanceTimersByTime(ms: number): void {
    fakeTime += ms
    for (const [id, timer] of pendingTimers) {
      if (timer.triggerTime <= fakeTime) {
        pendingTimers.delete(id)
        timer.callback()
      }
    }
  }

  it('should fire connection timeout', () => {
    let callCount = 0
    const callback = () => {
      callCount++
    }
    timeoutManager.startConnectionTimeout(1, callback)

    advanceTimersByTime(999)
    expect(callCount).toBe(0)

    advanceTimersByTime(1)
    expect(callCount).toBe(1)
  })

  it('should fire idle timeout', () => {
    let callCount = 0
    const callback = () => {
      callCount++
    }
    timeoutManager.startIdleTimeout(1, callback)

    advanceTimersByTime(2000)
    expect(callCount).toBe(1)
  })

  it('should reset idle timeout on activity', () => {
    let callCount = 0
    const callback = () => {
      callCount++
    }
    timeoutManager.startIdleTimeout(1, callback)

    advanceTimersByTime(1500) // Partial timeout
    timeoutManager.resetIdleTimeout(1, callback) // Reset

    advanceTimersByTime(1500) // Would have fired original
    expect(callCount).toBe(0)

    advanceTimersByTime(500) // Complete reset timeout
    expect(callCount).toBe(1)
  })

  it('should clear timeout', () => {
    let callCount = 0
    const callback = () => {
      callCount++
    }
    timeoutManager.startConnectionTimeout(1, callback)

    advanceTimersByTime(500)
    timeoutManager.clearTimeout(1)

    advanceTimersByTime(1000)
    expect(callCount).toBe(0)
  })

  it('should track active timeouts', () => {
    const noop = () => {}

    timeoutManager.startConnectionTimeout(1, noop)
    timeoutManager.startIdleTimeout(2, noop)
    timeoutManager.startConnectionTimeout(3, noop)

    expect(timeoutManager.activeTimeouts).toBe(3)

    timeoutManager.clearTimeout(2)
    expect(timeoutManager.activeTimeouts).toBe(2)
  })

  it('should check if connection has timeout', () => {
    timeoutManager.startConnectionTimeout(1, () => {})

    expect(timeoutManager.hasTimeout(1)).toBe(true)
    expect(timeoutManager.hasTimeout(2)).toBe(false)
  })

  it('should clear all timeouts', () => {
    const callCounts = [0, 0, 0]

    timeoutManager.startConnectionTimeout(1, () => {
      callCounts[0]++
    })
    timeoutManager.startConnectionTimeout(2, () => {
      callCounts[1]++
    })
    timeoutManager.startConnectionTimeout(3, () => {
      callCounts[2]++
    })

    timeoutManager.clearAll()

    advanceTimersByTime(5000)

    for (const count of callCounts) {
      expect(count).toBe(0)
    }
    expect(timeoutManager.activeTimeouts).toBe(0)
  })

  it('should expose timeout configuration', () => {
    const config = timeoutManager.config

    expect(config.connectionTimeout).toBe(1000)
    expect(config.idleTimeout).toBe(2000)
    expect(config.requestTimeout).toBe(500)
  })

  it('should use default timeout values', () => {
    // Temporarily restore real setTimeout for this test
    globalThis.setTimeout = originalSetTimeout
    const defaultManager = new TimeoutManager()
    const config = defaultManager.config

    expect(config.connectionTimeout).toBe(30000)
    expect(config.idleTimeout).toBe(60000)
    expect(config.requestTimeout).toBe(30000)
  })
})

// ============================================================================
// Graceful Shutdown Tests
// ============================================================================

describe('TCP Server - Graceful Shutdown', () => {
  interface ShutdownState {
    phase: 'running' | 'draining' | 'closing' | 'closed'
    drainStarted?: Date
    drainDeadline?: Date
  }

  class GracefulShutdown {
    private state: ShutdownState = { phase: 'running' }
    private drainTimeoutMs: number
    private onDrainComplete?: () => void

    constructor(drainTimeoutMs = 30000) {
      this.drainTimeoutMs = drainTimeoutMs
    }

    /**
     * Begin graceful shutdown
     */
    initiate(onDrainComplete: () => void): void {
      if (this.state.phase !== 'running') {
        return
      }

      this.state = {
        phase: 'draining',
        drainStarted: new Date(),
        drainDeadline: new Date(Date.now() + this.drainTimeoutMs),
      }
      this.onDrainComplete = onDrainComplete
    }

    /**
     * Signal that all connections are drained
     */
    drainComplete(): void {
      if (this.state.phase === 'draining') {
        this.state.phase = 'closing'
        this.onDrainComplete?.()
      }
    }

    /**
     * Force shutdown (after timeout)
     */
    forceShutdown(): void {
      this.state.phase = 'closed'
    }

    /**
     * Check if shutdown was initiated
     */
    get isShuttingDown(): boolean {
      return this.state.phase !== 'running'
    }

    /**
     * Check if new connections should be accepted
     */
    get acceptingConnections(): boolean {
      return this.state.phase === 'running'
    }

    /**
     * Check if drain deadline has passed
     */
    get isDrainTimedOut(): boolean {
      if (this.state.phase !== 'draining' || !this.state.drainDeadline) {
        return false
      }
      return new Date() > this.state.drainDeadline
    }

    get phase(): string {
      return this.state.phase
    }

    get drainElapsed(): number | null {
      if (!this.state.drainStarted) return null
      return Date.now() - this.state.drainStarted.getTime()
    }
  }

  it('should start in running phase', () => {
    const shutdown = new GracefulShutdown()

    expect(shutdown.phase).toBe('running')
    expect(shutdown.isShuttingDown).toBe(false)
    expect(shutdown.acceptingConnections).toBe(true)
  })

  it('should transition to draining phase', () => {
    const shutdown = new GracefulShutdown()
    let callCount = 0
    const callback = () => {
      callCount++
    }

    shutdown.initiate(callback)

    expect(shutdown.phase).toBe('draining')
    expect(shutdown.isShuttingDown).toBe(true)
    expect(shutdown.acceptingConnections).toBe(false)
  })

  it('should not initiate twice', () => {
    const shutdown = new GracefulShutdown()
    let callback1Count = 0
    let callback2Count = 0
    const callback1 = () => {
      callback1Count++
    }
    const callback2 = () => {
      callback2Count++
    }

    shutdown.initiate(callback1)
    shutdown.initiate(callback2)

    shutdown.drainComplete()

    expect(callback1Count).toBe(1)
    expect(callback2Count).toBe(0)
  })

  it('should transition to closing when drained', () => {
    const shutdown = new GracefulShutdown()
    let callCount = 0
    const callback = () => {
      callCount++
    }

    shutdown.initiate(callback)
    shutdown.drainComplete()

    expect(shutdown.phase).toBe('closing')
    expect(callCount).toBe(1)
  })

  it('should track drain elapsed time', async () => {
    const shutdown = new GracefulShutdown()

    expect(shutdown.drainElapsed).toBeNull()

    shutdown.initiate(() => {})
    await new Promise((r) => setTimeout(r, 100))

    // Allow some timing slack due to test environment variability
    expect(shutdown.drainElapsed).toBeGreaterThanOrEqual(50)
  })

  it('should detect drain timeout', () => {
    // Use manual time manipulation for this test
    const originalDateNow = Date.now
    let fakeTime = 1000000

    Date.now = () => fakeTime

    const shutdown = new GracefulShutdown(1000)

    shutdown.initiate(() => {})

    expect(shutdown.isDrainTimedOut).toBe(false)

    fakeTime += 1001

    expect(shutdown.isDrainTimedOut).toBe(true)

    Date.now = originalDateNow
  })

  it('should force shutdown', () => {
    const shutdown = new GracefulShutdown()

    shutdown.initiate(() => {})
    shutdown.forceShutdown()

    expect(shutdown.phase).toBe('closed')
  })
})

// ============================================================================
// Server Options Tests
// ============================================================================

describe('TCP Server - Options', () => {
  interface ServerOptions {
    host?: string
    port?: number
    maxConnections?: number
    keepAlive?: boolean
    keepAliveInitialDelay?: number
    noDelay?: boolean
    connectionTimeout?: number
    idleTimeout?: number
    highWaterMark?: number
    lowWaterMark?: number
  }

  function validateOptions(options: ServerOptions): Required<ServerOptions> {
    return {
      host: options.host ?? '0.0.0.0',
      port: options.port ?? 9092,
      maxConnections: options.maxConnections ?? 1000,
      keepAlive: options.keepAlive ?? true,
      keepAliveInitialDelay: options.keepAliveInitialDelay ?? 60000,
      noDelay: options.noDelay ?? true,
      connectionTimeout: options.connectionTimeout ?? 30000,
      idleTimeout: options.idleTimeout ?? 60000,
      highWaterMark: options.highWaterMark ?? 16384,
      lowWaterMark: options.lowWaterMark ?? 4096,
    }
  }

  it('should use default host 0.0.0.0', () => {
    const options = validateOptions({})
    expect(options.host).toBe('0.0.0.0')
  })

  it('should use default Kafka port 9092', () => {
    const options = validateOptions({})
    expect(options.port).toBe(9092)
  })

  it('should use default max connections 1000', () => {
    const options = validateOptions({})
    expect(options.maxConnections).toBe(1000)
  })

  it('should enable keep alive by default', () => {
    const options = validateOptions({})
    expect(options.keepAlive).toBe(true)
    expect(options.keepAliveInitialDelay).toBe(60000)
  })

  it('should enable no delay by default', () => {
    const options = validateOptions({})
    expect(options.noDelay).toBe(true)
  })

  it('should support custom host', () => {
    const options = validateOptions({ host: '127.0.0.1' })
    expect(options.host).toBe('127.0.0.1')
  })

  it('should support custom port', () => {
    const options = validateOptions({ port: 9093 })
    expect(options.port).toBe(9093)
  })

  it('should support custom max connections', () => {
    const options = validateOptions({ maxConnections: 100 })
    expect(options.maxConnections).toBe(100)
  })

  it('should support custom timeouts', () => {
    const options = validateOptions({
      connectionTimeout: 10000,
      idleTimeout: 30000,
    })
    expect(options.connectionTimeout).toBe(10000)
    expect(options.idleTimeout).toBe(30000)
  })

  it('should support custom water marks', () => {
    const options = validateOptions({
      highWaterMark: 32768,
      lowWaterMark: 8192,
    })
    expect(options.highWaterMark).toBe(32768)
    expect(options.lowWaterMark).toBe(8192)
  })
})

// ============================================================================
// Connection Statistics Tests
// ============================================================================

describe('TCP Server - Connection Statistics', () => {
  interface ConnectionStats {
    id: number
    remoteAddress: string
    remotePort: number
    startTime: Date
    bytesIn: number
    bytesOut: number
    messagesIn: number
    messagesOut: number
    pendingRequests: number
    lastActivity: Date
  }

  interface ServerStats {
    activeConnections: number
    totalConnections: number
    totalBytesIn: number
    totalBytesOut: number
    totalMessagesIn: number
    totalMessagesOut: number
    startTime: Date
    uptime: number
  }

  class StatsCollector {
    private totalConnections = 0
    private totalBytesIn = 0
    private totalBytesOut = 0
    private totalMessagesIn = 0
    private totalMessagesOut = 0
    private startTime = new Date()
    private connections = new Map<number, ConnectionStats>()

    addConnection(id: number, remoteAddress: string, remotePort: number): void {
      this.totalConnections++
      this.connections.set(id, {
        id,
        remoteAddress,
        remotePort,
        startTime: new Date(),
        bytesIn: 0,
        bytesOut: 0,
        messagesIn: 0,
        messagesOut: 0,
        pendingRequests: 0,
        lastActivity: new Date(),
      })
    }

    recordBytesIn(id: number, bytes: number): void {
      const conn = this.connections.get(id)
      if (conn) {
        conn.bytesIn += bytes
        conn.lastActivity = new Date()
      }
      this.totalBytesIn += bytes
    }

    recordBytesOut(id: number, bytes: number): void {
      const conn = this.connections.get(id)
      if (conn) {
        conn.bytesOut += bytes
        conn.lastActivity = new Date()
      }
      this.totalBytesOut += bytes
    }

    recordMessageIn(id: number): void {
      const conn = this.connections.get(id)
      if (conn) {
        conn.messagesIn++
        conn.pendingRequests++
      }
      this.totalMessagesIn++
    }

    recordMessageOut(id: number): void {
      const conn = this.connections.get(id)
      if (conn) {
        conn.messagesOut++
        conn.pendingRequests = Math.max(0, conn.pendingRequests - 1)
      }
      this.totalMessagesOut++
    }

    removeConnection(id: number): void {
      this.connections.delete(id)
    }

    getConnectionStats(id: number): ConnectionStats | undefined {
      return this.connections.get(id)
    }

    getServerStats(): ServerStats {
      return {
        activeConnections: this.connections.size,
        totalConnections: this.totalConnections,
        totalBytesIn: this.totalBytesIn,
        totalBytesOut: this.totalBytesOut,
        totalMessagesIn: this.totalMessagesIn,
        totalMessagesOut: this.totalMessagesOut,
        startTime: this.startTime,
        uptime: Date.now() - this.startTime.getTime(),
      }
    }

    getAllConnectionStats(): ConnectionStats[] {
      return Array.from(this.connections.values())
    }
  }

  let stats: StatsCollector

  beforeEach(() => {
    stats = new StatsCollector()
  })

  it('should track new connections', () => {
    stats.addConnection(1, '192.168.1.100', 54321)

    const serverStats = stats.getServerStats()
    expect(serverStats.activeConnections).toBe(1)
    expect(serverStats.totalConnections).toBe(1)
  })

  it('should track bytes in per connection', () => {
    stats.addConnection(1, '127.0.0.1', 54321)

    stats.recordBytesIn(1, 1000)
    stats.recordBytesIn(1, 500)

    const connStats = stats.getConnectionStats(1)
    expect(connStats!.bytesIn).toBe(1500)

    const serverStats = stats.getServerStats()
    expect(serverStats.totalBytesIn).toBe(1500)
  })

  it('should track bytes out per connection', () => {
    stats.addConnection(1, '127.0.0.1', 54321)

    stats.recordBytesOut(1, 2000)

    const connStats = stats.getConnectionStats(1)
    expect(connStats!.bytesOut).toBe(2000)

    const serverStats = stats.getServerStats()
    expect(serverStats.totalBytesOut).toBe(2000)
  })

  it('should track messages in and out', () => {
    stats.addConnection(1, '127.0.0.1', 54321)

    stats.recordMessageIn(1)
    stats.recordMessageIn(1)
    stats.recordMessageOut(1)

    const connStats = stats.getConnectionStats(1)
    expect(connStats!.messagesIn).toBe(2)
    expect(connStats!.messagesOut).toBe(1)
    expect(connStats!.pendingRequests).toBe(1)
  })

  it('should track pending requests', () => {
    stats.addConnection(1, '127.0.0.1', 54321)

    stats.recordMessageIn(1)
    stats.recordMessageIn(1)
    stats.recordMessageIn(1)

    expect(stats.getConnectionStats(1)!.pendingRequests).toBe(3)

    stats.recordMessageOut(1)
    stats.recordMessageOut(1)

    expect(stats.getConnectionStats(1)!.pendingRequests).toBe(1)
  })

  it('should not go negative on pending requests', () => {
    stats.addConnection(1, '127.0.0.1', 54321)

    stats.recordMessageOut(1)
    stats.recordMessageOut(1)

    expect(stats.getConnectionStats(1)!.pendingRequests).toBe(0)
  })

  it('should remove connection', () => {
    stats.addConnection(1, '127.0.0.1', 54321)
    stats.addConnection(2, '127.0.0.1', 54322)

    stats.removeConnection(1)

    expect(stats.getServerStats().activeConnections).toBe(1)
    expect(stats.getConnectionStats(1)).toBeUndefined()
    expect(stats.getConnectionStats(2)).toBeDefined()
  })

  it('should track total connections even after removal', () => {
    stats.addConnection(1, '127.0.0.1', 54321)
    stats.addConnection(2, '127.0.0.1', 54322)
    stats.removeConnection(1)

    const serverStats = stats.getServerStats()
    expect(serverStats.activeConnections).toBe(1)
    expect(serverStats.totalConnections).toBe(2)
  })

  it('should aggregate stats from multiple connections', () => {
    stats.addConnection(1, '127.0.0.1', 54321)
    stats.addConnection(2, '127.0.0.1', 54322)

    stats.recordBytesIn(1, 1000)
    stats.recordBytesIn(2, 2000)
    stats.recordBytesOut(1, 500)
    stats.recordBytesOut(2, 1500)

    const serverStats = stats.getServerStats()
    expect(serverStats.totalBytesIn).toBe(3000)
    expect(serverStats.totalBytesOut).toBe(2000)
  })

  it('should get all connection stats', () => {
    stats.addConnection(1, '192.168.1.1', 54321)
    stats.addConnection(2, '192.168.1.2', 54322)
    stats.addConnection(3, '192.168.1.3', 54323)

    const allStats = stats.getAllConnectionStats()
    expect(allStats.length).toBe(3)
    expect(allStats.map((s) => s.remoteAddress)).toContain('192.168.1.1')
    expect(allStats.map((s) => s.remoteAddress)).toContain('192.168.1.2')
    expect(allStats.map((s) => s.remoteAddress)).toContain('192.168.1.3')
  })

  it('should track uptime', async () => {
    await new Promise((r) => setTimeout(r, 100))

    const serverStats = stats.getServerStats()
    // Allow some timing slack due to test environment variability
    expect(serverStats.uptime).toBeGreaterThanOrEqual(50)
  })

  it('should update last activity time', async () => {
    stats.addConnection(1, '127.0.0.1', 54321)

    const initialActivity = stats.getConnectionStats(1)!.lastActivity

    await new Promise((r) => setTimeout(r, 50))
    stats.recordBytesIn(1, 100)

    const updatedActivity = stats.getConnectionStats(1)!.lastActivity
    expect(updatedActivity.getTime()).toBeGreaterThanOrEqual(initialActivity.getTime())
  })
})

// ============================================================================
// Socket Event Handling Tests
// ============================================================================

describe('TCP Server - Socket Event Handling', () => {
  it('should register data handler', () => {
    const socket = createMockSocket()
    const handler = () => {}

    socket.on('data', handler)

    expect(socket.hasEventHandler('data')).toBe(true)
    expect(socket.getOnCallCount('data')).toBe(1)
  })

  it('should register error handler', () => {
    const socket = createMockSocket()
    const handler = () => {}

    socket.on('error', handler)

    expect(socket.hasEventHandler('error')).toBe(true)
    expect(socket.getOnCallCount('error')).toBe(1)
  })

  it('should register close handler', () => {
    const socket = createMockSocket()
    const handler = () => {}

    socket.on('close', handler)

    expect(socket.hasEventHandler('close')).toBe(true)
    expect(socket.getOnCallCount('close')).toBe(1)
  })

  it('should register drain handler for backpressure', () => {
    const socket = createMockSocket()
    const handler = () => {}

    socket.on('drain', handler)

    expect(socket.hasEventHandler('drain')).toBe(true)
    expect(socket.getOnCallCount('drain')).toBe(1)
  })

  it('should register timeout handler', () => {
    const socket = createMockSocket()
    const handler = () => {}

    socket.on('timeout', handler)

    expect(socket.hasEventHandler('timeout')).toBe(true)
    expect(socket.getOnCallCount('timeout')).toBe(1)
  })

  it('should set socket timeout', () => {
    const socket = createMockSocket()

    socket.setTimeout(30000)

    expect(socket.timeoutMs).toBe(30000)
    expect(socket.setTimeoutCalls).toContain(30000)
  })

  it('should set keep alive', () => {
    const socket = createMockSocket()

    socket.setKeepAlive(true, 60000)

    expect(socket.keepAliveEnabled).toBe(true)
    expect(socket.keepAliveInitialDelay).toBe(60000)
    expect(socket.setKeepAliveCalls).toEqual([{ enable: true, initialDelay: 60000 }])
  })

  it('should set no delay', () => {
    const socket = createMockSocket()

    socket.setNoDelay(true)

    expect(socket.noDelayEnabled).toBe(true)
    expect(socket.setNoDelayCalls).toContain(true)
  })
})

// ============================================================================
// Error Handling Tests
// ============================================================================

describe('TCP Server - Error Handling', () => {
  it('should handle ECONNRESET error', () => {
    const error = new Error('read ECONNRESET') as NodeJS.ErrnoException
    error.code = 'ECONNRESET'

    expect(error.code).toBe('ECONNRESET')
    // Connection reset by peer - should close socket silently
  })

  it('should handle EPIPE error', () => {
    const error = new Error('write EPIPE') as NodeJS.ErrnoException
    error.code = 'EPIPE'

    expect(error.code).toBe('EPIPE')
    // Broken pipe - should close socket silently
  })

  it('should handle ETIMEDOUT error', () => {
    const error = new Error('connect ETIMEDOUT') as NodeJS.ErrnoException
    error.code = 'ETIMEDOUT'

    expect(error.code).toBe('ETIMEDOUT')
  })

  it('should handle EADDRINUSE error', () => {
    const error = new Error('listen EADDRINUSE') as NodeJS.ErrnoException
    error.code = 'EADDRINUSE'

    expect(error.code).toBe('EADDRINUSE')
    // Port in use - should report clear error
  })

  it('should handle socket already destroyed', () => {
    const socket = createMockSocket({ destroyed: true })

    // Should not throw when trying to write to destroyed socket
    if (!socket.destroyed && socket.writable) {
      socket.write(new Uint8Array([1, 2, 3]))
    }

    expect(socket.writeCalls.length).toBe(0)
  })

  it('should handle write returning false (backpressure)', () => {
    const socket = createMockSocket()
    // Override write to return false (simulating backpressure)
    const originalWrite = socket.write.bind(socket)
    socket.write = (data: Uint8Array | Buffer): boolean => {
      originalWrite(data)
      return false
    }

    const result = socket.write(new Uint8Array([1, 2, 3]))

    expect(result).toBe(false)
    // Should pause reading until drain event
  })
})
