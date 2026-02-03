/**
 * Wire protocol test helpers for KafkaLake
 *
 * Provides KafkaJS-style test utilities for testing KafkaLake's wire protocol proxy.
 * These helpers spawn a real Bun CLI proxy process to test the full wire protocol stack.
 *
 * Test Flow:
 * 1. Start a mock KafkaLake HTTP API server (backed by LocalKafkaLake)
 * 2. Spawn the real Bun CLI proxy: bun ./dist/cli/index.js proxy --target <http-server-url>
 * 3. Connect real KafkaJS client to the proxy
 * 4. Test produce/consume operations through the wire protocol
 */

import { uniqueTestId } from './unique-id.js'
import * as http from 'node:http'
import * as fs from 'node:fs'
import * as path from 'node:path'
import * as os from 'node:os'
import * as net from 'node:net'
import { spawn, type ChildProcess } from 'node:child_process'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'

// KafkaJS types are defined inline to avoid requiring kafkajs as a hard dependency
// When kafkajs is installed, these match the actual types

/**
 * KafkaJS Kafka client interface (subset of methods used in tests)
 */
export interface Kafka {
  producer(config?: unknown): Producer
  consumer(config: { groupId: string }): Consumer
  admin(): Admin
}

/**
 * KafkaJS Producer interface (subset of methods used in tests)
 */
export interface Producer {
  connect(): Promise<void>
  disconnect(): Promise<void>
  send(record: {
    topic: string
    messages: Message[]
    acks?: number
    timeout?: number
    compression?: number
  }): Promise<Array<{ topicName: string; partition: number; errorCode: number; offset?: string }>>
  sendBatch(batch: {
    topicMessages: Array<{ topic: string; messages: Message[] }>
    acks?: number
    timeout?: number
    compression?: number
  }): Promise<Array<{ topicName: string; partition: number; errorCode: number; offset?: string }>>
  on(event: string, listener: (...args: unknown[]) => void): Producer
}

/**
 * KafkaJS Consumer interface (subset of methods used in tests)
 */
export interface Consumer {
  connect(): Promise<void>
  disconnect(): Promise<void>
  subscribe(options: { topic: string; topics?: string[]; fromBeginning?: boolean }): Promise<void>
  run(config: {
    eachMessage?: (payload: {
      topic: string
      partition: number
      message: {
        key: Buffer | null
        value: Buffer | null
        headers: Record<string, Buffer | undefined>
        timestamp: string
        offset: string
      }
    }) => Promise<void>
    eachBatch?: (payload: unknown) => Promise<void>
  }): Promise<void>
  stop(): Promise<void>
  on(event: string, listener: (...args: unknown[]) => void): Consumer
}

/**
 * KafkaJS Admin interface (subset of methods used in tests)
 */
export interface Admin {
  connect(): Promise<void>
  disconnect(): Promise<void>
  createTopics(options: {
    topics: Array<{ topic: string; numPartitions?: number; replicationFactor?: number }>
    waitForLeaders?: boolean
  }): Promise<boolean>
  listTopics(): Promise<string[]>
  fetchTopicMetadata(options: { topics: string[] }): Promise<{
    topics: Array<{ name: string; partitions: Array<{ partitionId: number }> }>
  }>
}

// ============================================================================
// Types
// ============================================================================

/**
 * Message type for KafkaJS compatibility
 */
export interface Message {
  key?: Buffer | string | null
  value: Buffer | string | null
  headers?: Record<string, Buffer | string>
  partition?: number
  timestamp?: string
}

/**
 * Consumed message from KafkaJS consumer
 */
export interface ConsumedMessage {
  key: Buffer | null
  value: Buffer | null
  headers: Record<string, Buffer | undefined>
  timestamp: string
  offset: string
  partition: number
  topic: string
}

/**
 * Wire protocol proxy server interface
 */
export interface ProxyServer {
  /** The host the proxy is listening on */
  host: string
  /** The port the proxy is listening on */
  port: number
  /** Stop the proxy server */
  stop: () => Promise<void>
  /** Get the broker address string for KafkaJS */
  brokerAddress: () => string
  /** The child process running the proxy */
  process: ChildProcess
}

/**
 * Mock HTTP server backed by LocalKafkaLake
 */
export interface MockHttpServer {
  /** The HTTP server instance */
  server: http.Server
  /** The base URL (e.g., http://localhost:PORT) */
  url: string
  /** The underlying LocalKafkaLake instance */
  kafka: LocalKafkaLake
  /** The temp directory used for storage */
  testDir: string
  /** Start the server */
  start: () => Promise<void>
  /** Stop the server and clean up */
  stop: () => Promise<void>
}

/**
 * Cluster configuration returned by createProxyCluster
 */
export interface ProxyCluster {
  /** Pre-configured KafkaJS client connected to the proxy */
  kafka: Kafka
  /** The proxy server instance */
  proxy: ProxyServer
  /** The mock HTTP backend server */
  httpServer: MockHttpServer
  /** Cleanup function to tear down the cluster */
  cleanup: () => Promise<void>
}

/**
 * Options for generateMessages
 */
export interface GenerateMessagesOptions {
  /** Number of messages to generate (default: 100) */
  count?: number
  /** Prefix for message keys and values (default: 'test') */
  prefix?: string
  /** Generate keys for messages (default: true) */
  withKeys?: boolean
  /** Generate headers for messages (default: false) */
  withHeaders?: boolean
  /** Specific partition to assign messages to */
  partition?: number
}

/**
 * Options for waitForMessages
 */
export interface WaitForMessagesOptions {
  /** Number of messages to wait for */
  count: number
  /** Timeout in milliseconds (default: 30000) */
  timeout?: number
  /** Polling interval in milliseconds (default: 100) */
  interval?: number
}

/**
 * Options for waitForConsumerToJoinGroup
 */
export interface WaitForConsumerToJoinGroupOptions {
  /** Timeout in milliseconds (default: 30000) */
  timeout?: number
  /** Polling interval in milliseconds (default: 100) */
  interval?: number
}

// ============================================================================
// Mock HTTP Server (KafkaLake REST API)
// ============================================================================

/**
 * Creates a mock HTTP API server backed by LocalKafkaLake.
 *
 * This server implements the REST API endpoints that the CLI proxy expects:
 * - POST /topics/:topic/partitions/:partition/messages - Produce messages
 * - GET  /topics/:topic/partitions/:partition/messages - Fetch messages
 * - GET  /health - Health check
 */
export function createMockHttpServer(): MockHttpServer {
  const testDir = path.join(
    os.tmpdir(),
    `kafkalake-wire-e2e-${Date.now()}-${Math.random().toString(36).slice(2)}`
  )
  fs.mkdirSync(testDir, { recursive: true })

  const kafka = new LocalKafkaLake({ basePath: testDir, persist: true })

  const server = http.createServer(async (req, res) => {
    res.setHeader('Content-Type', 'application/json')

    try {
      const url = new URL(req.url ?? '/', `http://${req.headers.host}`)
      const pathname = url.pathname

      // Health check
      if (pathname === '/health' && req.method === 'GET') {
        res.writeHead(200)
        res.end(JSON.stringify({ status: 'ok' }))
        return
      }

      // POST /topics/:topic/partitions/:partition/messages - Produce messages
      const produceMatch = pathname.match(/^\/topics\/([^/]+)\/partitions\/(\d+)\/messages$/)
      if (produceMatch && req.method === 'POST') {
        const topic = decodeURIComponent(produceMatch[1]!)
        const body = await readBody(req)
        const parsed = JSON.parse(body)

        const messages = parsed.messages ?? []
        const offsets: number[] = []

        for (const msg of messages) {
          const result = await kafka.produce(topic, msg.value, msg.key)
          offsets.push(Number(result.offset))
        }

        res.writeHead(200)
        res.end(JSON.stringify({ offsets }))
        return
      }

      // GET /topics/:topic/partitions/:partition/messages - Fetch messages
      const fetchMatch = pathname.match(/^\/topics\/([^/]+)\/partitions\/(\d+)\/messages$/)
      if (fetchMatch && req.method === 'GET') {
        const topic = decodeURIComponent(fetchMatch[1]!)
        const startOffset = BigInt(url.searchParams.get('startOffset') ?? '0')
        const maxMessages = parseInt(url.searchParams.get('maxMessages') ?? '100', 10)

        const messages: Array<{
          _offset: number
          _ts: number
          _key?: string
          _value: unknown
        }> = []

        let count = 0
        for await (const msg of kafka.find(topic)) {
          if (msg._offset >= startOffset && count < maxMessages) {
            messages.push({
              _offset: Number(msg._offset),
              _ts: Number(msg._ts),
              _key: msg._key as string | undefined,
              _value: msg._value,
            })
            count++
          }
        }

        // Calculate high watermark
        const totalCount = await kafka.count(topic)

        res.writeHead(200)
        res.end(JSON.stringify({
          messages,
          highWatermark: totalCount,
        }))
        return
      }

      // GET /topics - List topics
      if (pathname === '/topics' && req.method === 'GET') {
        const topics = await kafka.listTopics()
        res.writeHead(200)
        res.end(JSON.stringify({ topics }))
        return
      }

      // 404 for other routes
      res.writeHead(404)
      res.end(JSON.stringify({ error: 'Not found', path: pathname }))
    } catch (error) {
      console.error('Mock HTTP server error:', error)
      if (!res.headersSent) {
        res.writeHead(500)
        res.end(JSON.stringify({
          error: error instanceof Error ? error.message : 'Internal error',
        }))
      }
    }
  })

  let resolvedUrl = ''

  return {
    server,
    get url() { return resolvedUrl },
    kafka,
    testDir,
    start: () => new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => {
        const addr = server.address()
        if (addr && typeof addr === 'object') {
          resolvedUrl = `http://127.0.0.1:${addr.port}`
        }
        resolve()
      })
    }),
    stop: () => new Promise<void>((resolve) => {
      const timeout = setTimeout(() => resolve(), 5000)
      server.close(() => {
        clearTimeout(timeout)
        try {
          if (fs.existsSync(testDir)) {
            fs.rmSync(testDir, { recursive: true, force: true })
          }
          LocalStorage.clearAllInstances()
        } catch { /* ignore */ }
        resolve()
      })
      server.closeAllConnections()
    }),
  }
}

function readBody(req: http.IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = []
    req.on('data', (chunk: Buffer) => chunks.push(chunk))
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')))
    req.on('error', reject)
  })
}

// ============================================================================
// Proxy Cluster Helpers
// ============================================================================

/**
 * Get an available port for the proxy server.
 */
async function getAvailablePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = net.createServer()
    server.unref()
    server.on('error', reject)
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address()
      if (addr && typeof addr === 'object') {
        const port = addr.port
        server.close(() => resolve(port))
      } else {
        reject(new Error('Failed to get port'))
      }
    })
  })
}

/**
 * Wait for a TCP port to be listening
 */
async function waitForPort(port: number, host: string, timeoutMs: number): Promise<void> {
  const startTime = Date.now()

  while (Date.now() - startTime < timeoutMs) {
    try {
      await new Promise<void>((resolve, reject) => {
        const socket = net.connect(port, host)
        socket.once('connect', () => {
          socket.destroy()
          resolve()
        })
        socket.once('error', reject)
        socket.setTimeout(1000, () => {
          socket.destroy()
          reject(new Error('Connection timeout'))
        })
      })
      return // Port is ready
    } catch {
      // Not ready yet, wait and retry
      await sleep(100)
    }
  }

  throw new Error(`Timeout waiting for port ${port} to be ready after ${timeoutMs}ms`)
}

/**
 * Creates a wire protocol proxy cluster for testing.
 *
 * This spawns a real Bun CLI proxy process and returns a KafkaJS client
 * configured to connect to it. The proxy translates Kafka wire protocol
 * requests to KafkaLake HTTP API calls.
 *
 * @param options - Optional configuration for the proxy
 * @returns Promise resolving to proxy cluster configuration
 *
 * @example
 * ```typescript
 * const { kafka, proxy, httpServer, cleanup } = await createProxyCluster()
 *
 * try {
 *   const producer = kafka.producer()
 *   await producer.connect()
 *   await producer.send({
 *     topic: 'test-topic',
 *     messages: [{ value: 'hello' }]
 *   })
 * } finally {
 *   await cleanup()
 * }
 * ```
 */
export async function createProxyCluster(
  options?: {
    /** Port for the proxy to listen on (default: random available port) */
    port?: number
    /** Enable verbose logging for the proxy */
    verbose?: boolean
    /** Timeout for waiting for the proxy to be ready (default: 30000ms) */
    startupTimeout?: number
  }
): Promise<ProxyCluster> {
  const host = '127.0.0.1'
  const port = options?.port ?? await getAvailablePort()
  const verbose = options?.verbose ?? false
  const startupTimeout = options?.startupTimeout ?? 30000

  // Start the mock HTTP server first
  const httpServer = createMockHttpServer()
  await httpServer.start()

  // Spawn the real Bun CLI proxy
  const cliPath = path.resolve(__dirname, '../../dist/cli/index.js')

  // Build command arguments
  const args = [
    cliPath,
    'proxy',
    '--target', httpServer.url,
    '--port', String(port),
    '--host', host,
  ]

  if (verbose) {
    args.push('--verbose')
  }

  const proxyProcess = spawn('bun', args, {
    stdio: verbose ? 'inherit' : 'pipe',
    env: { ...process.env },
    detached: false,
  })

  // Collect stderr for debugging if process fails
  let stderrOutput = ''
  if (proxyProcess.stderr) {
    proxyProcess.stderr.on('data', (data) => {
      stderrOutput += data.toString()
    })
  }

  // Wait for the process to either exit with an error or start listening
  const processStarted = new Promise<void>((resolve, reject) => {
    proxyProcess.once('error', (err) => {
      reject(new Error(`Failed to spawn proxy process: ${err.message}`))
    })

    proxyProcess.once('exit', (code) => {
      if (code !== null && code !== 0) {
        reject(new Error(`Proxy process exited with code ${code}\nStderr: ${stderrOutput}`))
      }
    })

    // Give the process a moment to start
    setTimeout(resolve, 500)
  })

  // Wait for the process to start
  await processStarted

  // Wait for the proxy to be ready (listening on the port)
  try {
    await waitForPort(port, host, startupTimeout)
  } catch (err) {
    // Kill the process if it didn't start properly
    proxyProcess.kill('SIGTERM')
    await httpServer.stop()
    throw new Error(`Proxy failed to start: ${(err as Error).message}\nStderr: ${stderrOutput}`)
  }

  // Create the proxy server handle
  const proxy: ProxyServer = {
    host,
    port,
    brokerAddress: () => `${host}:${port}`,
    process: proxyProcess,
    stop: async () => {
      return new Promise<void>((resolve) => {
        const timeout = setTimeout(() => {
          proxyProcess.kill('SIGKILL')
          resolve()
        }, 5000)

        proxyProcess.once('exit', () => {
          clearTimeout(timeout)
          resolve()
        })

        proxyProcess.kill('SIGTERM')
      })
    },
  }

  // Import KafkaJS dynamically to avoid requiring it at module load time
  let KafkaJS: typeof import('kafkajs')
  try {
    KafkaJS = await import('kafkajs')
  } catch {
    await proxy.stop()
    await httpServer.stop()
    throw new Error(
      'KafkaJS is not installed. Install it with: npm install kafkajs'
    )
  }

  // Create KafkaJS client configured to connect to the proxy
  const kafka = new KafkaJS.Kafka({
    clientId: `kafkalake-test-${uniqueTestId()}`,
    brokers: [proxy.brokerAddress()],
    // Disable SSL for local testing
    ssl: false,
    // Shorter timeouts for testing
    connectionTimeout: 10000,
    requestTimeout: 30000,
    // Reduce log noise in tests
    logLevel: KafkaJS.logLevel.WARN,
    retry: {
      retries: 3,
      initialRetryTime: 100,
      maxRetryTime: 1000,
    },
  }) as unknown as Kafka

  const cleanup = async (): Promise<void> => {
    await proxy.stop()
    await httpServer.stop()
  }

  return { kafka, proxy, httpServer, cleanup }
}

// ============================================================================
// Topic Helpers
// ============================================================================

/**
 * Creates a topic via the Kafka admin API.
 *
 * This helper creates a topic with the specified configuration through
 * the admin interface. It handles the full lifecycle of connecting,
 * creating the topic, and disconnecting.
 *
 * @param admin - KafkaJS Admin instance
 * @param topic - Topic name to create
 * @param partitions - Number of partitions (default: 1)
 * @param replicationFactor - Replication factor (default: 1, ignored by KafkaLake)
 *
 * @example
 * ```typescript
 * const admin = kafka.admin()
 * await createTopic(admin, 'my-topic', 3)
 * ```
 */
export async function createTopic(
  admin: Admin,
  topic: string,
  partitions: number = 1,
  replicationFactor: number = 1
): Promise<void> {
  await admin.connect()

  try {
    await admin.createTopics({
      topics: [
        {
          topic,
          numPartitions: partitions,
          replicationFactor,
        },
      ],
      waitForLeaders: true,
    })
  } finally {
    await admin.disconnect()
  }
}

/**
 * Creates a unique test topic name.
 *
 * Generates a topic name with a prefix and unique identifier to ensure
 * isolation between test runs.
 *
 * @param prefix - Topic name prefix (default: 'test-topic')
 * @returns Unique topic name
 *
 * @example
 * ```typescript
 * const topic = createTestTopicName('events')
 * // => 'events-a1b2c3d4'
 * ```
 */
export function createTestTopicName(prefix: string = 'test-topic'): string {
  return `${prefix}-${uniqueTestId()}`
}

// ============================================================================
// Message Generation Helpers
// ============================================================================

/**
 * Generates an array of test messages.
 *
 * Creates messages with configurable keys, values, and headers suitable
 * for testing Kafka producers and consumers.
 *
 * @param options - Message generation options
 * @returns Array of messages ready for producing
 *
 * @example Basic messages
 * ```typescript
 * const messages = generateMessages({ count: 10 })
 * await producer.send({ topic: 'test', messages })
 * ```
 *
 * @example Messages with custom prefix and headers
 * ```typescript
 * const messages = generateMessages({
 *   count: 5,
 *   prefix: 'order',
 *   withHeaders: true
 * })
 * ```
 */
export function generateMessages(options: GenerateMessagesOptions = {}): Message[] {
  const {
    count = 100,
    prefix = 'test',
    withKeys = true,
    withHeaders = false,
    partition,
  } = options

  const messages: Message[] = []

  for (let i = 0; i < count; i++) {
    const uniqueId = `${prefix}-${i}-${uniqueTestId()}`

    const message: Message = {
      value: JSON.stringify({
        id: uniqueId,
        index: i,
        timestamp: Date.now(),
        data: `Message ${i} for ${prefix}`,
      }),
    }

    if (withKeys) {
      message.key = `${prefix}-key-${i}`
    }

    if (withHeaders) {
      message.headers = {
        'x-correlation-id': uniqueId,
        'x-message-index': String(i),
        'x-test-prefix': prefix,
      }
    }

    if (partition !== undefined) {
      message.partition = partition
    }

    messages.push(message)
  }

  return messages
}

/**
 * Generates a single test message.
 *
 * Convenience wrapper around generateMessages for single message creation.
 *
 * @param prefix - Message prefix (default: 'test')
 * @param index - Message index (default: 0)
 * @returns Single message
 */
export function generateMessage(prefix: string = 'test', index: number = 0): Message {
  return generateMessages({ count: 1, prefix })[0]!
}

// ============================================================================
// Consumer Helpers
// ============================================================================

/**
 * Waits for a consumer to receive a specified number of messages.
 *
 * Polls a message buffer until the desired count is reached or timeout occurs.
 * This is useful for testing consumer scenarios where you need to wait for
 * all expected messages to be received.
 *
 * @param consumer - KafkaJS Consumer instance
 * @param count - Number of messages to wait for
 * @param timeout - Timeout in milliseconds (default: 30000)
 * @returns Promise resolving to array of consumed messages
 * @throws Error if timeout is reached before message count is satisfied
 *
 * @example
 * ```typescript
 * const messages: ConsumedMessage[] = []
 *
 * await consumer.run({
 *   eachMessage: async ({ topic, partition, message }) => {
 *     messages.push({ topic, partition, ...message })
 *   }
 * })
 *
 * const received = await waitForMessages(messages, { count: 10 })
 * expect(received).toHaveLength(10)
 * ```
 */
export async function waitForMessages(
  buffer: ConsumedMessage[],
  options: WaitForMessagesOptions
): Promise<ConsumedMessage[]> {
  const { count, timeout = 30000, interval = 100 } = options
  const startTime = Date.now()

  while (buffer.length < count) {
    if (Date.now() - startTime > timeout) {
      throw new Error(
        `Timeout waiting for messages. Expected ${count}, received ${buffer.length} after ${timeout}ms`
      )
    }
    await sleep(interval)
  }

  return buffer.slice(0, count)
}

/**
 * Waits for a consumer to join its consumer group.
 *
 * Monitors the consumer for the GROUP_JOIN event, which indicates successful
 * group membership. This is useful for ensuring the consumer is ready before
 * producing messages to be consumed.
 *
 * @param consumer - KafkaJS Consumer instance
 * @param options - Wait options including timeout
 * @returns Promise that resolves when consumer joins the group
 * @throws Error if timeout is reached or consumer crashes
 *
 * @example
 * ```typescript
 * const consumer = kafka.consumer({ groupId: 'test-group' })
 * await consumer.connect()
 * await consumer.subscribe({ topic: 'test-topic' })
 *
 * // Wait for group join before starting to produce
 * await waitForConsumerToJoinGroup(consumer)
 *
 * // Now safe to produce - consumer is ready to receive
 * await producer.send({ topic: 'test-topic', messages: [...] })
 * ```
 */
export async function waitForConsumerToJoinGroup(
  consumer: Consumer,
  options: WaitForConsumerToJoinGroupOptions = {}
): Promise<void> {
  const { timeout = 30000 } = options

  return new Promise<void>((resolve, reject) => {
    const timeoutId = setTimeout(() => {
      reject(new Error(`Timeout waiting for consumer to join group after ${timeout}ms`))
    }, timeout)

    // Listen for group join event
    consumer.on('consumer.group_join', () => {
      clearTimeout(timeoutId)
      resolve()
    })

    // Listen for crash event
    consumer.on('consumer.crash', ({ payload }) => {
      clearTimeout(timeoutId)
      reject(new Error(`Consumer crashed while joining group: ${payload.error?.message}`))
    })
  })
}

/**
 * Runs a consumer with eachMessage handler and collects messages.
 *
 * Convenience helper that sets up a consumer, subscribes to a topic,
 * and collects messages into a buffer.
 *
 * @param consumer - KafkaJS Consumer instance
 * @param topic - Topic to subscribe to
 * @param options - Configuration options
 * @returns Object with message buffer and stop function
 *
 * @example
 * ```typescript
 * const consumer = kafka.consumer({ groupId: 'test-group' })
 * await consumer.connect()
 *
 * const { messages, stop } = await runConsumerWithCollector(consumer, 'test-topic')
 *
 * // Produce some messages...
 *
 * // Wait for messages to be collected
 * await waitForMessages(messages, { count: 5 })
 *
 * // Clean up
 * await stop()
 * ```
 */
export async function runConsumerWithCollector(
  consumer: Consumer,
  topic: string,
  options?: {
    fromBeginning?: boolean
  }
): Promise<{ messages: ConsumedMessage[]; stop: () => Promise<void> }> {
  const messages: ConsumedMessage[] = []

  await consumer.subscribe({
    topic,
    fromBeginning: options?.fromBeginning ?? true,
  })

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      messages.push({
        topic,
        partition,
        key: message.key,
        value: message.value,
        headers: message.headers as Record<string, Buffer | undefined>,
        timestamp: message.timestamp,
        offset: message.offset,
      })
    },
  })

  const stop = async (): Promise<void> => {
    await consumer.stop()
    await consumer.disconnect()
  }

  return { messages, stop }
}

// ============================================================================
// Assertion Helpers
// ============================================================================

/**
 * Asserts that messages were received in order by offset.
 *
 * @param messages - Array of consumed messages to check
 * @throws Error if messages are out of order
 */
export function assertMessagesInOrder(messages: ConsumedMessage[]): void {
  for (let i = 1; i < messages.length; i++) {
    const prev = messages[i - 1]!
    const curr = messages[i]!

    // Same partition - check offset ordering
    if (prev.partition === curr.partition) {
      const prevOffset = BigInt(prev.offset)
      const currOffset = BigInt(curr.offset)

      if (currOffset <= prevOffset) {
        throw new Error(
          `Messages out of order in partition ${curr.partition}: ` +
          `offset ${prev.offset} followed by ${curr.offset}`
        )
      }
    }
  }
}

/**
 * Asserts that all messages have a specific key.
 *
 * @param messages - Array of consumed messages to check
 * @param expectedKey - Expected key value
 * @throws Error if any message has a different key
 */
export function assertAllMessagesHaveKey(
  messages: ConsumedMessage[],
  expectedKey: string
): void {
  for (const message of messages) {
    const key = message.key?.toString()
    if (key !== expectedKey) {
      throw new Error(
        `Expected message key "${expectedKey}", got "${key}" at offset ${message.offset}`
      )
    }
  }
}

/**
 * Asserts that messages are distributed across partitions.
 *
 * @param messages - Array of consumed messages to check
 * @param expectedPartitions - Number of partitions expected
 * @throws Error if messages are not distributed across all partitions
 */
export function assertMessagesDistributed(
  messages: ConsumedMessage[],
  expectedPartitions: number
): void {
  const partitions = new Set(messages.map((m) => m.partition))

  if (partitions.size < expectedPartitions) {
    throw new Error(
      `Expected messages distributed across ${expectedPartitions} partitions, ` +
      `but only found ${partitions.size}: ${Array.from(partitions).join(', ')}`
    )
  }
}

// ============================================================================
// Utility Functions
// ============================================================================

/**
 * Sleep for a specified duration.
 *
 * @param ms - Duration in milliseconds
 * @returns Promise that resolves after the delay
 */
export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

/**
 * Retry a function with exponential backoff.
 *
 * @param fn - Function to retry
 * @param options - Retry options
 * @returns Promise resolving to function result
 */
export async function retryWithBackoff<T>(
  fn: () => Promise<T>,
  options?: {
    maxRetries?: number
    initialDelay?: number
    maxDelay?: number
    factor?: number
  }
): Promise<T> {
  const {
    maxRetries = 5,
    initialDelay = 100,
    maxDelay = 5000,
    factor = 2,
  } = options ?? {}

  let delay = initialDelay
  let lastError: Error | undefined

  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      return await fn()
    } catch (error) {
      lastError = error instanceof Error ? error : new Error(String(error))

      if (attempt === maxRetries) {
        break
      }

      await sleep(delay)
      delay = Math.min(delay * factor, maxDelay)
    }
  }

  throw lastError ?? new Error('Max retries exceeded')
}

/**
 * Creates a unique consumer group ID for testing.
 *
 * @param prefix - Group ID prefix (default: 'test-group')
 * @returns Unique consumer group ID
 */
export function createTestGroupId(prefix: string = 'test-group'): string {
  return `${prefix}-${uniqueTestId()}`
}

/**
 * Secure random string generator.
 *
 * Generates a cryptographically secure random string for use in tests.
 *
 * @param length - Length of the string (default: 16)
 * @returns Random hex string
 */
export function secureRandom(length: number = 16): string {
  const bytes = new Uint8Array(Math.ceil(length / 2))
  crypto.getRandomValues(bytes)
  return Array.from(bytes)
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('')
    .slice(0, length)
}
