/**
 * Centralized test utilities for KafkaLake tests
 *
 * Provides common helpers for creating test topics, cleanup, async polling,
 * fetch mocking, and test data generation.
 */

import * as fs from 'node:fs'
import * as path from 'node:path'
import * as os from 'node:os'
import type { KafkaLakeMessage, KafkaLakeOptions, ProduceMessage, QueryFilter } from '../../src/types.js'
import { toOffset, toTimestampNs, toPartitionId } from '../../src/types/branded-types.js'
import { KafkaLakeClient } from '../../src/client/index.js'
import { matchesMessageFilter } from '../../src/utils/filter-utils.js'
import { uniqueTestId } from './unique-id.js'

// Re-export uniqueTestId so consumers of test-utils get it too
export { uniqueTestId }

// ============================================================================
// Topic Utilities
// ============================================================================

/**
 * Creates a unique topic name for testing.
 *
 * Generates a topic name with a prefix and a random suffix to ensure
 * uniqueness across test runs and parallel test execution.
 *
 * @param prefix - Optional prefix for the topic name (default: 'test')
 * @returns A unique topic name string
 *
 * @example
 * ```typescript
 * const topic = createTestTopic()
 * // => 'test-a1b2c3d4'
 *
 * const topic = createTestTopic('events')
 * // => 'events-x9y8z7w6'
 * ```
 */
export function createTestTopic(prefix = 'test'): string {
  return `${prefix}-${uniqueTestId()}`
}

/**
 * Creates a unique test directory path.
 *
 * Generates a path in the OS temp directory for isolated test file storage.
 * Does not create the directory - caller should use fs.mkdirSync if needed.
 *
 * @param prefix - Optional prefix for the directory name (default: 'kafkalake-test')
 * @returns A unique directory path string
 *
 * @example
 * ```typescript
 * const testDir = createTestDir()
 * fs.mkdirSync(testDir, { recursive: true })
 * // Use testDir for test files...
 * cleanupTestDir(testDir)
 * ```
 */
export function createTestDir(prefix = 'kafkalake-test'): string {
  return path.join(os.tmpdir(), `${prefix}-${uniqueTestId()}`)
}

// ============================================================================
// Cleanup Utilities
// ============================================================================

/**
 * Cleans up a test directory and all its contents.
 *
 * Safely removes a directory and all files within it. Does nothing if the
 * directory doesn't exist. Useful for afterEach/afterAll cleanup hooks.
 *
 * @param dirPath - Path to the directory to clean up
 *
 * @example
 * ```typescript
 * let testDir: string
 *
 * beforeEach(() => {
 *   testDir = createTestDir()
 *   fs.mkdirSync(testDir, { recursive: true })
 * })
 *
 * afterEach(() => {
 *   cleanupTestDir(testDir)
 * })
 * ```
 */
export function cleanupTestDir(dirPath: string): void {
  if (dirPath && fs.existsSync(dirPath)) {
    fs.rmSync(dirPath, { recursive: true, force: true })
  }
}

/**
 * Cleans up multiple test directories.
 *
 * @param dirPaths - Array of directory paths to clean up
 *
 * @example
 * ```typescript
 * afterAll(() => {
 *   cleanupTestDirs([testDir1, testDir2, testDir3])
 * })
 * ```
 */
export function cleanupTestDirs(dirPaths: string[]): void {
  for (const dirPath of dirPaths) {
    cleanupTestDir(dirPath)
  }
}

// ============================================================================
// Async Utilities
// ============================================================================

/**
 * Options for the waitFor utility.
 */
export interface WaitForOptions {
  /** Timeout in milliseconds (default: 5000) */
  timeout?: number
  /** Polling interval in milliseconds (default: 100) */
  interval?: number
  /** Error message if timeout is reached */
  timeoutMessage?: string
}

/**
 * Waits for a condition to become true using polling.
 *
 * Repeatedly calls the predicate function until it returns true or a truthy
 * value, or until the timeout is reached. Useful for testing async operations
 * that don't have a direct await mechanism.
 *
 * @param predicate - Function that returns true (or truthy value) when condition is met
 * @param options - Configuration options for timeout and polling interval
 * @returns The truthy value returned by the predicate
 * @throws Error if timeout is reached before predicate returns truthy
 *
 * @example Basic boolean condition
 * ```typescript
 * let ready = false
 * setTimeout(() => { ready = true }, 500)
 *
 * await waitFor(() => ready)
 * // Continues after 500ms when ready becomes true
 * ```
 *
 * @example Waiting for a specific value
 * ```typescript
 * const messages: Message[] = []
 *
 * await waitFor(() => messages.length >= 5, {
 *   timeout: 10000,
 *   interval: 200,
 *   timeoutMessage: 'Expected at least 5 messages'
 * })
 * ```
 *
 * @example Returning a value
 * ```typescript
 * const result = await waitFor(async () => {
 *   const response = await fetch('/status')
 *   const data = await response.json()
 *   return data.status === 'ready' ? data : null
 * })
 * // result contains the data object once status is 'ready'
 * ```
 */
export async function waitFor<T>(
  predicate: () => T | Promise<T>,
  options: WaitForOptions = {}
): Promise<NonNullable<T>> {
  const { timeout = 5000, interval = 100, timeoutMessage } = options
  const startTime = Date.now()

  while (Date.now() - startTime < timeout) {
    try {
      const result = await predicate()
      if (result) {
        return result as NonNullable<T>
      }
    } catch {
      // Predicate threw an error, continue polling
    }
    await sleep(interval)
  }

  const message = timeoutMessage || `waitFor timed out after ${timeout}ms`
  throw new Error(message)
}

/**
 * Sleeps for the specified duration.
 *
 * Simple promise-based delay utility.
 *
 * @param ms - Duration in milliseconds
 * @returns Promise that resolves after the delay
 *
 * @example
 * ```typescript
 * await sleep(1000) // Wait 1 second
 * ```
 */
export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

// ============================================================================
// Fetch Mocking Utilities
// ============================================================================

/**
 * Mock response configuration.
 */
export interface MockResponseConfig {
  /** HTTP status code (default: 200) */
  status?: number
  /** Response headers */
  headers?: Record<string, string>
  /** Response body (will be JSON stringified if object) */
  body?: unknown
  /** Delay before responding in milliseconds */
  delay?: number
  /** Throw an error instead of returning a response */
  error?: Error
}

/**
 * Mock fetch call record.
 */
export interface MockFetchCall {
  /** Request URL */
  url: string
  /** Request init options */
  init?: RequestInit
  /** Timestamp when the call was made */
  timestamp: number
}

/**
 * Mock fetch state and controls.
 */
export interface MockFetch {
  /** The mock fetch function to use as a replacement */
  fetch: typeof globalThis.fetch
  /** Recorded calls made to the mock */
  calls: MockFetchCall[]
  /** Add a response for a specific URL pattern */
  addResponse: (urlPattern: string | RegExp, config: MockResponseConfig) => void
  /** Set a default response for unmatched URLs */
  setDefaultResponse: (config: MockResponseConfig) => void
  /** Clear all recorded calls */
  clearCalls: () => void
  /** Reset all responses */
  reset: () => void
}

/**
 * Creates a mock fetch function for testing HTTP requests.
 *
 * Provides a configurable mock that can return different responses based on
 * URL patterns, record all calls for assertions, and simulate errors/delays.
 *
 * @returns MockFetch object with the mock function and control methods
 *
 * @example Basic usage
 * ```typescript
 * const mock = mockFetch()
 *
 * mock.addResponse('/api/topics', {
 *   status: 200,
 *   body: { topics: ['events', 'logs'] }
 * })
 *
 * const response = await mock.fetch('/api/topics')
 * const data = await response.json()
 * // data = { topics: ['events', 'logs'] }
 *
 * expect(mock.calls).toHaveLength(1)
 * expect(mock.calls[0].url).toBe('/api/topics')
 * ```
 *
 * @example Pattern matching and delays
 * ```typescript
 * const mock = mockFetch()
 *
 * mock.addResponse(/\/api\/messages\/\d+/, {
 *   status: 200,
 *   body: { id: 1, content: 'Hello' },
 *   delay: 100
 * })
 *
 * mock.setDefaultResponse({ status: 404, body: { error: 'Not found' } })
 * ```
 *
 * @example Simulating errors
 * ```typescript
 * const mock = mockFetch()
 *
 * mock.addResponse('/api/fail', {
 *   error: new Error('Network error')
 * })
 *
 * await expect(mock.fetch('/api/fail')).rejects.toThrow('Network error')
 * ```
 */
export function mockFetch(): MockFetch {
  const responses = new Map<string | RegExp, MockResponseConfig>()
  let defaultResponse: MockResponseConfig = { status: 200, body: {} }
  const calls: MockFetchCall[] = []

  const findResponse = (url: string): MockResponseConfig => {
    for (const [pattern, config] of responses) {
      if (typeof pattern === 'string') {
        if (url === pattern || url.includes(pattern)) {
          return config
        }
      } else if (pattern.test(url)) {
        return config
      }
    }
    return defaultResponse
  }

  const mockFetchFn = async (
    input: RequestInfo | URL,
    init?: RequestInit
  ): Promise<Response> => {
    const url = typeof input === 'string' ? input : input.toString()

    calls.push({
      url,
      init,
      timestamp: Date.now(),
    })

    const config = findResponse(url)

    if (config.delay) {
      await sleep(config.delay)
    }

    if (config.error) {
      throw config.error
    }

    const body =
      typeof config.body === 'string'
        ? config.body
        : JSON.stringify(config.body ?? {})

    return new Response(body, {
      status: config.status ?? 200,
      headers: {
        'Content-Type': 'application/json',
        ...config.headers,
      },
    })
  }

  return {
    fetch: mockFetchFn,
    calls,
    addResponse: (urlPattern: string | RegExp, config: MockResponseConfig) => {
      responses.set(urlPattern, config)
    },
    setDefaultResponse: (config: MockResponseConfig) => {
      defaultResponse = config
    },
    clearCalls: () => {
      calls.length = 0
    },
    reset: () => {
      responses.clear()
      calls.length = 0
      defaultResponse = { status: 200, body: {} }
    },
  }
}

// ============================================================================
// Test Data Generation
// ============================================================================

/**
 * Options for generating test messages.
 */
export interface CreateTestMessagesOptions<T = Record<string, unknown>> {
  /** Number of messages to generate (default: 10) */
  count?: number
  /** Starting offset (default: 0n) */
  startOffset?: bigint
  /** Partition ID (default: 0) */
  partition?: number
  /** Base timestamp in milliseconds (default: Date.now()) */
  baseTimestamp?: number
  /** Generate message key (receives index) */
  keyGenerator?: (index: number) => string | number | Uint8Array | undefined
  /** Generate message value (receives index) */
  valueGenerator?: (index: number) => T
  /** Generate headers (receives index) */
  headersGenerator?: (index: number) => Record<string, string> | undefined
}

/**
 * Creates an array of test messages with realistic metadata.
 *
 * Generates KafkaLakeMessage objects with sequential offsets, timestamps,
 * and customizable payloads. Useful for testing message processing, filtering,
 * and storage operations.
 *
 * @param options - Configuration for message generation
 * @returns Array of KafkaLakeMessage objects
 *
 * @example Generate default messages
 * ```typescript
 * const messages = createTestMessages({ count: 5 })
 * // [
 * //   { _offset: 0n, _ts: ..., _partition: 0, _value: { index: 0 } },
 * //   { _offset: 1n, _ts: ..., _partition: 0, _value: { index: 1 } },
 * //   ...
 * // ]
 * ```
 *
 * @example Custom value generator
 * ```typescript
 * interface OrderEvent {
 *   orderId: string
 *   amount: number
 * }
 *
 * const messages = createTestMessages<OrderEvent>({
 *   count: 3,
 *   valueGenerator: (i) => ({
 *     orderId: `ORD-${i}`,
 *     amount: (i + 1) * 100
 *   }),
 *   keyGenerator: (i) => `customer-${i % 2}`
 * })
 * ```
 *
 * @example With headers
 * ```typescript
 * const messages = createTestMessages({
 *   count: 2,
 *   headersGenerator: (i) => ({
 *     'trace-id': `trace-${i}`,
 *     'content-type': 'application/json'
 *   })
 * })
 * ```
 */
export function createTestMessages<T = Record<string, unknown>>(
  options: CreateTestMessagesOptions<T> = {}
): KafkaLakeMessage<T>[] {
  const {
    count = 10,
    startOffset = 0n,
    partition = 0,
    baseTimestamp = Date.now(),
    keyGenerator,
    valueGenerator = (i) => ({ index: i } as unknown as T),
    headersGenerator,
  } = options

  const messages: KafkaLakeMessage<T>[] = []

  for (let i = 0; i < count; i++) {
    const message: KafkaLakeMessage<T> = {
      _offset: toOffset(startOffset + BigInt(i)),
      _ts: toTimestampNs(BigInt(baseTimestamp + i) * 1_000_000n), // Convert to nanoseconds
      _partition: toPartitionId(partition),
      _value: valueGenerator(i),
    }

    if (keyGenerator) {
      const key = keyGenerator(i)
      if (key !== undefined) {
        message._key = key
      }
    }

    if (headersGenerator) {
      const headers = headersGenerator(i)
      if (headers) {
        message._headers = headers
      }
    }

    messages.push(message)
  }

  return messages
}

/**
 * Creates an array of produce messages (without offset/timestamp).
 *
 * Generates ProduceMessage objects suitable for use with produce() or produceMany().
 *
 * @param options - Configuration for message generation
 * @returns Array of ProduceMessage objects
 *
 * @example Generate produce messages
 * ```typescript
 * const messages = createProduceMessages({
 *   count: 5,
 *   valueGenerator: (i) => ({ event: `event-${i}` })
 * })
 *
 * await kafka.produceMany('events', messages)
 * ```
 */
export function createProduceMessages<T = Record<string, unknown>>(
  options: Omit<CreateTestMessagesOptions<T>, 'startOffset' | 'partition' | 'baseTimestamp'> = {}
): ProduceMessage<T>[] {
  const {
    count = 10,
    keyGenerator,
    valueGenerator = (i) => ({ index: i } as unknown as T),
    headersGenerator,
  } = options

  const messages: ProduceMessage<T>[] = []

  for (let i = 0; i < count; i++) {
    const message: ProduceMessage<T> = {
      value: valueGenerator(i),
    }

    if (keyGenerator) {
      const key = keyGenerator(i)
      if (key !== undefined) {
        message.key = key
      }
    }

    if (headersGenerator) {
      const headers = headersGenerator(i)
      if (headers) {
        message.headers = headers
      }
    }

    messages.push(message)
  }

  return messages
}

// ============================================================================
// Assertion Helpers
// ============================================================================

/**
 * Collects all items from an async iterable into an array.
 *
 * Useful for testing async generators and iterables.
 *
 * @param iterable - The async iterable to collect
 * @param limit - Optional limit on items to collect
 * @returns Array of all collected items
 *
 * @example
 * ```typescript
 * const messages = await collectAsync(kafka.find('events', { type: 'click' }))
 * expect(messages).toHaveLength(10)
 * ```
 *
 * @example With limit
 * ```typescript
 * const first5 = await collectAsync(kafka.consume('events'), 5)
 * expect(first5).toHaveLength(5)
 * ```
 */
export async function collectAsync<T>(
  iterable: AsyncIterable<T>,
  limit?: number
): Promise<T[]> {
  const items: T[] = []

  for await (const item of iterable) {
    items.push(item)
    if (limit !== undefined && items.length >= limit) {
      break
    }
  }

  return items
}

/**
 * Creates a deferred promise that can be resolved/rejected externally.
 *
 * Useful for coordinating async test flows and implementing test timeouts.
 *
 * @returns Object with promise and resolve/reject functions
 *
 * @example
 * ```typescript
 * const deferred = createDeferred<string>()
 *
 * // In some async operation:
 * setTimeout(() => deferred.resolve('done'), 100)
 *
 * // Wait for resolution:
 * const result = await deferred.promise
 * expect(result).toBe('done')
 * ```
 *
 * @example With rejection
 * ```typescript
 * const deferred = createDeferred<void>()
 *
 * setTimeout(() => deferred.reject(new Error('timeout')), 1000)
 *
 * await expect(deferred.promise).rejects.toThrow('timeout')
 * ```
 */
export function createDeferred<T = void>(): {
  promise: Promise<T>
  resolve: (value: T) => void
  reject: (reason?: unknown) => void
} {
  let resolve!: (value: T) => void
  let reject!: (reason?: unknown) => void

  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })

  return { promise, resolve, reject }
}

// ============================================================================
// Mock Client Factory
// ============================================================================

/**
 * Creates a mock KafkaLakeClient for testing.
 *
 * Returns a fully functional local-mode client with sensible defaults.
 * The client uses a unique temporary directory to avoid conflicts between tests.
 * Override any KafkaLakeOptions via the `overrides` parameter.
 *
 * @param overrides - Optional partial KafkaLakeOptions to customize the client
 * @returns A KafkaLakeClient instance configured for local testing
 *
 * @example Basic usage
 * ```typescript
 * const client = createMockClient()
 * await client.produce('events', { action: 'click' })
 * ```
 *
 * @example With custom local path
 * ```typescript
 * const client = createMockClient({ localPath: '/tmp/my-test' })
 * ```
 *
 * @example With endpoint override
 * ```typescript
 * const client = createMockClient({
 *   endpoint: 'http://localhost:8787',
 *   apiKey: 'test-key',
 * })
 * ```
 */
export function createMockClient(overrides?: Partial<KafkaLakeOptions>): KafkaLakeClient {
  const localPath = overrides?.localPath ?? createTestDir('mock-client')
  fs.mkdirSync(localPath, { recursive: true })

  return new KafkaLakeClient({
    localPath,
    ...overrides,
  })
}

// ============================================================================
// Batch Message Factory
// ============================================================================

/**
 * Options for creating batch messages.
 */
export interface CreateBatchMessagesOptions {
  /** Topic name to associate with messages (default: 'test-topic') */
  topic?: string
  /** Function to generate message keys by index (default: undefined, no keys) */
  keyPattern?: (i: number) => string
  /** Function to generate message values by index (default: `{ index: i, topic }`) */
  valuePattern?: (i: number) => unknown
  /** Whether to include headers on each message (default: false) */
  withHeaders?: boolean
}

/**
 * Creates N produce messages with customizable patterns.
 *
 * Generates an array of ProduceMessage objects suitable for `produceMany()`.
 * Each message can have keys, values, and headers generated by pattern functions.
 *
 * @param count - Number of messages to generate
 * @param options - Configuration for message generation patterns
 * @returns Array of ProduceMessage objects
 *
 * @example Generate simple batch
 * ```typescript
 * const messages = createBatchMessages(100)
 * await client.produceMany('events', messages)
 * ```
 *
 * @example With key pattern for partition routing
 * ```typescript
 * const messages = createBatchMessages(50, {
 *   keyPattern: (i) => `user-${i % 10}`,
 *   valuePattern: (i) => ({ userId: `user-${i % 10}`, action: 'click', count: i }),
 * })
 * ```
 *
 * @example With headers
 * ```typescript
 * const messages = createBatchMessages(20, {
 *   topic: 'orders',
 *   withHeaders: true,
 *   valuePattern: (i) => ({ orderId: `ORD-${i}`, amount: (i + 1) * 10 }),
 * })
 * // Each message will have headers: { 'x-test-index': '0', 'x-test-topic': 'orders' }
 * ```
 */
export function createBatchMessages(
  count: number,
  options: CreateBatchMessagesOptions = {}
): ProduceMessage[] {
  const {
    topic = 'test-topic',
    keyPattern,
    valuePattern = (i: number) => ({ index: i, topic }),
    withHeaders = false,
  } = options

  const messages: ProduceMessage[] = []

  for (let i = 0; i < count; i++) {
    const message: ProduceMessage = {
      value: valuePattern(i),
    }

    if (keyPattern) {
      message.key = keyPattern(i)
    }

    if (withHeaders) {
      message.headers = {
        'x-test-index': String(i),
        'x-test-topic': topic,
      }
    }

    messages.push(message)
  }

  return messages
}

// ============================================================================
// Consumer Group Factory
// ============================================================================

/**
 * Options for creating a test consumer group setup.
 */
export interface CreateTestConsumerGroupOptions {
  /** Consumer group ID (default: auto-generated unique ID) */
  groupId?: string
  /** Topics for the consumer group to subscribe to (default: ['test-topic']) */
  topics?: string[]
  /** Number of member IDs to generate (default: 3) */
  memberCount?: number
}

/**
 * Creates a test consumer group setup with generated member IDs.
 *
 * Returns a group configuration object with a unique group ID and an array
 * of member IDs. This does not actually register consumers; it provides
 * test data for consumer group testing scenarios.
 *
 * @param options - Configuration for the consumer group setup
 * @returns Object containing groupId, topics, and member IDs
 *
 * @example Basic consumer group
 * ```typescript
 * const group = createTestConsumerGroup()
 * // {
 * //   groupId: 'test-group-1706745600000-a1b2c3',
 * //   topics: ['test-topic'],
 * //   members: ['member-0-x9y8z7', 'member-1-w6v5u4', 'member-2-t3s2r1']
 * // }
 * ```
 *
 * @example Custom configuration
 * ```typescript
 * const group = createTestConsumerGroup({
 *   groupId: 'order-processors',
 *   topics: ['orders', 'payments'],
 *   memberCount: 5,
 * })
 *
 * // Use with consumer creation
 * const consumer = client.consumer({
 *   groupId: group.groupId,
 *   topics: group.topics,
 * })
 * ```
 *
 * @example Single-member group
 * ```typescript
 * const group = createTestConsumerGroup({ memberCount: 1 })
 * expect(group.members).toHaveLength(1)
 * ```
 */
export function createTestConsumerGroup(options: CreateTestConsumerGroupOptions = {}): {
  groupId: string
  topics: string[]
  members: string[]
} {
  const {
    groupId = createTestTopic('test-group'),
    topics = ['test-topic'],
    memberCount = 3,
  } = options

  const members: string[] = []
  for (let i = 0; i < memberCount; i++) {
    const random = Math.random().toString(36).slice(2, 8)
    members.push(`member-${i}-${random}`)
  }

  return { groupId, topics, members }
}

// ============================================================================
// Message Assertion Helpers
// ============================================================================

/**
 * Asserts that messages are ordered by offset (ascending).
 *
 * Verifies that each message's `_offset` is strictly greater than the previous
 * message's `_offset`. Throws an assertion error if any message is out of order.
 * Empty arrays and single-element arrays pass trivially.
 *
 * @param messages - Array of KafkaLakeMessage objects to check
 * @throws Error if messages are not in ascending offset order
 *
 * @example Basic usage in a test
 * ```typescript
 * const messages = await collectAsync(client.find('events'))
 * assertOrderedByOffset(messages)
 * ```
 *
 * @example After consuming from a partition
 * ```typescript
 * const messages: KafkaLakeMessage[] = []
 * for await (const msg of topic.consume({ groupId: 'test' })) {
 *   messages.push(msg)
 *   if (messages.length >= 100) break
 * }
 * assertOrderedByOffset(messages)
 * ```
 *
 * @example Detects out-of-order offsets
 * ```typescript
 * const outOfOrder = [
 *   { _offset: 2n, ... },
 *   { _offset: 1n, ... },  // <-- out of order
 * ]
 * assertOrderedByOffset(outOfOrder) // throws!
 * ```
 */
export function assertOrderedByOffset(messages: KafkaLakeMessage[]): void {
  for (let i = 1; i < messages.length; i++) {
    const prev = messages[i - 1]!
    const curr = messages[i]!

    if (curr._offset <= prev._offset) {
      throw new Error(
        `Messages not ordered by offset: message at index ${i} has offset ${curr._offset}, ` +
        `but previous message at index ${i - 1} has offset ${prev._offset}`
      )
    }
  }
}

/**
 * Asserts that all messages match a given query filter.
 *
 * Checks every message against a MongoDB-style query filter using the same
 * filter matching logic that KafkaLake uses internally. Throws an assertion
 * error on the first non-matching message, including its index and offset
 * for easy debugging.
 *
 * Supports filtering on both system fields (`_offset`, `_ts`, `_partition`, `_key`)
 * and value fields (any field in `message._value`).
 *
 * @param messages - Array of KafkaLakeMessage objects to check
 * @param filter - MongoDB-style query filter that all messages should match
 * @throws Error if any message does not match the filter
 *
 * @example Filter by value field
 * ```typescript
 * const clicks = await collectAsync(client.find('events', { action: 'click' }))
 * assertAllMatch(clicks, { action: 'click' })
 * ```
 *
 * @example Filter by system field
 * ```typescript
 * const partZero = await collectAsync(client.find('events', { _partition: 0 }))
 * assertAllMatch(partZero, { _partition: 0 })
 * ```
 *
 * @example Comparison operators
 * ```typescript
 * const recent = await collectAsync(client.find('events', { _offset: { $gte: 100n } }))
 * assertAllMatch(recent, { _offset: { $gte: 100n } })
 * ```
 *
 * @example Combined value and system filters
 * ```typescript
 * const messages = await collectAsync(
 *   client.find('events', { action: 'click', _partition: 0 })
 * )
 * assertAllMatch(messages, { action: 'click', _partition: 0 })
 * ```
 */
export function assertAllMatch(messages: KafkaLakeMessage[], filter: QueryFilter): void {
  for (let i = 0; i < messages.length; i++) {
    const msg = messages[i]!

    if (!matchesMessageFilter(msg, filter)) {
      throw new Error(
        `Message at index ${i} (offset ${msg._offset}) does not match filter: ` +
        `${JSON.stringify(filter, (_, v) => typeof v === 'bigint' ? v.toString() + 'n' : v)}`
      )
    }
  }
}

// ============================================================================
// Re-exports from bigint-json.ts (works in both Node.js and Workers)
// ============================================================================

export { parseJsonWithBigInt, parseJsonStringWithBigInt } from './bigint-json.js'
