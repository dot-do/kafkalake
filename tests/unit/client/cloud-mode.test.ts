/**
 * Cloud mode operation tests
 *
 * Tests for cloud mode (Durable Objects) and remote mode (HTTP API) operations
 * including produceToCloud, findFromCloud, createRemoteConsumeIterator,
 * and SSE streaming reconnection logic.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import {
  produceToCloud,
  produceManyToCloudPartitioned,
  produceToRemote,
  hashCode,
  getPartitionForKey,
} from '../../../src/client/produce-client.js'
import {
  findFromCloud,
  findFromRemote,
  sqlFromCloud,
} from '../../../src/client/query-client.js'
import {
  createRemoteConsumeIterator,
  handleRemoteFetch,
} from '../../../src/client/consume-client.js'
import {
  parseSSEMessage,
  streamFromSSE,
} from '../../../src/client/streaming-client.js'
import {
  ProducerError,
  QueryError,
  ConsumerError,
  StreamingError,
  SSEParseError,
  SSEMessageTooLargeError,
} from '../../../src/errors.js'

// =============================================================================
// TRACKABLE IMPLEMENTATIONS
// =============================================================================

/**
 * A trackable stub that records fetch calls
 */
interface TrackableStub {
  fetch: (req: Request) => Promise<Response>
  calls: Request[]
}

/**
 * A trackable Durable Object namespace that records all method calls
 */
interface TrackableDONamespace {
  idFromName: (name: string) => { name: string }
  get: (id: { name: string }) => TrackableStub
  calls: { idFromName: string[]; get: Array<{ name: string }> }
}

/**
 * Creates a trackable Durable Object namespace
 */
function createTrackableDONamespace(
  stubHandler: (req: Request) => Response | Promise<Response>
): TrackableDONamespace {
  const calls = { idFromName: [] as string[], get: [] as Array<{ name: string }> }
  const stubCalls: Request[] = []

  const stub: TrackableStub = {
    fetch: async (req: Request) => {
      stubCalls.push(req)
      return stubHandler(req)
    },
    calls: stubCalls,
  }

  return {
    idFromName: (name: string) => {
      calls.idFromName.push(name)
      return { name }
    },
    get: (id: { name: string }) => {
      calls.get.push(id)
      return stub
    },
    calls,
  }
}

/**
 * Creates a trackable Durable Object namespace with per-partition stubs
 */
function createTrackableDONamespaceWithPerPartitionStubs(
  stubHandlerFactory: (partitionKey: string) => (req: Request) => Response | Promise<Response>
): TrackableDONamespace & { stubs: Map<string, TrackableStub> } {
  const calls = { idFromName: [] as string[], get: [] as Array<{ name: string }> }
  const stubs = new Map<string, TrackableStub>()

  return {
    idFromName: (name: string) => {
      calls.idFromName.push(name)
      return { name }
    },
    get: (id: { name: string }) => {
      calls.get.push(id)
      if (!stubs.has(id.name)) {
        const stubCalls: Request[] = []
        const handler = stubHandlerFactory(id.name)
        stubs.set(id.name, {
          fetch: async (req: Request) => {
            stubCalls.push(req)
            return handler(req)
          },
          calls: stubCalls,
        })
      }
      return stubs.get(id.name)!
    },
    calls,
    stubs,
  }
}

/**
 * A trackable fetch function that records all calls
 */
interface TrackableFetch {
  (input: string | URL | Request, init?: RequestInit): Promise<Response>
  calls: Array<{ input: string | URL | Request; init?: RequestInit }>
}

/**
 * Creates a trackable fetch function
 */
function createTrackableFetch(
  handler: (input: string | URL | Request, init?: RequestInit) => Response | Promise<Response>
): TrackableFetch {
  const calls: Array<{ input: string | URL | Request; init?: RequestInit }> = []

  const trackableFetch = async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    calls.push({ input, init })
    return handler(input, init)
  }

  trackableFetch.calls = calls
  return trackableFetch
}

// =============================================================================
// MOCK HELPERS
// =============================================================================

/**
 * Creates a mock Cloudflare Durable Object namespace (PARTITION binding)
 * that simulates PartitionDO fetch responses.
 */
function createMockBindings(fetchHandler?: (request: Request) => Promise<Response>) {
  const defaultHandler = async (request: Request): Promise<Response> => {
    const url = new URL(request.url)
    const body = await request.json() as Record<string, unknown>

    if (url.pathname === '/produce') {
      const messages = body.messages as unknown[]
      const offsets = messages.map((_, i) => String(i))
      return Response.json({ offsets })
    }

    if (url.pathname === '/find') {
      return Response.json({ messages: [] })
    }

    if (url.pathname === '/query') {
      return Response.json({ rows: [] })
    }

    return new Response('Not Found', { status: 404 })
  }

  const handler = fetchHandler ?? defaultHandler
  const namespace = createTrackableDONamespace(handler)

  return {
    bindings: { PARTITION: namespace } as unknown as NonNullable<import('../../../src/types.js').KafkaLakeOptions['bindings']>,
    namespace,
    stub: { calls: [] as Request[] }, // For backward compatibility, actual calls tracked in namespace
  }
}

/**
 * Collects all values from an async iterable into an array.
 */
async function collectAsync<T>(iterable: AsyncIterable<T>, limit = 1000): Promise<T[]> {
  const results: T[] = []
  for await (const item of iterable) {
    results.push(item)
    if (results.length >= limit) break
  }
  return results
}

// =============================================================================
// produceToCloud() TESTS
// =============================================================================

describe('Cloud Mode: produceToCloud()', () => {
  it('should produce a single message and return offset', async () => {
    const { bindings, namespace } = createMockBindings()

    const result = await produceToCloud(bindings, 'events', { action: 'click' }, 'key-1', 0)

    expect(result.offset).toBe(0n)
    expect(result.partition).toBe(0)
    expect(namespace.calls.idFromName).toContain('events-0')
    expect(namespace.calls.get.length).toBeGreaterThan(0)
  })

  it('should use default partition 0 when not specified', async () => {
    const { bindings, namespace } = createMockBindings()

    const result = await produceToCloud(bindings, 'events', { data: 'test' })

    expect(result.partition).toBe(0)
    expect(namespace.calls.idFromName).toContain('events-0')
  })

  it('should route to the correct partition', async () => {
    const { bindings, namespace } = createMockBindings()

    await produceToCloud(bindings, 'events', { data: 'test' }, undefined, 3)

    expect(namespace.calls.idFromName).toContain('events-3')
  })

  it('should include topic and partition in request body', async () => {
    let capturedBody: Record<string, unknown> | undefined
    const { bindings } = createMockBindings(async (request: Request) => {
      capturedBody = await request.json() as Record<string, unknown>
      return Response.json({ offsets: ['0'] })
    })

    await produceToCloud(bindings, 'my-topic', { val: 42 }, 'my-key', 2)

    expect(capturedBody).toEqual({
      topic: 'my-topic',
      partition: 2,
      messages: [{ key: 'my-key', value: { val: 42 } }],
    })
  })

  it('should throw ProducerError on non-ok response', async () => {
    const { bindings } = createMockBindings(async () => {
      return new Response(JSON.stringify({ error: 'Partition full' }), {
        status: 500,
        statusText: 'Internal Server Error',
      })
    })

    await expect(
      produceToCloud(bindings, 'events', { data: 'test' })
    ).rejects.toThrow(/500|Internal Server Error/)
  })

  it('should convert string offset response to bigint', async () => {
    const { bindings } = createMockBindings(async () => {
      return Response.json({ offsets: ['9007199254740993'] })
    })

    const result = await produceToCloud(bindings, 'events', { data: 'test' })

    expect(result.offset).toBe(9007199254740993n)
    expect(typeof result.offset).toBe('bigint')
  })
})

// =============================================================================
// produceManyToCloudPartitioned() TESTS
// =============================================================================

describe('Cloud Mode: produceManyToCloudPartitioned()', () => {
  it('should produce batch messages to multiple partitions in parallel', async () => {
    const { bindings, namespace } = createMockBindings()

    const partitionedMessages = new Map([
      [0, [{ index: 0, msg: { value: { event: 'a' } } }]],
      [1, [{ index: 1, msg: { value: { event: 'b' } } }]],
    ])

    const results = await produceManyToCloudPartitioned(bindings, 'events', partitionedMessages)

    expect(results).toHaveLength(2)
    expect(namespace.calls.idFromName).toContain('events-0')
    expect(namespace.calls.idFromName).toContain('events-1')
  })

  it('should return offsets as bigints for each partition', async () => {
    const { bindings } = createMockBindings(async (request: Request) => {
      const body = await request.json() as { messages: unknown[] }
      const offsets = body.messages.map((_, i) => String(i + 10))
      return Response.json({ offsets })
    })

    const partitionedMessages = new Map([
      [0, [
        { index: 0, msg: { value: { event: 'a' } } },
        { index: 1, msg: { value: { event: 'b' } } },
      ]],
    ])

    const results = await produceManyToCloudPartitioned(bindings, 'events', partitionedMessages)

    expect(results[0]!.offsets).toEqual([10n, 11n])
    expect(results[0]!.partition).toBe(0)
  })

  it('should throw on partition error response', async () => {
    const { bindings } = createMockBindings(async () => {
      return new Response('Partition unavailable', { status: 503 })
    })

    const partitionedMessages = new Map([
      [0, [{ index: 0, msg: { value: { event: 'a' } } }]],
    ])

    await expect(
      produceManyToCloudPartitioned(bindings, 'events', partitionedMessages)
    ).rejects.toThrow(/503|Service Unavailable/)
  })
})

// =============================================================================
// findFromCloud() TESTS
// =============================================================================

describe('Cloud Mode: findFromCloud()', () => {
  it('should query single partition when partitionCount is 1', async () => {
    const { bindings, namespace } = createMockBindings(async (request: Request) => {
      const url = new URL(request.url)
      if (url.pathname === '/find') {
        return Response.json({
          messages: [
            { _offset: 0, _ts: 1000, _partition: 0, _value: { type: 'click' } },
          ],
        })
      }
      return new Response('Not Found', { status: 404 })
    })

    const messages = await collectAsync(
      findFromCloud(bindings, 'events', async () => 1)
    )

    expect(messages).toHaveLength(1)
    expect(messages[0]!._value).toEqual({ type: 'click' })
    expect(namespace.calls.idFromName).toContain('events-0')
  })

  it('should merge and sort results from multiple partitions', async () => {
    // Track calls per partition
    const callsByPartition = new Map<string, number>()

    const namespace = createTrackableDONamespaceWithPerPartitionStubs((partitionKey: string) => {
      return async (request: Request) => {
        const url = new URL(request.url)
        if (url.pathname === '/find') {
          const count = (callsByPartition.get(partitionKey) ?? 0) + 1
          callsByPartition.set(partitionKey, count)

          // First call per partition returns data, second returns empty
          if (count === 1) {
            if (partitionKey === 'events-0') {
              return Response.json({
                messages: [
                  { _offset: 0, _ts: 2000, _partition: 0, _value: { id: 'p0' } },
                ],
              })
            }
            if (partitionKey === 'events-1') {
              return Response.json({
                messages: [
                  { _offset: 0, _ts: 1000, _partition: 1, _value: { id: 'p1' } },
                ],
              })
            }
          }
          return Response.json({ messages: [] })
        }
        return new Response('Not Found', { status: 404 })
      }
    })

    const bindings = { PARTITION: namespace } as unknown as NonNullable<import('../../../src/types.js').KafkaLakeOptions['bindings']>

    const messages = await collectAsync(
      findFromCloud(bindings, 'events', async () => 2)
    )

    expect(messages).toHaveLength(2)
    // Should be sorted by timestamp (p1 first since ts=1000 < ts=2000)
    expect(messages[0]!._value).toEqual({ id: 'p1' })
    expect(messages[1]!._value).toEqual({ id: 'p0' })
  })

  it('should handle partition returning error response', async () => {
    const { bindings } = createMockBindings(async () => {
      return new Response(JSON.stringify({ error: 'Partition error' }), {
        status: 500,
        statusText: 'Internal Server Error',
      })
    })

    await expect(
      collectAsync(findFromCloud(bindings, 'events', async () => 1))
    ).rejects.toThrow(/500|Internal Server Error/)
  })

  it('should convert _offset and _ts to BigInt', async () => {
    const { bindings } = createMockBindings(async (request: Request) => {
      const url = new URL(request.url)
      if (url.pathname === '/find') {
        return Response.json({
          messages: [
            { _offset: 42, _ts: 9999999999, _partition: 0, _value: { data: true } },
          ],
        })
      }
      return new Response('Not Found', { status: 404 })
    })

    const messages = await collectAsync(
      findFromCloud(bindings, 'events', async () => 1)
    )

    expect(messages).toHaveLength(1)
    expect(typeof messages[0]!._offset).toBe('bigint')
    expect(typeof messages[0]!._ts).toBe('bigint')
    expect(messages[0]!._offset).toBe(42n)
    expect(messages[0]!._ts).toBe(9999999999n)
  })

  it('should respect limit option', async () => {
    const { bindings } = createMockBindings(async (request: Request) => {
      const url = new URL(request.url)
      if (url.pathname === '/find') {
        return Response.json({
          messages: [
            { _offset: 0, _ts: 1000, _partition: 0, _value: { id: 1 } },
            { _offset: 1, _ts: 2000, _partition: 0, _value: { id: 2 } },
            { _offset: 2, _ts: 3000, _partition: 0, _value: { id: 3 } },
          ],
        })
      }
      return new Response('Not Found', { status: 404 })
    })

    const messages = await collectAsync(
      findFromCloud(bindings, 'events', async () => 1, undefined, { limit: 2 })
    )

    expect(messages).toHaveLength(2)
  })

  it('should respect skip option', async () => {
    // For single partition, findFromSinglePartition passes skip/limit to the DO
    // So the mock must respect the skip from the request body
    const { bindings } = createMockBindings(async (request: Request) => {
      const url = new URL(request.url)
      if (url.pathname === '/find') {
        const body = await request.json() as { options?: { skip?: number; limit?: number } }
        const skip = body.options?.skip ?? 0
        const limit = body.options?.limit ?? 100

        const allMessages = [
          { _offset: 0, _ts: 1000, _partition: 0, _value: { id: 1 } },
          { _offset: 1, _ts: 2000, _partition: 0, _value: { id: 2 } },
          { _offset: 2, _ts: 3000, _partition: 0, _value: { id: 3 } },
        ]

        return Response.json({
          messages: allMessages.slice(skip, skip + limit),
        })
      }
      return new Response('Not Found', { status: 404 })
    })

    const messages = await collectAsync(
      findFromCloud(bindings, 'events', async () => 1, undefined, { skip: 1, limit: 2 })
    )

    expect(messages).toHaveLength(2)
    expect(messages[0]!._value).toEqual({ id: 2 })
  })

  it('should return empty results when no messages match', async () => {
    const { bindings } = createMockBindings()

    const messages = await collectAsync(
      findFromCloud(bindings, 'events', async () => 1)
    )

    expect(messages).toHaveLength(0)
  })
})

// =============================================================================
// sqlFromCloud() TESTS
// =============================================================================

describe('Cloud Mode: sqlFromCloud()', () => {
  it('should parse topic name from SQL query', async () => {
    let capturedBody: Record<string, unknown> | undefined
    const { bindings } = createMockBindings(async (request: Request) => {
      const url = new URL(request.url)
      if (url.pathname === '/query') {
        capturedBody = await request.json() as Record<string, unknown>
        return Response.json({ rows: [{ count: 5 }] })
      }
      return new Response('Not Found', { status: 404 })
    })

    const rows = await sqlFromCloud(bindings, 'SELECT COUNT(*) as count FROM events')

    expect(rows).toEqual([{ count: 5 }])
    expect(capturedBody).toEqual({ query: 'SELECT COUNT(*) as count FROM events' })
  })

  it('should throw QueryError when topic name cannot be parsed', async () => {
    const { bindings } = createMockBindings()

    await expect(
      sqlFromCloud(bindings, 'SELECT * WHERE x = 1')
    ).rejects.toThrow(QueryError)
  })

  it('should handle error responses from partition', async () => {
    const { bindings } = createMockBindings(async (request: Request) => {
      const url = new URL(request.url)
      if (url.pathname === '/query') {
        return new Response(JSON.stringify({ error: 'Query failed' }), {
          status: 500,
          statusText: 'Internal Server Error',
        })
      }
      return new Response('Not Found', { status: 404 })
    })

    await expect(
      sqlFromCloud(bindings, 'SELECT * FROM events')
    ).rejects.toThrow(/500|Internal Server Error|Query failed/)
  })
})

// =============================================================================
// createRemoteConsumeIterator() TESTS
// =============================================================================

describe('Remote Mode: createRemoteConsumeIterator()', () => {
  let originalFetch: typeof globalThis.fetch

  beforeEach(() => {
    originalFetch = globalThis.fetch
  })

  afterEach(() => {
    globalThis.fetch = originalFetch
  })

it('should create an iterable that fetches messages from remote', async () => {
    // Mock global fetch for consumer group load (which uses raw fetch)
    const trackableFetch = createTrackableFetch(async (input: string | URL | Request) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      if (url.includes('/consumer-groups/')) {
        return new Response(null, { status: 404 })
      }
      // Messages endpoint
      if (url.includes('/messages')) {
        return Response.json({
          messages: [
            { _offset: '0', _ts: '1000', _partition: 0, _value: { event: 'test' } },
          ],
        })
      }
      // Watermark endpoint
      if (url.includes('/watermark')) {
        return Response.json({ highWatermark: '1' })
      }
      return new Response('Not Found', { status: 404 })
    })
    globalThis.fetch = trackableFetch

    const iterator = createRemoteConsumeIterator(
      'events',
      { fromBeginning: true, maxWaitMs: 50 },
      'https://api.example.com',
      'test-api-key',
      { maxRetries: 0 },
    )

    expect(iterator).toBeDefined()
    expect(typeof iterator[Symbol.asyncIterator]).toBe('function')
  })

  it('should include authorization header when apiKey is provided', async () => {
    const capturedHeaders: Record<string, string>[] = []

    const trackableFetch = createTrackableFetch(async (input: string | URL | Request, init?: RequestInit) => {
      const headers = init?.headers as Record<string, string> | undefined
      if (headers) {
        capturedHeaders.push({ ...headers })
      }
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      if (url.includes('/consumer-groups/')) {
        return new Response(null, { status: 404 })
      }
      if (url.includes('/watermark')) {
        return Response.json({ highWatermark: '0' })
      }
      return Response.json({ messages: [] })
    })
    globalThis.fetch = trackableFetch

    const iterator = createRemoteConsumeIterator(
      'events',
      { fromBeginning: true, maxWaitMs: 50 },
      'https://api.example.com',
      'my-secret-key',
      { maxRetries: 0 },
    )

    // Trigger the iterator to make requests
    const iter = iterator[Symbol.asyncIterator]()
    await iter.next()
    await iter.return?.()

    // Check that at least one request included the auth header
    const hasAuth = capturedHeaders.some(h => h['Authorization'] === 'Bearer my-secret-key')
    expect(hasAuth).toBe(true)
  })
})

// =============================================================================
// handleRemoteFetch() TESTS
// =============================================================================

describe('Remote Mode: handleRemoteFetch()', () => {
  let originalFetch: typeof globalThis.fetch

  beforeEach(() => {
    originalFetch = globalThis.fetch
  })

  afterEach(() => {
    globalThis.fetch = originalFetch
  })


  it('should process successful responses', async () => {
    globalThis.fetch = createTrackableFetch(async () => {
      return Response.json({ data: 'success' })
    })

    const result = await handleRemoteFetch(
      'https://api.example.com',
      undefined,
      { maxRetries: 0 },
      'https://api.example.com/test',
      {},
      'Test operation',
      async (response) => {
        const data = await response.json() as { data: string }
        return data.data
      }
    )

    expect(result).toBe('success')
  })

  it('should wrap errors as ConsumerError', async () => {
    globalThis.fetch = createTrackableFetch(async () => {
      throw new TypeError('Failed to fetch')
    })

    await expect(
      handleRemoteFetch(
        'https://api.example.com',
        undefined,
        { maxRetries: 0 },
        'https://api.example.com/test',
        {},
        'Fetch messages failed',
        async (response) => response.json()
      )
    ).rejects.toThrow(ConsumerError)
  })
})

// =============================================================================
// SSE STREAMING TESTS
// =============================================================================

describe('Cloud Mode: SSE Streaming', () => {
  describe('parseSSEMessage()', () => {
    it('should parse valid SSE message data', () => {
      const data = JSON.stringify({
        _offset: 0,
        _ts: 1234567890,
        _partition: 0,
        _value: { action: 'click' },
      })

      const msg = parseSSEMessage(data)

      expect(msg).toBeDefined()
      expect(msg!._offset).toBe(0n)
      expect(msg!._ts).toBe(1234567890n)
      expect(msg!._partition).toBe(0)
      expect(msg!._value).toEqual({ action: 'click' })
    })

    it('should convert _offset and _ts to BigInt', () => {
      const data = JSON.stringify({
        _offset: 999,
        _ts: 9999999999999,
        _partition: 5,
        _value: 'test',
      })

      const msg = parseSSEMessage(data)

      expect(typeof msg!._offset).toBe('bigint')
      expect(typeof msg!._ts).toBe('bigint')
    })

    it('should throw SSEMessageTooLargeError for oversized messages', () => {
      // Create a string larger than MAX_SSE_MESSAGE_SIZE
      const hugeData = 'x'.repeat(2 * 1024 * 1024)

      expect(() => parseSSEMessage(hugeData)).toThrow(SSEMessageTooLargeError)
    })
  })

  describe('streamFromSSE()', () => {
    let originalFetch: typeof globalThis.fetch

    beforeEach(() => {
      originalFetch = globalThis.fetch
    })

    afterEach(() => {
      globalThis.fetch = originalFetch
    })


    it('should throw StreamingError on non-ok response', async () => {
      globalThis.fetch = createTrackableFetch(async () => {
        return new Response('Unauthorized', { status: 401, statusText: 'Unauthorized' })
      })

      await expect(
        collectAsync(streamFromSSE('https://api.example.com', undefined, 'events', 0n))
      ).rejects.toThrow(StreamingError)
    })

    it('should throw StreamingError when response has no body', async () => {
      globalThis.fetch = createTrackableFetch(async () => {
        return new Response(null, { status: 200 })
      })

      // Response with null body but ok status
      // The actual Response constructor with null body will have body=null
      await expect(
        collectAsync(streamFromSSE('https://api.example.com', undefined, 'events', 0n))
      ).rejects.toThrow(StreamingError)
    })

    it('should parse SSE messages from stream', async () => {
      const messages = [
        { _offset: 0, _ts: 1000, _partition: 0, _value: { id: 1 } },
        { _offset: 1, _ts: 2000, _partition: 0, _value: { id: 2 } },
      ]

      const sseText = messages
        .map(m => `data: ${JSON.stringify(m)}\n`)
        .join('\n') + '\n'

      const encoder = new TextEncoder()
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(encoder.encode(sseText))
          controller.close()
        },
      })

      globalThis.fetch = createTrackableFetch(async () => {
        return new Response(stream, {
          status: 200,
          headers: { 'Content-Type': 'text/event-stream' },
        })
      })

      const collected = await collectAsync(
        streamFromSSE('https://api.example.com', undefined, 'events', 0n)
      )

      expect(collected).toHaveLength(2)
      expect(collected[0]!._value).toEqual({ id: 1 })
      expect(collected[1]!._value).toEqual({ id: 2 })
    })

    it('should track parse errors and throw after threshold', async () => {
      // SSE stream with invalid JSON data
      const sseText = 'data: {invalid json}\n\ndata: {also invalid}\n\ndata: {still bad}\n\n'

      const encoder = new TextEncoder()
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(encoder.encode(sseText))
          controller.close()
        },
      })

      globalThis.fetch = createTrackableFetch(async () => {
        return new Response(stream, {
          status: 200,
          headers: { 'Content-Type': 'text/event-stream' },
        })
      })

      await expect(
        collectAsync(
          streamFromSSE('https://api.example.com', undefined, 'events', 0n, undefined, {
            maxParseErrors: 2,
          })
        )
      ).rejects.toThrow(SSEParseError)
    })

    it('should call onSSEError callback on parse failures', async () => {
      const sseText = 'data: {invalid}\n\n'

      const encoder = new TextEncoder()
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(encoder.encode(sseText))
          controller.close()
        },
      })

      globalThis.fetch = createTrackableFetch(async () => {
        return new Response(stream, {
          status: 200,
          headers: { 'Content-Type': 'text/event-stream' },
        })
      })

      const errors: SSEParseError[] = []
      const rawDatas: string[] = []

      // maxParseErrors high enough to not throw
      await collectAsync(
        streamFromSSE('https://api.example.com', undefined, 'events', 0n, undefined, {
          maxParseErrors: 100,
          onSSEError: (error, rawData) => {
            errors.push(error)
            rawDatas.push(rawData)
          },
        })
      )

      expect(errors).toHaveLength(1)
      expect(rawDatas[0]).toBe('{invalid}')
    })

    it('should include auth header when apiKey is provided', async () => {
      let capturedHeaders: Headers | undefined

      const stream = new ReadableStream({
        start(controller) {
          controller.close()
        },
      })

      globalThis.fetch = createTrackableFetch(async (_url: string | URL | Request, init?: RequestInit) => {
        capturedHeaders = new Headers(init?.headers as HeadersInit)
        return new Response(stream, {
          status: 200,
          headers: { 'Content-Type': 'text/event-stream' },
        })
      })

      await collectAsync(
        streamFromSSE('https://api.example.com', 'my-api-key', 'events', 0n)
      )

      expect(capturedHeaders?.get('Authorization')).toBe('Bearer my-api-key')
    })
  })
})

// =============================================================================
// PARTITION KEY ROUTING TESTS (Cloud Mode utility)
// =============================================================================

describe('Cloud Mode: Partition Key Routing', () => {
  it('hashCode should return consistent hash for the same key', () => {
    const hash1 = hashCode('user-123')
    const hash2 = hashCode('user-123')
    expect(hash1).toBe(hash2)
  })

  it('hashCode should return 0 for empty string', () => {
    expect(hashCode('')).toBe(0)
  })

  it('hashCode should return different hashes for different keys', () => {
    const hash1 = hashCode('user-123')
    const hash2 = hashCode('user-456')
    expect(hash1).not.toBe(hash2)
  })

  it('getPartitionForKey should return 0 for single partition', () => {
    expect(getPartitionForKey('any-key', 1, 0)).toBe(0)
    expect(getPartitionForKey(undefined, 1, 5)).toBe(0)
  })

  it('getPartitionForKey should use key-based routing when key provided', () => {
    const partition1 = getPartitionForKey('user-123', 4, 0)
    const partition2 = getPartitionForKey('user-123', 4, 100)
    // Same key should always route to same partition regardless of counter
    expect(partition1).toBe(partition2)
    expect(partition1).toBeGreaterThanOrEqual(0)
    expect(partition1).toBeLessThan(4)
  })

  it('getPartitionForKey should use round-robin when no key', () => {
    expect(getPartitionForKey(undefined, 4, 0)).toBe(0)
    expect(getPartitionForKey(undefined, 4, 1)).toBe(1)
    expect(getPartitionForKey(undefined, 4, 2)).toBe(2)
    expect(getPartitionForKey(undefined, 4, 3)).toBe(3)
    expect(getPartitionForKey(undefined, 4, 4)).toBe(0) // Wraps around
  })
})

// =============================================================================
// CLOUD MODE: produceToRemote() TESTS
// =============================================================================

describe('Remote Mode: produceToRemote()', () => {
  let originalFetch: typeof globalThis.fetch

  beforeEach(() => {
    originalFetch = globalThis.fetch
  })

  afterEach(() => {
    globalThis.fetch = originalFetch
  })


  it('should send produce request to correct URL', async () => {
    let capturedUrl = ''

    globalThis.fetch = createTrackableFetch(async (input: string | URL | Request) => {
      capturedUrl = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      return Response.json({ offset: '0', partition: 0 })
    })

    await produceToRemote(
      'https://api.example.com',
      'test-key',
      { maxRetries: 0 },
      'events',
      { action: 'click' },
      'key-1'
    )

    expect(capturedUrl).toBe('https://api.example.com/topics/events/produce')
  })

  it('should return bigint offset from response', async () => {
    globalThis.fetch = createTrackableFetch(async () => {
      return Response.json({ offset: '9007199254740993', partition: 2 })
    })

    const result = await produceToRemote(
      'https://api.example.com',
      undefined,
      { maxRetries: 0 },
      'events',
      { data: 'test' }
    )

    expect(result.offset).toBe(9007199254740993n)
    expect(result.partition).toBe(2)
  })

  it('should wrap network errors as ProducerError', async () => {
    globalThis.fetch = createTrackableFetch(async () => {
      throw new TypeError('Failed to fetch')
    })

    await expect(
      produceToRemote(
        'https://api.example.com',
        undefined,
        { maxRetries: 0 },
        'events',
        { data: 'test' }
      )
    ).rejects.toThrow(ProducerError)
  })

  it('should include authorization header when apiKey provided', async () => {
    let capturedHeaders: Record<string, string> = {}

    globalThis.fetch = createTrackableFetch(async (_input: string | URL | Request, init?: RequestInit) => {
      capturedHeaders = Object.fromEntries(
        Object.entries(init?.headers ?? {})
      )
      return Response.json({ offset: '0', partition: 0 })
    })

    await produceToRemote(
      'https://api.example.com',
      'my-secret',
      { maxRetries: 0 },
      'events',
      { data: 'test' }
    )

    expect(capturedHeaders['Authorization']).toBe('Bearer my-secret')
  })
})
