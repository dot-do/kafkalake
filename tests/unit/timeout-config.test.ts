/**
 * Unit tests for per-operation timeout configuration
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { DEFAULT_TIMEOUTS, resolveTimeouts } from '../../src/config.js'
import { KafkaLakeClient } from '../../src/client/index.js'
import type { TimeoutConfig } from '../../src/types.js'

interface TrackableFetch {
  fn: typeof fetch
  calls: Array<{ url: string; init?: RequestInit }>
  responses: Response[]
  setNextResponse: (response: Response) => void
  setResponseFactory: (factory: () => Response) => void
  clear: () => void
}

function createTrackableFetch(): TrackableFetch {
  const calls: Array<{ url: string; init?: RequestInit }> = []
  let nextResponses: Response[] = []
  let responseFactory: (() => Response) | null = null

  const fn = async (url: string | URL, init?: RequestInit) => {
    calls.push({ url: url.toString(), init })
    if (responseFactory) {
      return responseFactory()
    }
    return nextResponses.shift() ?? new Response('', { status: 500 })
  }

  return {
    fn: fn as typeof fetch,
    calls,
    responses: nextResponses,
    setNextResponse: (r) => nextResponses.push(r),
    setResponseFactory: (factory) => {
      responseFactory = factory
    },
    clear: () => {
      calls.length = 0
      nextResponses.length = 0
      responseFactory = null
    },
  }
}

describe('DEFAULT_TIMEOUTS', () => {
  it('should have correct default values', () => {
    expect(DEFAULT_TIMEOUTS.produce).toBe(10_000)
    expect(DEFAULT_TIMEOUTS.consume).toBe(30_000)
    expect(DEFAULT_TIMEOUTS.query).toBe(60_000)
    expect(DEFAULT_TIMEOUTS.flush).toBe(120_000)
    expect(DEFAULT_TIMEOUTS.connect).toBe(5_000)
  })

  it('should have all required fields', () => {
    const keys = Object.keys(DEFAULT_TIMEOUTS)
    expect(keys).toContain('produce')
    expect(keys).toContain('consume')
    expect(keys).toContain('query')
    expect(keys).toContain('flush')
    expect(keys).toContain('connect')
    expect(keys).toHaveLength(5)
  })
})

describe('resolveTimeouts', () => {
  it('should return defaults when no config provided', () => {
    const result = resolveTimeouts()
    expect(result).toEqual(DEFAULT_TIMEOUTS)
  })

  it('should return defaults when undefined config provided', () => {
    const result = resolveTimeouts(undefined)
    expect(result).toEqual(DEFAULT_TIMEOUTS)
  })

  it('should return a copy of defaults (not the same reference)', () => {
    const result = resolveTimeouts()
    expect(result).not.toBe(DEFAULT_TIMEOUTS)
    expect(result).toEqual(DEFAULT_TIMEOUTS)
  })

  it('should override a single timeout', () => {
    const result = resolveTimeouts({ produce: 20_000 })
    expect(result.produce).toBe(20_000)
    expect(result.consume).toBe(DEFAULT_TIMEOUTS.consume)
    expect(result.query).toBe(DEFAULT_TIMEOUTS.query)
    expect(result.flush).toBe(DEFAULT_TIMEOUTS.flush)
    expect(result.connect).toBe(DEFAULT_TIMEOUTS.connect)
  })

  it('should override multiple timeouts', () => {
    const result = resolveTimeouts({
      produce: 15_000,
      query: 120_000,
      connect: 10_000,
    })
    expect(result.produce).toBe(15_000)
    expect(result.consume).toBe(DEFAULT_TIMEOUTS.consume) // default
    expect(result.query).toBe(120_000)
    expect(result.flush).toBe(DEFAULT_TIMEOUTS.flush) // default
    expect(result.connect).toBe(10_000)
  })

  it('should override all timeouts', () => {
    const custom: Required<TimeoutConfig> = {
      produce: 1_000,
      consume: 2_000,
      query: 3_000,
      flush: 4_000,
      connect: 500,
    }
    const result = resolveTimeouts(custom)
    expect(result).toEqual(custom)
  })

  it('should handle empty config object', () => {
    const result = resolveTimeouts({})
    expect(result).toEqual(DEFAULT_TIMEOUTS)
  })
})

describe('KafkaLakeClient timeout integration', () => {
  it('should accept timeouts in options', () => {
    // Should not throw
    const client = new KafkaLakeClient({
      timeouts: {
        produce: 15_000,
        consume: 45_000,
      },
    })
    expect(client).toBeDefined()
  })

  it('should work without timeouts specified', () => {
    // Should not throw
    const client = new KafkaLakeClient()
    expect(client).toBeDefined()
  })

  it('should accept all timeout overrides', () => {
    const client = new KafkaLakeClient({
      timeouts: {
        produce: 1_000,
        consume: 2_000,
        query: 3_000,
        flush: 4_000,
        connect: 500,
      },
    })
    expect(client).toBeDefined()
  })
})

describe('Per-operation timeout propagation', () => {
  let originalFetch: typeof fetch
  let trackable: TrackableFetch

  function makeProduceResponse() {
    return new Response(JSON.stringify({ offset: '0', partition: 0 }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }

  function makeMessagesResponse() {
    return new Response(JSON.stringify({ messages: [] }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }

  function makeTopicsResponse() {
    return new Response(JSON.stringify({ topics: ['topic1', 'topic2'] }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }

  beforeEach(() => {
    originalFetch = globalThis.fetch
    trackable = createTrackableFetch()
    trackable.setResponseFactory(makeProduceResponse)
    globalThis.fetch = trackable.fn
  })

  afterEach(() => {
    globalThis.fetch = originalFetch
  })

  it('should pass produce timeout to fetch for produce operations', async () => {
    const client = new KafkaLakeClient({
      endpoint: 'https://api.example.com',
      timeouts: {
        produce: 5_000,
      },
    })

    await client.produce('test-topic', { hello: 'world' })

    // Verify fetch was called with an AbortSignal (timeout applied)
    expect(trackable.calls.length).toBeGreaterThan(0)
    const callArgs = trackable.calls[0]
    expect(callArgs.init).toBeDefined()
    expect(callArgs.init!.signal).toBeDefined()
  })

  it('should pass query timeout to fetch for find operations', async () => {
    trackable.setResponseFactory(makeMessagesResponse)

    const client = new KafkaLakeClient({
      endpoint: 'https://api.example.com',
      timeouts: {
        query: 90_000,
      },
    })

    const messages = []
    for await (const msg of client.find('test-topic')) {
      messages.push(msg)
    }

    expect(trackable.calls.length).toBeGreaterThan(0)
    const callArgs = trackable.calls[0]
    expect(callArgs.init).toBeDefined()
    expect(callArgs.init!.signal).toBeDefined()
  })

  it('should pass connect timeout for metadata operations', async () => {
    trackable.setResponseFactory(makeTopicsResponse)

    const client = new KafkaLakeClient({
      endpoint: 'https://api.example.com',
      timeouts: {
        connect: 3_000,
      },
    })

    const topics = await client.listTopics()

    expect(trackable.calls.length).toBeGreaterThan(0)
    expect(topics).toEqual(['topic1', 'topic2'])
  })

  it('should use default timeout when no custom timeout specified', async () => {
    const client = new KafkaLakeClient({
      endpoint: 'https://api.example.com',
    })

    await client.produce('test-topic', { data: 'test' })

    // Should still call fetch with a signal (default timeout applied)
    expect(trackable.calls.length).toBeGreaterThan(0)
    const callArgs = trackable.calls[0]
    expect(callArgs.init).toBeDefined()
    expect(callArgs.init!.signal).toBeDefined()
  })
})
