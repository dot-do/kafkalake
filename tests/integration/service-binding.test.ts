/**
 * Integration tests for Cloudflare Service Binding (Fetcher) support
 *
 * Tests that the KafkaLake client can use a Service Binding (Fetcher interface)
 * instead of HTTP fetch for worker-to-worker communication.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import { KafkaLakeClient } from '../../src/client/index.js'
import { ProducerError, PermanentError } from '../../src/errors.js'

/**
 * Mock Fetcher implementation for testing Service Binding behavior.
 * In real usage, this would be a Service Binding from wrangler config.
 *
 * The Fetcher interface from Cloudflare has:
 * - fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>
 */
function createMockFetcher(responses: Map<string, Response | (() => Promise<Response>)>): {
  fetch: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>
} {
  return {
    async fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      const handler = responses.get(url)
      if (handler) {
        return typeof handler === 'function' ? handler() : handler
      }
      return new Response(JSON.stringify({ error: 'Not found' }), { status: 404 })
    },
  }
}

describe('Service Binding Support', () => {
  describe('Client Configuration', () => {
    it('should accept serviceFetcher option', () => {
      const mockFetcher = createMockFetcher(new Map())
      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      expect(client).toBeDefined()
    })

    it('should prefer serviceFetcher over global fetch when provided', async () => {
      let fetchCalled = false

      const mockFetcher = createMockFetcher(
        new Map([
          [
            'http://kafkalake-service/topics/test-topic/produce',
            () => {
              fetchCalled = true
              return Promise.resolve(
                new Response(JSON.stringify({ offset: '0', partition: 0 }), {
                  headers: { 'Content-Type': 'application/json' },
                })
              )
            },
          ],
        ])
      )

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      await client.produce('test-topic', { message: 'hello' })

      expect(fetchCalled).toBe(true)
    })
  })

  describe('Produce via Service Binding', () => {
    it('should produce single message via service binding', async () => {
      const producedMessages: Array<{ topic: string; value: unknown; key?: string }> = []

      const mockFetcher = createMockFetcher(
        new Map([
          [
            'http://kafkalake-service/topics/events/produce',
            async () => {
              producedMessages.push({ topic: 'events', value: { action: 'click' } })
              return new Response(JSON.stringify({ offset: '42', partition: 0 }), {
                headers: { 'Content-Type': 'application/json' },
              })
            },
          ],
        ])
      )

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      const result = await client.produce('events', { action: 'click' })

      expect(result.offset).toBe(42n)
      expect(result.partition).toBe(0)
      expect(producedMessages).toHaveLength(1)
    })

    it('should produce message with key via service binding', async () => {
      let requestBody: unknown = null

      const mockFetcher = {
        async fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
          if (init?.body) {
            requestBody = JSON.parse(init.body as string)
          }
          return new Response(JSON.stringify({ offset: '100', partition: 1 }), {
            headers: { 'Content-Type': 'application/json' },
          })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      const result = await client.produce('orders', { orderId: 'ord-123' }, 'customer-456')

      expect(result.offset).toBe(100n)
      expect(requestBody).toMatchObject({
        key: 'customer-456',
        value: { orderId: 'ord-123' },
      })
    })

    it('should produce batch of messages via service binding', async () => {
      let batchSize = 0

      const mockFetcher = {
        async fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
          const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
          if (url.includes('/produce-batch')) {
            const body = JSON.parse(init?.body as string)
            batchSize = body.messages?.length ?? 0
            return new Response(
              JSON.stringify({
                results: [
                  {
                    offsets: ['0', '1', '2'],
                    partition: 0,
                  },
                ],
              }),
              {
                headers: { 'Content-Type': 'application/json' },
              }
            )
          }
          return new Response(JSON.stringify({ error: 'Not found' }), { status: 404 })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      const results = await client.produceMany('events', [
        { value: { action: 'click' } },
        { value: { action: 'scroll' } },
        { value: { action: 'hover' } },
      ])

      expect(batchSize).toBe(3)
      expect(results).toHaveLength(1)
      expect(results[0].offsets).toHaveLength(3)
    })
  })

  describe('Consume via Service Binding', () => {
    it('should find messages via service binding', async () => {
      const mockFetcher = {
        async fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
          const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
          if (url.includes('/find')) {
            return new Response(
              JSON.stringify({
                messages: [
                  {
                    _offset: '0',
                    _ts: '1704067200000000000',
                    _partition: 0,
                    _value: { action: 'click' },
                  },
                  {
                    _offset: '1',
                    _ts: '1704067200000000001',
                    _partition: 0,
                    _value: { action: 'scroll' },
                  },
                ],
              }),
              {
                headers: { 'Content-Type': 'application/json' },
              }
            )
          }
          return new Response(JSON.stringify({ error: 'Not found' }), { status: 404 })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      const messages: unknown[] = []
      for await (const msg of client.find('events')) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
      expect((messages[0] as { _offset: bigint })._offset).toBe(0n)
      expect((messages[1] as { _offset: bigint })._offset).toBe(1n)
    })

    it('should apply filters when finding via service binding', async () => {
      let receivedFilter: unknown = null

      const mockFetcher = {
        async fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
          const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
          if (url.includes('/find')) {
            const body = JSON.parse(init?.body as string)
            receivedFilter = body.filter
            return new Response(
              JSON.stringify({
                messages: [
                  {
                    _offset: '5',
                    _ts: '1704067200000000000',
                    _partition: 0,
                    _value: { action: 'click', userId: 'user-123' },
                  },
                ],
              }),
              {
                headers: { 'Content-Type': 'application/json' },
              }
            )
          }
          return new Response(JSON.stringify({ error: 'Not found' }), { status: 404 })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      const messages: unknown[] = []
      for await (const msg of client.find('events', { action: 'click' })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(1)
      expect(receivedFilter).toEqual({ action: 'click' })
    })
  })

  describe('Error Handling', () => {
    it('should handle service binding errors gracefully', async () => {
      const mockFetcher = {
        async fetch(): Promise<Response> {
          return new Response(JSON.stringify({ error: 'Service unavailable' }), {
            status: 503,
            headers: { 'Content-Type': 'application/json' },
          })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
        retry: { maxRetries: 0 }, // Disable retries for faster test
      })

      await expect(client.produce('events', { test: true })).rejects.toThrow(/500|Internal Server Error/)
    })

    it('should handle network errors from service binding', async () => {
      const mockFetcher = {
        async fetch(): Promise<Response> {
          throw new Error('Connection refused')
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
        retry: { maxRetries: 0 }, // Disable retries for faster test
      })

      await expect(client.produce('events', { test: true })).rejects.toThrow('Connection refused')
    })

    it('should handle 404 errors from service binding', async () => {
      const mockFetcher = {
        async fetch(): Promise<Response> {
          return new Response(JSON.stringify({ error: 'Topic not found' }), {
            status: 404,
            headers: { 'Content-Type': 'application/json' },
          })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      await expect(client.produce('nonexistent-topic', { test: true })).rejects.toThrow(PermanentError)
    })

    it('should handle malformed response from service binding', async () => {
      const mockFetcher = {
        async fetch(): Promise<Response> {
          return new Response('invalid json{', {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      await expect(client.produce('events', { test: true })).rejects.toThrow(ProducerError)
    })
  })

  describe('SQL Queries via Service Binding', () => {
    it('should execute SQL query via service binding', async () => {
      let receivedQuery: string | null = null

      const mockFetcher = {
        async fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
          const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
          if (url.includes('/sql')) {
            const body = JSON.parse(init?.body as string)
            receivedQuery = body.query
            return new Response(
              JSON.stringify({
                rows: [
                  { action: 'click', count: 100 },
                  { action: 'scroll', count: 50 },
                ],
              }),
              {
                headers: { 'Content-Type': 'application/json' },
              }
            )
          }
          return new Response(JSON.stringify({ error: 'Not found' }), { status: 404 })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      const results = await client.sql<{ action: string; count: number }>(
        "SELECT action, count(*) as count FROM events GROUP BY action"
      )

      expect(results).toHaveLength(2)
      expect(receivedQuery).toBe("SELECT action, count(*) as count FROM events GROUP BY action")
    })
  })

  describe('Authorization Headers', () => {
    it('should include API key when using service binding', async () => {
      let receivedHeaders: Record<string, string> = {}

      const mockFetcher = {
        async fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
          receivedHeaders = Object.fromEntries(
            Object.entries(init?.headers ?? {}).map(([k, v]) => [k.toLowerCase(), v])
          )
          return new Response(JSON.stringify({ offset: '0', partition: 0 }), {
            headers: { 'Content-Type': 'application/json' },
          })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
        apiKey: 'secret-api-key',
      })

      await client.produce('events', { test: true })

      expect(receivedHeaders['authorization']).toBe('Bearer secret-api-key')
    })

    it('should not include authorization header when no API key provided', async () => {
      let receivedHeaders: Record<string, string> = {}

      const mockFetcher = {
        async fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
          receivedHeaders = Object.fromEntries(
            Object.entries(init?.headers ?? {}).map(([k, v]) => [k.toLowerCase(), v])
          )
          return new Response(JSON.stringify({ offset: '0', partition: 0 }), {
            headers: { 'Content-Type': 'application/json' },
          })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      await client.produce('events', { test: true })

      expect(receivedHeaders['authorization']).toBeUndefined()
    })
  })

  describe('Topic Operations', () => {
    it('should create topic via service binding', async () => {
      let createdTopic: { name: string; partitions: number } | null = null

      const mockFetcher = {
        async fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
          const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
          if (url.includes('/topics') && init?.method === 'POST') {
            const body = JSON.parse(init.body as string)
            createdTopic = body
            return new Response(JSON.stringify({ success: true }), {
              headers: { 'Content-Type': 'application/json' },
            })
          }
          return new Response(JSON.stringify({ error: 'Not found' }), { status: 404 })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      await client.createTopic('new-topic', { partitions: 4 })

      expect(createdTopic).toEqual({ name: 'new-topic', partitions: 4 })
    })

    it('should get topic metadata via service binding', async () => {
      const mockFetcher = {
        async fetch(input: RequestInfo | URL): Promise<Response> {
          const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
          if (url.includes('/metadata')) {
            return new Response(
              JSON.stringify({
                name: 'events',
                partitionCount: 3,
                partitions: [
                  { partition: 0, highWatermark: '100', lowWatermark: '0' },
                  { partition: 1, highWatermark: '150', lowWatermark: '10' },
                  { partition: 2, highWatermark: '80', lowWatermark: '5' },
                ],
              }),
              {
                headers: { 'Content-Type': 'application/json' },
              }
            )
          }
          return new Response(JSON.stringify({ error: 'Not found' }), { status: 404 })
        },
      }

      const client = new KafkaLakeClient({
        endpoint: 'http://kafkalake-service',
        serviceFetcher: mockFetcher,
      })

      const partitionCount = await client.getPartitionCount('events')

      expect(partitionCount).toBe(3)
    })
  })
})
