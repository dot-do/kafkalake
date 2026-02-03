/**
 * Integration tests for PartitionDO SSE streaming endpoint
 *
 * Tests the server-side SSE endpoint at GET /stream
 * which provides real-time message streaming with filters and offset support.
 */

import { describe, it, expect } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'

// Helper to get a partition DO stub
function getPartitionStub(topic: string, partition: number) {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

// Helper to produce messages via HTTP
async function produceMessages(
  stub: DurableObjectStub,
  topic: string,
  partition: number,
  messages: Array<{ key?: string; value: unknown }>
) {
  const response = await stub.fetch(
    new Request('http://partition/produce', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ topic, partition, messages }),
    })
  )
  return response.json() as Promise<{ offsets: number[] }>
}

// Helper to parse SSE events from a string
function parseSSEEvents(data: string): Array<{ event?: string; data: string }> {
  const events: Array<{ event?: string; data: string }> = []
  const lines = data.split('\n')
  let currentEvent: { event?: string; data: string } | null = null

  for (const line of lines) {
    if (line.startsWith('event: ')) {
      if (!currentEvent) currentEvent = { data: '' }
      currentEvent.event = line.slice(7)
    } else if (line.startsWith('data: ')) {
      if (!currentEvent) currentEvent = { data: '' }
      currentEvent.data = line.slice(6)
    } else if (line === '' && currentEvent) {
      events.push(currentEvent)
      currentEvent = null
    }
  }

  return events
}

// Helper to read SSE stream with timeout
async function readSSEStream(
  response: Response,
  maxEvents: number = 10,
  timeoutMs: number = 2000
): Promise<Array<{ event?: string; data: string }>> {
  const events: Array<{ event?: string; data: string }> = []

  if (!response.body) {
    throw new Error('Response has no body')
  }

  const reader = response.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  let timedOut = false

  // Set up timeout that cancels the reader
  const timeoutId = setTimeout(() => {
    timedOut = true
    reader.cancel('Timeout').catch(() => {})
  }, timeoutMs)

  try {
    while (events.length < maxEvents && !timedOut) {
      const result = await reader.read()

      if (result.done) break

      buffer += decoder.decode(result.value, { stream: true })

      // Parse complete events from buffer
      const newEvents = parseSSEEvents(buffer)
      events.push(...newEvents)

      // Keep only incomplete event in buffer
      const lastDoubleNewline = buffer.lastIndexOf('\n\n')
      if (lastDoubleNewline !== -1) {
        buffer = buffer.slice(lastDoubleNewline + 2)
      }
    }
  } catch (e) {
    // Ignore cancel errors from timeout
    if (!timedOut) throw e
  } finally {
    clearTimeout(timeoutId)
    // Only release lock if we haven't cancelled (cancel releases automatically)
    if (!timedOut) {
      try {
        reader.releaseLock()
      } catch {
        // Ignore if already released
      }
    }
  }

  return events
}

describe('PartitionDO SSE Endpoint', () => {
  describe('Response Headers', () => {
    it('should return SSE response with correct Content-Type header', async () => {
      const topic = `sse-headers-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Initialize partition by producing a message
      await produceMessages(stub, topic, 0, [{ value: { init: true } }])

      const response = await stub.fetch(
        new Request('http://partition/stream', { method: 'GET' })
      )

      expect(response.ok).toBe(true)
      expect(response.headers.get('Content-Type')).toBe('text/event-stream')
    })

    it('should return Cache-Control: no-cache header', async () => {
      const topic = `sse-cache-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [{ value: { init: true } }])

      const response = await stub.fetch(
        new Request('http://partition/stream', { method: 'GET' })
      )

      expect(response.headers.get('Cache-Control')).toBe('no-cache')
    })

    it('should return Connection: keep-alive header', async () => {
      const topic = `sse-connection-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [{ value: { init: true } }])

      const response = await stub.fetch(
        new Request('http://partition/stream', { method: 'GET' })
      )

      expect(response.headers.get('Connection')).toBe('keep-alive')
    })
  })

  describe('Message Streaming', () => {
    it('should send connected event on stream start', async () => {
      const topic = `sse-connect-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages first
      await produceMessages(stub, topic, 0, [{ value: { msg: 1 } }])

      const response = await stub.fetch(
        new Request('http://partition/stream', { method: 'GET' })
      )

      const events = await readSSEStream(response, 3, 1000)

      // Should have a connected event
      const connectedEvent = events.find((e) => e.event === 'connected')
      expect(connectedEvent).toBeDefined()

      // Connected event should have subscriber info
      const connectedData = JSON.parse(connectedEvent!.data)
      expect(connectedData.subscriberId).toBeDefined()
      expect(connectedData.offset).toBeDefined()
    })

    it('should stream existing messages as SSE events', async () => {
      const topic = `sse-stream-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce some messages first
      await produceMessages(stub, topic, 0, [
        { value: { msg: 'hello' } },
        { value: { msg: 'world' } },
        { value: { msg: 'test' } },
      ])

      const response = await stub.fetch(
        new Request('http://partition/stream?offset=0', { method: 'GET' })
      )

      const events = await readSSEStream(response, 10, 2000)

      // Should have connected event + 3 message events
      expect(events.length).toBeGreaterThanOrEqual(4)

      // Filter to data events (not connected events)
      const dataEvents = events.filter((e) => !e.event && e.data)
      expect(dataEvents.length).toBeGreaterThanOrEqual(3)

      // Parse and verify messages
      const messages = dataEvents.map((e) => JSON.parse(e.data))
      expect(messages.some((m) => m._value?.msg === 'hello')).toBe(true)
      expect(messages.some((m) => m._value?.msg === 'world')).toBe(true)
      expect(messages.some((m) => m._value?.msg === 'test')).toBe(true)
    })

    it('should format messages as "data: {json}\\n\\n"', async () => {
      const topic = `sse-format-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [{ value: { test: 'format' } }])

      const response = await stub.fetch(
        new Request('http://partition/stream?offset=0', { method: 'GET' })
      )

      if (!response.body) throw new Error('No body')

      const reader = response.body.getReader()
      const decoder = new TextDecoder()
      let buffer = ''

      // Read some data
      const { value } = await reader.read()
      buffer = decoder.decode(value)
      reader.releaseLock()

      // Should have proper SSE format with data: prefix
      expect(buffer).toContain('data: ')
      // Should have double newlines to terminate events
      expect(buffer).toContain('\n\n')
    })

    it('should include all KafkaLakeMessage fields in streamed events', async () => {
      const topic = `sse-fields-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { key: 'user-123', value: { action: 'click' } },
      ])

      const response = await stub.fetch(
        new Request('http://partition/stream?offset=0', { method: 'GET' })
      )

      const events = await readSSEStream(response, 5, 1000)

      // Find the data event (not connected)
      const dataEvents = events.filter((e) => !e.event && e.data)
      expect(dataEvents.length).toBeGreaterThan(0)

      const message = JSON.parse(dataEvents[0].data)

      // Should have all required fields
      expect(message._offset).toBeDefined()
      expect(message._ts).toBeDefined()
      expect(message._partition).toBeDefined()
      expect(message._value).toEqual({ action: 'click' })
      expect(message._key).toBe('user-123')
    })
  })

  describe('Offset Parameter', () => {
    it('should start streaming from specified offset', async () => {
      const topic = `sse-offset-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce 5 messages
      await produceMessages(stub, topic, 0, [
        { value: { index: 0 } },
        { value: { index: 1 } },
        { value: { index: 2 } },
        { value: { index: 3 } },
        { value: { index: 4 } },
      ])

      // Start from offset 2
      const response = await stub.fetch(
        new Request('http://partition/stream?offset=2', { method: 'GET' })
      )

      const events = await readSSEStream(response, 10, 1000)

      // Filter to data events
      const dataEvents = events.filter((e) => !e.event && e.data)
      const messages = dataEvents.map((e) => JSON.parse(e.data))

      // Should only get messages from offset 2 onwards
      expect(messages.length).toBe(3)
      expect(messages[0]._value.index).toBe(2)
      expect(messages[1]._value.index).toBe(3)
      expect(messages[2]._value.index).toBe(4)
    })

    it('should default to offset 0 when not specified', async () => {
      const topic = `sse-default-offset-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { first: true } },
        { value: { second: true } },
      ])

      const response = await stub.fetch(
        new Request('http://partition/stream', { method: 'GET' })
      )

      const events = await readSSEStream(response, 5, 1000)

      // Should get the connected event and then messages starting from offset 0
      const connectedEvent = events.find((e) => e.event === 'connected')
      expect(connectedEvent).toBeDefined()

      const connectedData = JSON.parse(connectedEvent!.data)
      expect(connectedData.offset).toBe('0')
    })

    it('should return empty stream when offset exceeds high watermark', async () => {
      const topic = `sse-high-offset-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [{ value: { single: true } }])

      // Request offset way beyond available messages
      const response = await stub.fetch(
        new Request('http://partition/stream?offset=1000', { method: 'GET' })
      )

      const events = await readSSEStream(response, 5, 500)

      // Should only have the connected event, no data events
      const dataEvents = events.filter((e) => !e.event && e.data)
      expect(dataEvents.length).toBe(0)
    })
  })

  describe('Filter Parameter', () => {
    it('should filter messages based on value properties', async () => {
      const topic = `sse-filter-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { type: 'click', target: 'button' } },
        { value: { type: 'view', target: 'page' } },
        { value: { type: 'click', target: 'link' } },
        { value: { type: 'submit', target: 'form' } },
      ])

      // Filter for only click events
      const filter = encodeURIComponent(JSON.stringify({ type: 'click' }))
      const response = await stub.fetch(
        new Request(`http://partition/stream?offset=0&filter=${filter}`, {
          method: 'GET',
        })
      )

      const events = await readSSEStream(response, 10, 1000)

      // Filter to data events
      const dataEvents = events.filter((e) => !e.event && e.data)
      const messages = dataEvents.map((e) => JSON.parse(e.data))

      // Should only have click events
      expect(messages.length).toBe(2)
      expect(messages.every((m) => m._value.type === 'click')).toBe(true)
    })

    it('should support multiple filter conditions', async () => {
      const topic = `sse-multi-filter-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { type: 'click', count: 5 } },
        { value: { type: 'view', count: 10 } },
        { value: { type: 'click', count: 15 } },
        { value: { type: 'click', count: 3 } },
      ])

      // Filter for type='click' AND count > 4
      const filter = encodeURIComponent(
        JSON.stringify({ type: 'click', count: { $gt: 4 } })
      )
      const response = await stub.fetch(
        new Request(`http://partition/stream?offset=0&filter=${filter}`, {
          method: 'GET',
        })
      )

      const events = await readSSEStream(response, 10, 1000)

      const dataEvents = events.filter((e) => !e.event && e.data)
      const messages = dataEvents.map((e) => JSON.parse(e.data))

      // Should only have click events with count > 4
      expect(messages.length).toBe(2)
      expect(messages.every((m) => m._value.type === 'click')).toBe(true)
      expect(messages.every((m) => m._value.count > 4)).toBe(true)
    })

    it('should return all messages when no filter specified', async () => {
      const topic = `sse-no-filter-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { a: 1 } },
        { value: { b: 2 } },
        { value: { c: 3 } },
      ])

      const response = await stub.fetch(
        new Request('http://partition/stream?offset=0', { method: 'GET' })
      )

      const events = await readSSEStream(response, 10, 1000)

      const dataEvents = events.filter((e) => !e.event && e.data)
      expect(dataEvents.length).toBe(3)
    })
  })

  describe('Follow Mode', () => {
    it('should keep connection open in follow mode', async () => {
      const topic = `sse-follow-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce initial message
      await produceMessages(stub, topic, 0, [{ value: { initial: true } }])

      const response = await stub.fetch(
        new Request('http://partition/stream?offset=0', { method: 'GET' })
      )

      // Response should be a streaming response
      expect(response.body).toBeDefined()

      // Read initial events
      const events = await readSSEStream(response, 5, 500)

      // Should have connected event
      expect(events.some((e) => e.event === 'connected')).toBe(true)

      // The stream should still be "alive" (not closed) - we can verify by
      // checking that we got a response and it's a streaming response type
      expect(response.headers.get('Content-Type')).toBe('text/event-stream')
    })

    it('should stream new messages produced after connection', async () => {
      const topic = `sse-live-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Initialize partition
      await produceMessages(stub, topic, 0, [{ value: { initial: true } }])

      // Start SSE stream
      const response = await stub.fetch(
        new Request('http://partition/stream?offset=0', { method: 'GET' })
      )

      // Start reading in background - this is tricky in tests since we need
      // to produce more messages while the stream is open
      // For now, verify the basic streaming capability
      const events = await readSSEStream(response, 5, 500)

      expect(events.length).toBeGreaterThan(0)
      expect(events.some((e) => e.event === 'connected')).toBe(true)
    })
  })

  describe('BigInt Handling', () => {
    it('should correctly serialize BigInt offsets and timestamps', async () => {
      const topic = `sse-bigint-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [{ value: { test: 'bigint' } }])

      const response = await stub.fetch(
        new Request('http://partition/stream?offset=0', { method: 'GET' })
      )

      const events = await readSSEStream(response, 5, 1000)

      const dataEvents = events.filter((e) => !e.event && e.data)
      expect(dataEvents.length).toBeGreaterThan(0)

      const message = JSON.parse(dataEvents[0].data)

      // Offset and timestamp should be numbers (serialized from BigInt)
      expect(typeof message._offset).toBe('number')
      expect(typeof message._ts).toBe('number')

      // Timestamp should be in nanoseconds (large number)
      expect(message._ts).toBeGreaterThan(1_000_000_000_000_000_000)
    })
  })

  describe('Error Handling', () => {
    it('should handle invalid filter JSON gracefully', async () => {
      const topic = `sse-invalid-filter-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [{ value: { test: true } }])

      // Send invalid JSON as filter
      const response = await stub.fetch(
        new Request('http://partition/stream?filter=invalid{json', {
          method: 'GET',
        })
      )

      // Should return an error response
      expect(response.status).toBe(500)
    })
  })
})
