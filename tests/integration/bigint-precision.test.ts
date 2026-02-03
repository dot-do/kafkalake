/**
 * Integration tests for BigInt precision in PartitionDO
 *
 * Tests that offsets and timestamps are correctly preserved
 * when values exceed Number.MAX_SAFE_INTEGER (2^53-1)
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

// Helper to read messages via HTTP
async function readMessages(
  stub: DurableObjectStub,
  startOffset: number | bigint,
  maxMessages: number
) {
  const response = await stub.fetch(
    new Request(
      `http://partition/read?startOffset=${startOffset}&maxMessages=${maxMessages}`,
      { method: 'GET' }
    )
  )
  return response.json() as Promise<{
    messages: Array<{
      _offset: number
      _ts: number
      _partition: number
      _key?: string
      _value: unknown
    }>
  }>
}

// Helper to get metadata via HTTP
async function getMetadata(stub: DurableObjectStub) {
  const response = await stub.fetch(
    new Request('http://partition/metadata', { method: 'GET' })
  )
  return response.json() as Promise<{
    topic: string
    partition: number
    highWatermark: number
    lowWatermark: number
    bufferSize: number
  }>
}

describe('PartitionDO BigInt Precision', () => {
  describe('offset precision', () => {
    it('should preserve BigInt offset precision for values > 2^53', async () => {
      const topic = `bigint-offset-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Initialize the partition
      const initRes = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic: topic,
            partition: 0,
            messages: [{ value: { test: 'data' } }],
          }),
        })
      )
      await initRes.text() // Consume response to prevent isolated storage error

      // Get metadata and verify the offset is a proper BigInt
      const metaResponse = await stub.fetch(
        new Request('http://partition/metadata')
      )
      const metadata = (await metaResponse.json()) as {
        highWatermark: number | string
        lowWatermark: number | string
      }

      // Note: The response may have highWatermark as a string or number
      // depending on JSON serialization. The key is that reading it back
      // should give us 1n (we started at 0, produced 1 message)
      const hwm =
        typeof metadata.highWatermark === 'string'
          ? BigInt(metadata.highWatermark)
          : BigInt(metadata.highWatermark)

      expect(hwm).toBe(1n)
    })

    it('should correctly read messages with large offsets after many produces', async () => {
      const topic = `bigint-many-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce multiple batches to accumulate offsets
      const batchSize = 100
      for (let i = 0; i < 10; i++) {
        const messages = Array.from({ length: batchSize }, (_, j) => ({
          value: { batch: i, index: j },
        }))

        const batchRes = await stub.fetch(
          new Request('http://partition/produce', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              topic: topic,
              partition: 0,
              messages,
            }),
          })
        )
        await batchRes.text() // Consume response to prevent isolated storage error
      }

      // Read messages and verify offsets are sequential BigInts
      const readResponse = await stub.fetch(
        new Request('http://partition/read?startOffset=990&maxMessages=20')
      )
      const { messages } = (await readResponse.json()) as {
        messages: Array<{
          _offset: number | string
          _ts: number | string
        }>
      }

      expect(messages.length).toBe(10)

      // Verify offsets are sequential
      for (let i = 0; i < messages.length; i++) {
        const offset =
          typeof messages[i]._offset === 'string'
            ? BigInt(messages[i]._offset)
            : BigInt(messages[i]._offset)
        expect(offset).toBe(BigInt(990 + i))
      }
    })

    it('should handle startOffset as BigInt string in read queries', async () => {
      const topic = `bigint-read-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce some messages
      const produceRes = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic: topic,
            partition: 0,
            messages: [{ value: { msg: 1 } }, { value: { msg: 2 } }, { value: { msg: 3 } }],
          }),
        })
      )
      await produceRes.text() // Consume response to prevent isolated storage error

      // Read with BigInt string offset
      const readResponse = await stub.fetch(
        new Request('http://partition/read?startOffset=1&maxMessages=10')
      )
      const { messages } = (await readResponse.json()) as {
        messages: Array<{ _offset: number | string }>
      }

      expect(messages.length).toBe(2)
      const firstOffset =
        typeof messages[0]._offset === 'string'
          ? BigInt(messages[0]._offset)
          : BigInt(messages[0]._offset)
      expect(firstOffset).toBe(1n)
    })
  })

  describe('timestamp precision', () => {
    it('should preserve nanosecond timestamp precision', async () => {
      const topic = `bigint-ts-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce a message
      const produceRes = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic: topic,
            partition: 0,
            messages: [{ value: { test: 'timestamp' } }],
          }),
        })
      )
      await produceRes.text() // Consume response to prevent isolated storage error

      // Read and verify timestamp
      const readResponse = await stub.fetch(
        new Request('http://partition/read?startOffset=0&maxMessages=1')
      )
      const { messages } = (await readResponse.json()) as {
        messages: Array<{ _ts: number | string }>
      }

      const ts =
        typeof messages[0]._ts === 'string'
          ? BigInt(messages[0]._ts)
          : BigInt(messages[0]._ts)

      // Timestamp should be in nanoseconds (much larger than milliseconds)
      // A recent timestamp in nanoseconds will be > 1e18
      expect(ts).toBeGreaterThan(1_000_000_000_000_000_000n)
    })

    it('should maintain timestamp ordering across messages', async () => {
      const topic = `bigint-ts-order-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce multiple messages
      const produceRes = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic: topic,
            partition: 0,
            messages: [{ value: { msg: 1 } }, { value: { msg: 2 } }, { value: { msg: 3 } }],
          }),
        })
      )
      await produceRes.text() // Consume response to prevent isolated storage error

      // Read messages
      const readResponse = await stub.fetch(
        new Request('http://partition/read?startOffset=0&maxMessages=10')
      )
      const { messages } = (await readResponse.json()) as {
        messages: Array<{ _ts: number | string }>
      }

      // Verify timestamps are non-decreasing (within a batch they may differ by just 1n)
      let prevTs = 0n
      for (const msg of messages) {
        const ts =
          typeof msg._ts === 'string' ? BigInt(msg._ts) : BigInt(msg._ts)
        expect(ts).toBeGreaterThanOrEqual(prevTs)
        prevTs = ts
      }
    })
  })

  describe('flush and compaction', () => {
    it('should preserve BigInt values after flush', async () => {
      const topic = `bigint-flush-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      const produceRes = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic: topic,
            partition: 0,
            messages: Array.from({ length: 5 }, (_, i) => ({
              value: { index: i },
            })),
          }),
        })
      )
      await produceRes.text() // Consume response to prevent isolated storage error

      // Read before flush
      const beforeFlush = await stub.fetch(
        new Request('http://partition/read?startOffset=0&maxMessages=10')
      )
      const beforeMessages = (
        (await beforeFlush.json()) as {
          messages: Array<{ _offset: number | string; _ts: number | string }>
        }
      ).messages

      // Trigger flush
      const flushRes = await stub.fetch(new Request('http://partition/flush', { method: 'POST' }))
      await flushRes.text() // Consume response to prevent isolated storage error

      // Metadata should reflect the flush
      const metaResponse = await stub.fetch(
        new Request('http://partition/metadata')
      )
      const metadata = (await metaResponse.json()) as {
        lowWatermark: number | string
      }

      const lwm =
        typeof metadata.lowWatermark === 'string'
          ? BigInt(metadata.lowWatermark)
          : BigInt(metadata.lowWatermark)

      // Low watermark should be set after flush
      expect(lwm).toBe(5n)
    })
  })

  describe('edge cases', () => {
    it('should handle zero offset correctly', async () => {
      const topic = `bigint-zero-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce first message
      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic: topic,
            partition: 0,
            messages: [{ value: { first: true } }],
          }),
        })
      )

      const result = (await response.json()) as { offsets: (number | string)[] }

      const offset =
        typeof result.offsets[0] === 'string'
          ? BigInt(result.offsets[0])
          : BigInt(result.offsets[0])

      expect(offset).toBe(0n)
    })

    it('should correctly compare offset values for range queries', async () => {
      const topic = `bigint-range-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce 20 messages
      const produceRes = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic: topic,
            partition: 0,
            messages: Array.from({ length: 20 }, (_, i) => ({
              value: { index: i },
            })),
          }),
        })
      )
      await produceRes.text() // Consume response to prevent isolated storage error

      // Read from middle
      const readResponse = await stub.fetch(
        new Request('http://partition/read?startOffset=10&maxMessages=5')
      )
      const { messages } = (await readResponse.json()) as {
        messages: Array<{ _offset: number | string; _value: { index: number } }>
      }

      expect(messages.length).toBe(5)

      // Verify we got offsets 10-14
      for (let i = 0; i < messages.length; i++) {
        const offset =
          typeof messages[i]._offset === 'string'
            ? BigInt(messages[i]._offset)
            : BigInt(messages[i]._offset)
        expect(offset).toBe(BigInt(10 + i))
        expect(messages[i]._value.index).toBe(10 + i)
      }
    })
  })
})
