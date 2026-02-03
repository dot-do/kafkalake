/**
 * Integration tests for PartitionDO
 *
 * Tests message production, reading, and flushing to R2
 * using the actual Durable Object implementation via miniflare.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import {
  uniqueTestId,
  getPartitionStub,
  produceViaHttp as produceMessages,
  readViaHttp as readMessages,
  getPartitionMetadata as getMetadata,
} from '../lib/do-helpers.js'

describe('PartitionDO', () => {
  describe('Message Production', () => {
    it('should produce messages', async () => {
      const topic = `produce-test-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic: topic,
            partition: 0,
            messages: [{ value: { hello: 'world' } }],
          }),
        })
      )

      expect(response.ok).toBe(true)
      const result = (await response.json()) as { offsets: number[] }
      expect(result.offsets).toHaveLength(1)
      expect(result.offsets[0]).toBe(0)
    })

    it('should produce multiple messages in batch', async () => {
      const topic = `produce-batch-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const result = await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
        { value: { msg: 3 } },
      ])

      expect(result.offsets).toHaveLength(3)
      expect(result.offsets).toEqual([0, 1, 2])
    })

    it('should assign sequential offsets across multiple produces', async () => {
      const topic = `produce-seq-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const result1 = await produceMessages(stub, topic, 0, [{ value: 'first' }])
      const result2 = await produceMessages(stub, topic, 0, [{ value: 'second' }])
      const result3 = await produceMessages(stub, topic, 0, [{ value: 'third' }])

      expect(result1.offsets[0]).toBe(0)
      expect(result2.offsets[0]).toBe(1)
      expect(result3.offsets[0]).toBe(2)
    })

    it('should store message keys correctly', async () => {
      const topic = `produce-key-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { key: 'user-123', value: { action: 'login' } },
      ])

      const { messages } = await readMessages(stub, 0, 1)
      expect(messages[0]._key).toBe('user-123')
    })
  })

  describe('Message Reading', () => {
    it('should read messages', async () => {
      const topic = `read-test-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce some messages first
      await produceMessages(stub, topic, 0, [
        { value: { msg: 'hello' } },
        { value: { msg: 'world' } },
      ])

      const { messages } = await readMessages(stub, 0, 10)

      expect(messages).toHaveLength(2)
      expect((messages[0]._value as { msg: string }).msg).toBe('hello')
      expect((messages[1]._value as { msg: string }).msg).toBe('world')
    })

    it('should respect startOffset parameter', async () => {
      const topic = `read-offset-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { index: 0 } },
        { value: { index: 1 } },
        { value: { index: 2 } },
        { value: { index: 3 } },
        { value: { index: 4 } },
      ])

      const { messages } = await readMessages(stub, 2, 10)

      expect(messages).toHaveLength(3)
      expect(messages[0]._offset).toBe(2)
      expect((messages[0]._value as { index: number }).index).toBe(2)
    })

    it('should respect maxMessages limit', async () => {
      const topic = `read-limit-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(
        stub,
        topic,
        0,
        Array.from({ length: 10 }, (_, i) => ({ value: { index: i } }))
      )

      const { messages } = await readMessages(stub, 0, 3)

      expect(messages).toHaveLength(3)
    })

    it('should return empty array when startOffset exceeds high watermark', async () => {
      const topic = `read-empty-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [{ value: 'test' }])

      const { messages } = await readMessages(stub, 100, 10)

      expect(messages).toHaveLength(0)
    })

    it('should include timestamp and partition in messages', async () => {
      const topic = `read-meta-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const beforeTime = Date.now() * 1_000_000 // nanoseconds
      await produceMessages(stub, topic, 0, [{ value: 'test' }])
      const afterTime = Date.now() * 1_000_000 + 1_000_000_000 // add 1 second tolerance

      const { messages } = await readMessages(stub, 0, 1)

      expect(messages[0]._partition).toBe(0)
      expect(messages[0]._ts).toBeGreaterThanOrEqual(beforeTime)
      expect(messages[0]._ts).toBeLessThanOrEqual(afterTime)
    })
  })

  describe('Flush to R2', () => {
    it('should flush to R2', async () => {
      const topic = `flush-test-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce some messages
      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
        { value: { msg: 3 } },
      ])

      // Flush to R2
      const flushResponse = await stub.fetch(
        new Request('http://partition/flush', { method: 'POST' })
      )

      expect(flushResponse.ok).toBe(true)
      const flushResult = (await flushResponse.json()) as { success: boolean }
      expect(flushResult.success).toBe(true)
    })

    it('should update low watermark after flush', async () => {
      const topic = `flush-lwm-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
        { value: { msg: 3 } },
      ])

      // Check metadata before flush
      const beforeMeta = await getMetadata(stub)
      expect(beforeMeta.lowWatermark).toBe(0)

      // Flush
      const flushRes = await stub.fetch(new Request('http://partition/flush', { method: 'POST' }))
      await flushRes.text() // Consume response to prevent isolated storage error

      // Check metadata after flush
      const afterMeta = await getMetadata(stub)
      expect(afterMeta.lowWatermark).toBe(3)
    })

    it('should handle empty flush gracefully', async () => {
      const topic = `flush-empty-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Flush without producing any messages
      const flushResponse = await stub.fetch(
        new Request('http://partition/flush', { method: 'POST' })
      )
      await flushResponse.text() // Consume response to prevent isolated storage error

      expect(flushResponse.ok).toBe(true)
    })

    it('should truncate WAL after flush', async () => {
      const topic = `flush-truncate-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
      ])

      // Check SQL count before flush
      const beforeResponse = await stub.fetch(
        new Request('http://partition/internal/sql-count', { method: 'GET' })
      )
      const beforeResult = (await beforeResponse.json()) as { count: number }
      expect(beforeResult.count).toBe(2)

      // Flush
      const flushRes2 = await stub.fetch(new Request('http://partition/flush', { method: 'POST' }))
      await flushRes2.text() // Consume response to prevent isolated storage error

      // Check SQL count after flush (should be truncated)
      const afterResponse = await stub.fetch(
        new Request('http://partition/internal/sql-count', { method: 'GET' })
      )
      const afterResult = (await afterResponse.json()) as { count: number }
      expect(afterResult.count).toBe(0)
    })
  })

  describe('Metadata Operations', () => {
    it('should return correct metadata', async () => {
      const topic = `meta-test-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
        { value: { msg: 3 } },
      ])

      const metadata = await getMetadata(stub)

      expect(metadata.topic).toBe(topic)
      expect(metadata.partition).toBe(0)
      expect(metadata.highWatermark).toBe(3)
      expect(metadata.lowWatermark).toBe(0)
      expect(metadata.bufferSize).toBe(3)
    })

    it('should persist metadata across instances', async () => {
      const topic = `meta-persist-${uniqueTestId()}`

      // First instance
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [{ value: 'test' }])

      // Get another stub (simulates restart)
      const stub2 = getPartitionStub(topic, 0)
      const metadata = await getMetadata(stub2)

      expect(metadata.topic).toBe(topic)
      expect(metadata.highWatermark).toBe(1)
    })
  })

  describe('Concurrent Operations', () => {
    it('should handle concurrent produces correctly', async () => {
      const topic = `concurrent-produce-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Initialize partition
      await produceMessages(stub, topic, 0, [{ value: 'init' }])

      // Concurrent produces
      const promises = Array.from({ length: 10 }, (_, i) =>
        produceMessages(stub, topic, 0, [{ value: `concurrent-${i}` }])
      )

      const results = await Promise.all(promises)

      // All offsets should be unique
      const allOffsets = results.flatMap((r) => r.offsets)
      const uniqueOffsets = new Set(allOffsets)
      expect(uniqueOffsets.size).toBe(10)

      // Offsets should be sequential (1-10, since 0 was init)
      const sortedOffsets = allOffsets.sort((a, b) => a - b)
      expect(sortedOffsets).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
    })

    it('should handle concurrent reads and writes', async () => {
      const topic = `concurrent-rw-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce initial messages
      await produceMessages(stub, topic, 0, [
        { value: { n: 0 } },
        { value: { n: 1 } },
        { value: { n: 2 } },
      ])

      // Mix of reads and writes
      const operations = [
        readMessages(stub, 0, 10),
        produceMessages(stub, topic, 0, [{ value: { n: 3 } }]),
        readMessages(stub, 0, 10),
        produceMessages(stub, topic, 0, [{ value: { n: 4 } }]),
      ]

      const results = await Promise.all(operations)

      // All operations should complete
      expect(results).toHaveLength(4)
    })
  })

  describe('Error Handling', () => {
    it('should return 404 for unknown routes', async () => {
      const stub = getPartitionStub('error-test', 0)

      const response = await stub.fetch(
        new Request('http://partition/unknown', { method: 'GET' })
      )
      await response.text() // Consume response to prevent isolated storage error

      expect(response.status).toBe(404)
    })

    it('should return 500 for invalid JSON', async () => {
      const stub = getPartitionStub('error-json', 0)

      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: 'invalid json{{{',
        })
      )
      await response.text() // Consume response to prevent isolated storage error

      expect(response.status).toBe(500)
    })
  })

  describe('BigInt Handling', () => {
    it('should correctly handle BigInt offsets in response', async () => {
      const topic = `bigint-test-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce many messages
      const messages = Array.from({ length: 100 }, (_, i) => ({
        value: { index: i },
      }))
      await produceMessages(stub, topic, 0, messages)

      // Read messages
      const { messages: readMsgs } = await readMessages(stub, 50, 10)

      // Verify offsets are correctly returned
      expect(readMsgs).toHaveLength(10)
      expect(readMsgs[0]._offset).toBe(50)
      expect(readMsgs[9]._offset).toBe(59)
    })

    it('should handle BigInt timestamps correctly', async () => {
      const topic = `bigint-ts-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [{ value: 'test' }])

      const { messages } = await readMessages(stub, 0, 1)

      // Timestamp should be in nanoseconds (large number)
      const ts = messages[0]._ts
      expect(ts).toBeGreaterThan(1_000_000_000_000_000_000)
    })
  })
})
