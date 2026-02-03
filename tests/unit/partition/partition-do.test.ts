/**
 * Unit tests for PartitionDO with SQLite WAL
 *
 * [RED] phase tests - these tests define the expected behavior
 * for PartitionDO using SQLite Write-Ahead Logging for durability.
 *
 * Tests cover:
 * - SQLite WAL initialization
 * - Message append with auto-increment offset
 * - Fetch messages by offset range
 * - WAL durability guarantees
 * - Concurrent append handling
 * - Message schema in SQLite
 * - WAL truncation/compaction trigger
 * - Durable Object state persistence
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import {
  env,
  createExecutionContext,
  waitOnExecutionContext,
  SELF,
  runInDurableObject,
} from 'cloudflare:test'
import { PartitionDO } from '../../../src/partition/index.js'
import { parseJsonWithBigInt } from '../../lib/bigint-json.js'
import { uniqueTestId } from '../../lib/unique-id.js'

// Helper to get a fresh partition DO instance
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
): Promise<{ offsets: bigint[] }> {
  const response = await stub.fetch(
    new Request('http://partition/produce', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ topic, partition, messages }),
    })
  )
  return parseJsonWithBigInt<{ offsets: bigint[] }>(response)
}

// Helper to read messages via HTTP
async function readMessages(
  stub: DurableObjectStub,
  startOffset: bigint,
  maxMessages: number
): Promise<{ messages: Array<{
  _offset: bigint
  _ts: bigint
  _partition: number
  _key?: string
  _value: unknown
}> }> {
  const response = await stub.fetch(
    new Request(
      `http://partition/read?startOffset=${startOffset}&maxMessages=${maxMessages}`,
      { method: 'GET' }
    )
  )
  return parseJsonWithBigInt(response)
}

// Helper to get metadata via HTTP
async function getMetadata(stub: DurableObjectStub): Promise<{
  topic: string
  partition: number
  highWatermark: bigint
  lowWatermark: bigint
  bufferSize: number
}> {
  const response = await stub.fetch(
    new Request('http://partition/metadata', { method: 'GET' })
  )
  return parseJsonWithBigInt(response)
}

describe('PartitionDO with SQLite WAL', () => {
  describe('SQLite WAL Initialization', () => {
    it('should initialize SQLite database on first access', async () => {
      const stub = getPartitionStub('init-test', 0)

      // Access the DO - should trigger SQLite initialization
      const metadata = await getMetadata(stub)

      expect(metadata.topic).toBe('')
      expect(metadata.partition).toBe(0)
      expect(metadata.highWatermark).toBe(0n)
    })

    it('should create messages table with correct schema', async () => {
      const stub = getPartitionStub('schema-test', 0)

      // Produce a message to trigger table creation
      await produceMessages(stub, 'schema-test', 0, [{ value: { test: true } }])

      // Verify table exists and has correct columns via internal API
      const response = await stub.fetch(
        new Request('http://partition/internal/schema', { method: 'GET' })
      )
      const schema = await response.json() as { columns: Array<{ name: string; type: string }> }

      // Expected schema for messages table
      // Note: offset and timestamp_ns are stored as TEXT to preserve BigInt precision
      // (JavaScript Number loses precision for values > 2^53-1)
      expect(schema.columns).toContainEqual({ name: 'offset', type: 'TEXT' })
      expect(schema.columns).toContainEqual({ name: 'timestamp_ns', type: 'TEXT' })
      expect(schema.columns).toContainEqual({ name: 'partition', type: 'INTEGER' })
      expect(schema.columns).toContainEqual({ name: 'key', type: 'BLOB' })
      expect(schema.columns).toContainEqual({ name: 'value', type: 'BLOB' })
    })

    it('should enable WAL journal mode', async () => {
      const stub = getPartitionStub('wal-mode-test', 0)

      // Produce a message to ensure DB is initialized
      await produceMessages(stub, 'wal-mode-test', 0, [{ value: 'init' }])

      // Check journal mode via internal API
      const response = await stub.fetch(
        new Request('http://partition/internal/journal-mode', { method: 'GET' })
      )
      const result = await response.json() as { journalMode: string }

      expect(result.journalMode).toBe('wal')
    })

    it('should set synchronous mode to NORMAL for WAL durability', async () => {
      const stub = getPartitionStub('sync-mode-test', 0)

      await produceMessages(stub, 'sync-mode-test', 0, [{ value: 'init' }])

      const response = await stub.fetch(
        new Request('http://partition/internal/sync-mode', { method: 'GET' })
      )
      const result = await response.json() as { synchronous: string }

      // NORMAL (1) is recommended for WAL mode
      expect(result.synchronous).toBe('normal')
    })

    it('should create index on offset column for efficient range queries', async () => {
      const stub = getPartitionStub('index-test', 0)

      await produceMessages(stub, 'index-test', 0, [{ value: 'init' }])

      const response = await stub.fetch(
        new Request('http://partition/internal/indexes', { method: 'GET' })
      )
      const result = await response.json() as { indexes: string[] }

      expect(result.indexes).toContain('idx_messages_offset')
    })
  })

  describe('Message Append with Auto-Increment Offset', () => {
    it('should assign offset 0 to first message', async () => {
      const stub = getPartitionStub('offset-first', 0)

      const result = await produceMessages(stub, 'offset-first', 0, [
        { value: { msg: 'first' } },
      ])

      expect(result.offsets).toEqual([0n])
    })

    it('should auto-increment offsets for sequential messages', async () => {
      const stub = getPartitionStub('offset-seq', 0)

      const r1 = await produceMessages(stub, 'offset-seq', 0, [{ value: 1 }])
      const r2 = await produceMessages(stub, 'offset-seq', 0, [{ value: 2 }])
      const r3 = await produceMessages(stub, 'offset-seq', 0, [{ value: 3 }])

      expect(r1.offsets[0]).toBe(0n)
      expect(r2.offsets[0]).toBe(1n)
      expect(r3.offsets[0]).toBe(2n)
    })

    it('should assign sequential offsets within a batch', async () => {
      const stub = getPartitionStub('offset-batch', 0)

      const result = await produceMessages(stub, 'offset-batch', 0, [
        { value: 'a' },
        { value: 'b' },
        { value: 'c' },
        { value: 'd' },
      ])

      expect(result.offsets).toEqual([0n, 1n, 2n, 3n])
    })

    it('should persist messages to SQLite immediately', async () => {
      const stub = getPartitionStub('persist-immediate', 0)

      await produceMessages(stub, 'persist-immediate', 0, [{ value: 'test' }])

      // Verify message is in SQLite (not just in-memory buffer)
      const response = await stub.fetch(
        new Request('http://partition/internal/sql-count', { method: 'GET' })
      )
      const result = await response.json() as { count: number }

      expect(result.count).toBe(1)
    })

    it('should update high watermark atomically with message insert', async () => {
      const stub = getPartitionStub('hwm-atomic', 0)

      // Produce 5 messages
      await produceMessages(stub, 'hwm-atomic', 0, [
        { value: 1 },
        { value: 2 },
        { value: 3 },
        { value: 4 },
        { value: 5 },
      ])

      const metadata = await getMetadata(stub)

      // High watermark should be 5 (next offset to assign)
      expect(metadata.highWatermark).toBe(5n)
    })

    it('should store message key correctly', async () => {
      const stub = getPartitionStub('key-test', 0)

      await produceMessages(stub, 'key-test', 0, [
        { key: 'user-123', value: { action: 'login' } },
      ])

      const { messages } = await readMessages(stub, 0n, 1)

      expect(messages[0]._key).toBe('user-123')
    })

    it('should store nanosecond timestamp', async () => {
      const stub = getPartitionStub('ts-test', 0)
      const beforeNs = BigInt(Date.now()) * 1_000_000n

      await produceMessages(stub, 'ts-test', 0, [{ value: 'timed' }])

      const afterNs = BigInt(Date.now()) * 1_000_000n
      const { messages } = await readMessages(stub, 0n, 1)

      // Timestamp should be between before and after (with some tolerance)
      expect(messages[0]._ts).toBeGreaterThanOrEqual(beforeNs)
      expect(messages[0]._ts).toBeLessThanOrEqual(afterNs + 1_000_000_000n)
    })
  })

  describe('Fetch Messages by Offset Range', () => {
    let stub: DurableObjectStub
    let topicName: string

    beforeEach(async () => {
      topicName = `fetch-range-${uniqueTestId()}`
      stub = getPartitionStub(topicName, 0)

      // Produce 10 messages
      await produceMessages(stub, topicName, 0, [
        { value: { n: 0 } },
        { value: { n: 1 } },
        { value: { n: 2 } },
        { value: { n: 3 } },
        { value: { n: 4 } },
        { value: { n: 5 } },
        { value: { n: 6 } },
        { value: { n: 7 } },
        { value: { n: 8 } },
        { value: { n: 9 } },
      ])
    })

    it('should fetch messages from start offset', async () => {
      const { messages } = await readMessages(stub, 0n, 10)

      expect(messages).toHaveLength(10)
      expect(messages[0]._offset).toBe(0n)
      expect(messages[9]._offset).toBe(9n)
    })

    it('should fetch messages from middle offset', async () => {
      const { messages } = await readMessages(stub, 5n, 10)

      expect(messages).toHaveLength(5)
      expect(messages[0]._offset).toBe(5n)
      expect(messages[4]._offset).toBe(9n)
    })

    it('should respect maxMessages limit', async () => {
      const { messages } = await readMessages(stub, 0n, 3)

      expect(messages).toHaveLength(3)
      expect(messages[0]._offset).toBe(0n)
      expect(messages[2]._offset).toBe(2n)
    })

    it('should return empty array for offset beyond high watermark', async () => {
      const { messages } = await readMessages(stub, 100n, 10)

      expect(messages).toHaveLength(0)
    })

    it('should fetch messages efficiently using SQL index', async () => {
      // This test verifies the query plan uses the index
      const response = await stub.fetch(
        new Request('http://partition/internal/query-plan?startOffset=5&maxMessages=3', {
          method: 'GET',
        })
      )
      const result = await response.json() as { plan: string }

      expect(result.plan).toContain('idx_messages_offset')
    })

    it('should preserve message value structure', async () => {
      const { messages } = await readMessages(stub, 0n, 1)

      expect((messages[0]._value as { n: number }).n).toBe(0)
    })

    it('should handle binary values correctly', async () => {
      const binaryStub = getPartitionStub('binary-test', 0)
      const binaryData = new Uint8Array([1, 2, 3, 4, 5])

      await produceMessages(binaryStub, 'binary-test', 0, [
        { value: Array.from(binaryData) },
      ])

      const { messages } = await readMessages(binaryStub, 0n, 1)

      expect(messages[0]._value).toEqual([1, 2, 3, 4, 5])
    })
  })

  describe('WAL Durability Guarantees', () => {
    it('should survive DO restart with messages intact', async () => {
      const topicName = `durability-restart-${uniqueTestId()}`
      const stub1 = getPartitionStub(topicName, 0)

      // Produce messages
      await produceMessages(stub1, topicName, 0, [
        { value: 'message-1' },
        { value: 'message-2' },
      ])

      // Simulate DO restart by getting a new stub
      // In vitest-pool-workers, this forces the DO to reload from storage
      const stub2 = getPartitionStub(topicName, 0)

      // Force a new instance (this is how miniflare handles DO resets)
      const metadata = await getMetadata(stub2)
      const { messages } = await readMessages(stub2, 0n, 10)

      expect(metadata.highWatermark).toBe(2n)
      expect(messages).toHaveLength(2)
      expect(messages[0]._value).toBe('message-1')
      expect(messages[1]._value).toBe('message-2')
    })

    it('should checkpoint WAL periodically', async () => {
      const stub = getPartitionStub('wal-checkpoint', 0)

      // Produce many messages to trigger checkpoint
      const messages = Array.from({ length: 100 }, (_, i) => ({
        value: { index: i },
      }))
      await produceMessages(stub, 'wal-checkpoint', 0, messages)

      // Check WAL status via internal API
      const response = await stub.fetch(
        new Request('http://partition/internal/wal-status', { method: 'GET' })
      )
      const result = await response.json() as {
        walPages: number
        checkpointCount: number
      }

      // WAL should be checkpointed (pages moved to main DB)
      expect(result.checkpointCount).toBeGreaterThan(0)
    })

    it('should handle crash recovery correctly', async () => {
      const topicName = `crash-recovery-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce messages
      await produceMessages(stub, topicName, 0, [
        { value: 'pre-crash-1' },
        { value: 'pre-crash-2' },
      ])

      // Simulate crash by forcing DB close and reopen via internal API
      const crashResponse = await stub.fetch(
        new Request('http://partition/internal/simulate-crash', { method: 'POST' })
      )
      await crashResponse.text() // Consume response to prevent isolated storage error

      // The crash simulation endpoint should exist and work
      expect(crashResponse.ok).toBe(true)

      // Messages should still be recoverable after crash
      const { messages } = await readMessages(stub, 0n, 10)

      expect(messages).toHaveLength(2)
    })

    it('should use transactions for atomic batch writes', async () => {
      const stub = getPartitionStub('txn-atomic', 0)

      // Produce a batch - should be all-or-nothing
      const result = await produceMessages(stub, 'txn-atomic', 0, [
        { value: 'txn-1' },
        { value: 'txn-2' },
        { value: 'txn-3' },
      ])

      expect(result.offsets).toHaveLength(3)

      // Verify all messages are persisted
      const { messages } = await readMessages(stub, 0n, 10)
      expect(messages).toHaveLength(3)
    })

    it('should rollback on partial batch failure', async () => {
      const stub = getPartitionStub('txn-rollback', 0)

      // First produce should succeed
      await produceMessages(stub, 'txn-rollback', 0, [{ value: 'good-1' }])

      // Try to produce with invalid data that causes failure
      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic: 'txn-rollback',
            partition: 0,
            messages: [
              { value: 'good-2' },
              { value: { $invalidValue: Symbol('cannot serialize') } },
            ],
          }),
        })
      )
      await response.text() // Consume response to prevent isolated storage error

      // The batch should fail
      expect(response.ok).toBe(false)

      // Original message should still be there, failed batch should not
      const { messages } = await readMessages(stub, 0n, 10)
      expect(messages).toHaveLength(1)
      expect(messages[0]._value).toBe('good-1')
    })
  })

  describe('Concurrent Append Handling', () => {
    it('should serialize concurrent appends correctly', async () => {
      const topicName = `concurrent-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Initialize the partition
      await produceMessages(stub, topicName, 0, [{ value: 'init' }])

      // Send concurrent produce requests
      const promises = Array.from({ length: 10 }, (_, i) =>
        produceMessages(stub, topicName, 0, [{ value: `concurrent-${i}` }])
      )

      const results = await Promise.all(promises)

      // Collect all offsets
      const allOffsets = results.flatMap((r) => r.offsets)

      // All offsets should be unique
      const uniqueOffsets = new Set(allOffsets.map((o) => o.toString()))
      expect(uniqueOffsets.size).toBe(10)

      // Offsets should be sequential (1-10, since 0 was init)
      const sortedOffsets = allOffsets.map(Number).sort((a, b) => a - b)
      expect(sortedOffsets).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
    })

    it('should handle concurrent reads during writes', async () => {
      const topicName = `read-write-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce initial messages
      await produceMessages(stub, topicName, 0, [
        { value: 'msg-0' },
        { value: 'msg-1' },
        { value: 'msg-2' },
      ])

      // Concurrent reads and writes
      const operations = [
        readMessages(stub, 0n, 10),
        produceMessages(stub, topicName, 0, [{ value: 'msg-3' }]),
        readMessages(stub, 0n, 10),
        produceMessages(stub, topicName, 0, [{ value: 'msg-4' }]),
      ]

      const results = await Promise.all(operations)

      // All operations should complete without error
      expect(results).toHaveLength(4)
    })

    it('should maintain FIFO order under concurrent load', async () => {
      const topicName = `fifo-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce messages with identifiable values
      const count = 50
      for (let i = 0; i < count; i++) {
        await produceMessages(stub, topicName, 0, [{ value: i }])
      }

      // Read all messages
      const { messages } = await readMessages(stub, 0n, count)

      // Verify FIFO order
      for (let i = 0; i < count; i++) {
        expect(messages[i]._offset).toBe(BigInt(i))
        expect(messages[i]._value).toBe(i)
      }
    })

    it('should use SQLite locking for concurrent access', async () => {
      const stub = getPartitionStub('locking-test', 0)

      // Check that EXCLUSIVE transaction is used
      const response = await stub.fetch(
        new Request('http://partition/internal/transaction-mode', { method: 'GET' })
      )
      const result = await response.json() as { mode: string }

      // Should use IMMEDIATE or EXCLUSIVE for write safety
      expect(['IMMEDIATE', 'EXCLUSIVE']).toContain(result.mode)
    })
  })

  describe('Message Schema in SQLite', () => {
    it('should store offset as INTEGER PRIMARY KEY', async () => {
      const stub = getPartitionStub('pk-test', 0)

      await produceMessages(stub, 'pk-test', 0, [{ value: 'test' }])

      const response = await stub.fetch(
        new Request('http://partition/internal/table-info', { method: 'GET' })
      )
      const result = await response.json() as {
        columns: Array<{ name: string; pk: boolean }>
      }

      const offsetCol = result.columns.find((c) => c.name === 'offset')
      expect(offsetCol?.pk).toBe(true)
    })

    it('should store timestamp as INTEGER (nanoseconds)', async () => {
      const stub = getPartitionStub('ts-schema', 0)

      await produceMessages(stub, 'ts-schema', 0, [{ value: 'test' }])

      const response = await stub.fetch(
        new Request('http://partition/internal/table-info', { method: 'GET' })
      )
      const result = await response.json() as {
        columns: Array<{ name: string; type: string }>
      }

      const tsCol = result.columns.find((c) => c.name === 'timestamp_ns')
      expect(tsCol?.type).toBe('INTEGER')
    })

    it('should store value as BLOB (CBOR encoded)', async () => {
      const stub = getPartitionStub('value-schema', 0)

      await produceMessages(stub, 'value-schema', 0, [
        { value: { complex: { nested: { data: [1, 2, 3] } } } },
      ])

      const response = await stub.fetch(
        new Request('http://partition/internal/table-info', { method: 'GET' })
      )
      const result = await response.json() as {
        columns: Array<{ name: string; type: string }>
      }

      const valueCol = result.columns.find((c) => c.name === 'value')
      expect(valueCol?.type).toBe('BLOB')
    })

    it('should store key as nullable BLOB', async () => {
      const stub = getPartitionStub('key-schema', 0)

      // Message without key
      await produceMessages(stub, 'key-schema', 0, [{ value: 'no-key' }])

      const { messages } = await readMessages(stub, 0n, 1)
      expect(messages[0]._key).toBeUndefined()
    })

    it('should handle large values (up to 128KB)', async () => {
      const stub = getPartitionStub('large-value', 0)

      // Create a 100KB value
      const largeValue = 'x'.repeat(100 * 1024)

      await produceMessages(stub, 'large-value', 0, [{ value: largeValue }])

      const { messages } = await readMessages(stub, 0n, 1)
      expect((messages[0]._value as string).length).toBe(100 * 1024)
    })

    it('should enforce NOT NULL constraint on required fields', async () => {
      const stub = getPartitionStub('not-null', 0)

      // Try to insert with null offset (should fail at app level)
      const response = await stub.fetch(
        new Request('http://partition/internal/insert-raw', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            offset: null,
            timestamp_ns: Date.now() * 1_000_000,
            partition: 0,
            value: 'test',
          }),
        })
      )
      await response.text() // Consume response to prevent isolated storage error

      expect(response.ok).toBe(false)
    })
  })

  describe('WAL Truncation/Compaction Trigger', () => {
    it('should trigger compaction when buffer exceeds threshold', async () => {
      const stub = getPartitionStub('compaction-trigger', 0)

      // Produce many messages to exceed buffer threshold
      const largeMessages = Array.from({ length: 1000 }, (_, i) => ({
        value: { index: i, data: 'x'.repeat(100) },
      }))

      await produceMessages(stub, 'compaction-trigger', 0, largeMessages)

      // Check if compaction was triggered
      const response = await stub.fetch(
        new Request('http://partition/internal/compaction-stats', { method: 'GET' })
      )
      const stats = await response.json() as {
        compactionCount: number
        lastCompactionOffset: bigint
      }

      expect(stats.compactionCount).toBeGreaterThan(0)
    })

    it('should flush to R2 and update low watermark', async () => {
      const stub = getPartitionStub('flush-lwm', 0)

      // Produce messages
      await produceMessages(stub, 'flush-lwm', 0, [
        { value: 'msg-1' },
        { value: 'msg-2' },
        { value: 'msg-3' },
      ])

      // Force flush
      const flushResponse = await stub.fetch(
        new Request('http://partition/flush', { method: 'POST' })
      )
      await flushResponse.text() // Consume response to prevent isolated storage error

      const metadata = await getMetadata(stub)

      // Low watermark should be updated after flush
      expect(metadata.lowWatermark).toBe(3n)
    })

    it('should truncate WAL entries after successful R2 flush', async () => {
      const stub = getPartitionStub('truncate-wal', 0)

      // Produce messages
      await produceMessages(stub, 'truncate-wal', 0, [
        { value: 'msg-1' },
        { value: 'msg-2' },
      ])

      // Get WAL size before flush
      const beforeResponse = await stub.fetch(
        new Request('http://partition/internal/wal-status', { method: 'GET' })
      )
      const beforeStatus = await beforeResponse.json() as { rowCount: number }
      const beforeCount = beforeStatus.rowCount

      // Force flush
      const flushResponse = await stub.fetch(
        new Request('http://partition/flush', { method: 'POST' })
      )
      await flushResponse.text() // Consume response to prevent isolated storage error

      // Get WAL size after flush
      const afterResponse = await stub.fetch(
        new Request('http://partition/internal/wal-status', { method: 'GET' })
      )
      const afterStatus = await afterResponse.json() as { rowCount: number }

      // WAL should have fewer entries after truncation
      expect(afterStatus.rowCount).toBeLessThan(beforeCount)
    })

    it('should preserve unflushed messages during truncation', async () => {
      const stub = getPartitionStub('preserve-unflushed', 0)

      // Produce initial batch
      await produceMessages(stub, 'preserve-unflushed', 0, [
        { value: 'batch1-1' },
        { value: 'batch1-2' },
      ])

      // Flush
      const flushResponse = await stub.fetch(
        new Request('http://partition/flush', { method: 'POST' })
      )
      await flushResponse.text() // Consume response to prevent isolated storage error

      // Produce more messages (unflushed)
      await produceMessages(stub, 'preserve-unflushed', 0, [
        { value: 'batch2-1' },
        { value: 'batch2-2' },
      ])

      // Verify unflushed messages are still readable
      const { messages } = await readMessages(stub, 2n, 10)

      expect(messages).toHaveLength(2)
      expect(messages[0]._value).toBe('batch2-1')
    })

    it('should checkpoint WAL when size exceeds threshold', async () => {
      const stub = getPartitionStub('checkpoint-threshold', 0)

      // Check WAL checkpoint threshold configuration
      const response = await stub.fetch(
        new Request('http://partition/internal/wal-config', { method: 'GET' })
      )
      const config = await response.json() as {
        checkpointThresholdPages: number
        autocheckpoint: number
      }

      // WAL should have reasonable auto-checkpoint threshold
      expect(config.autocheckpoint).toBeGreaterThan(0)
      expect(config.autocheckpoint).toBeLessThanOrEqual(1000)
    })

    it('should schedule compaction alarm for periodic cleanup', async () => {
      const stub = getPartitionStub('compaction-alarm', 0)

      // Produce messages to trigger alarm scheduling
      await produceMessages(stub, 'compaction-alarm', 0, [{ value: 'trigger' }])

      // Check if alarm is scheduled
      const response = await stub.fetch(
        new Request('http://partition/internal/alarm-status', { method: 'GET' })
      )
      const status = await response.json() as {
        alarmScheduled: boolean
        nextAlarmMs: number | null
      }

      expect(status.alarmScheduled).toBe(true)
    })
  })

  describe('Durable Object State Persistence', () => {
    it('should persist topic and partition metadata', async () => {
      const topicName = `persist-meta-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 5)

      // Initialize with topic and partition
      await produceMessages(stub, topicName, 5, [{ value: 'init' }])

      // Get metadata
      const metadata = await getMetadata(stub)

      expect(metadata.topic).toBe(topicName)
      expect(metadata.partition).toBe(5)
    })

    it('should restore high watermark after restart', async () => {
      const topicName = `restore-hwm-${uniqueTestId()}`

      // First instance
      const stub1 = getPartitionStub(topicName, 0)
      await produceMessages(stub1, topicName, 0, [
        { value: 'msg-1' },
        { value: 'msg-2' },
        { value: 'msg-3' },
      ])

      // Simulate restart
      const stub2 = getPartitionStub(topicName, 0)
      const metadata = await getMetadata(stub2)

      expect(metadata.highWatermark).toBe(3n)
    })

    it('should restore low watermark after restart', async () => {
      const topicName = `restore-lwm-${uniqueTestId()}`

      // First instance - produce and flush
      const stub1 = getPartitionStub(topicName, 0)
      await produceMessages(stub1, topicName, 0, [{ value: 'msg-1' }])
      const flushResponse = await stub1.fetch(
        new Request('http://partition/flush', { method: 'POST' })
      )
      await flushResponse.text() // Consume response to prevent isolated storage error

      // Simulate restart
      const stub2 = getPartitionStub(topicName, 0)
      const metadata = await getMetadata(stub2)

      expect(metadata.lowWatermark).toBe(1n)
    })

    it('should persist last flush timestamp', async () => {
      const topicName = `persist-flush-ts-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce and flush
      await produceMessages(stub, topicName, 0, [{ value: 'test' }])
      const flushResponse = await stub.fetch(
        new Request('http://partition/flush', { method: 'POST' })
      )
      await flushResponse.text() // Consume response to prevent isolated storage error

      // Get internal state
      const response = await stub.fetch(
        new Request('http://partition/internal/state', { method: 'GET' })
      )
      const state = await response.json() as { lastFlushAt: number }

      expect(state.lastFlushAt).toBeGreaterThan(0)
    })

    it('should store partition state in SQLite metadata table', async () => {
      const topicName = `state-table-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      await produceMessages(stub, topicName, 0, [{ value: 'test' }])

      // Verify metadata table exists
      const response = await stub.fetch(
        new Request('http://partition/internal/tables', { method: 'GET' })
      )
      const result = await response.json() as { tables: string[] }

      expect(result.tables).toContain('partition_meta')
    })

    it('should handle blockConcurrencyWhile for initialization', async () => {
      const topicName = `block-init-${uniqueTestId()}`

      // Multiple concurrent requests to a new partition
      const stub = getPartitionStub(topicName, 0)

      const promises = [
        getMetadata(stub),
        produceMessages(stub, topicName, 0, [{ value: 'concurrent-1' }]),
        produceMessages(stub, topicName, 0, [{ value: 'concurrent-2' }]),
      ]

      const results = await Promise.all(promises)

      // All requests should succeed after initialization completes
      expect(results).toHaveLength(3)
    })

    it('should use SQL storage API for DO persistence', async () => {
      const stub = getPartitionStub('sql-storage', 0)

      await produceMessages(stub, 'sql-storage', 0, [{ value: 'test' }])

      // Verify using Durable Object SQL storage
      const response = await stub.fetch(
        new Request('http://partition/internal/storage-type', { method: 'GET' })
      )
      const result = await response.json() as { storageType: string }

      expect(result.storageType).toBe('sql')
    })
  })

  describe('Error Handling', () => {
    it('should return 404 for unknown routes', async () => {
      const stub = getPartitionStub('error-404', 0)

      const response = await stub.fetch(
        new Request('http://partition/unknown', { method: 'GET' })
      )
      await response.text() // Consume response to prevent isolated storage error

      expect(response.status).toBe(404)
    })

    it('should return 500 with error message on failure', async () => {
      const stub = getPartitionStub('error-500', 0)

      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: 'invalid json{{{',
        })
      )

      expect(response.status).toBe(500)
      const error = await response.json() as { error: string }
      expect(error.error).toBeDefined()
    })

    it('should handle SQLite BUSY errors gracefully', async () => {
      const stub = getPartitionStub('busy-error', 0)

      // This test verifies that concurrent operations don't result in BUSY errors
      // (DO serialization should prevent this)
      const operations = Array.from({ length: 20 }, (_, i) =>
        produceMessages(stub, 'busy-error', 0, [{ value: `msg-${i}` }])
      )

      const results = await Promise.allSettled(operations)

      // All operations should succeed (no BUSY errors)
      const failures = results.filter((r) => r.status === 'rejected')
      expect(failures).toHaveLength(0)
    })
  })
})
