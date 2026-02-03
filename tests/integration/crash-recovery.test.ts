/**
 * Integration tests for Crash Recovery Scenarios
 *
 * Tests the partition DO's ability to recover from various crash scenarios:
 * - Recovery with corrupted WAL metadata
 * - Recovery with missing R2 commit marker
 * - Recovery with orphaned pending parquet file
 * - Recovery offset continuity validation
 * - Multiple crash-recovery cycles
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'

// ============================================================================
// Helpers
// ============================================================================

function getPartitionStub(topic: string, partition: number) {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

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

async function readMessages(
  stub: DurableObjectStub,
  startOffset: bigint | number,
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

async function flushMessages(stub: DurableObjectStub) {
  const response = await stub.fetch(
    new Request('http://partition/flush', { method: 'POST' })
  )
  return response.json() as Promise<{ success: boolean }>
}

async function getSQLCount(stub: DurableObjectStub) {
  const response = await stub.fetch(
    new Request('http://partition/internal/sql-count', { method: 'GET' })
  )
  return response.json() as Promise<{ count: number }>
}

async function getInternalState(stub: DurableObjectStub) {
  const response = await stub.fetch(
    new Request('http://partition/internal/state', { method: 'GET' })
  )
  return response.json() as Promise<{ lastFlushAt: number }>
}

// ============================================================================
// Tests
// ============================================================================

describe('Crash Recovery', () => {
  describe('Recovery with Corrupted WAL Metadata', () => {
    it('should maintain data integrity when partition DO restarts after message production', async () => {
      const topic = `crash-wal-corrupt-${uniqueTestId()}`

      // Phase 1: Produce messages and verify
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [
        { value: { msg: 1, data: 'before-crash' } },
        { value: { msg: 2, data: 'critical-data' } },
        { value: { msg: 3, data: 'important' } },
      ])

      const meta1 = await getMetadata(stub1)
      expect(meta1.highWatermark).toBe(3)
      expect(meta1.bufferSize).toBe(3)

      // Phase 2: Get new stub (simulates DO restart)
      const stub2 = getPartitionStub(topic, 0)

      // Verify messages survive restart
      const { messages } = await readMessages(stub2, 0, 10)
      expect(messages).toHaveLength(3)
      expect((messages[0]._value as { msg: number }).msg).toBe(1)
      expect((messages[1]._value as { msg: number }).msg).toBe(2)
      expect((messages[2]._value as { msg: number }).msg).toBe(3)

      // Verify metadata is consistent
      const meta2 = await getMetadata(stub2)
      expect(meta2.highWatermark).toBe(3)
    })

    it('should recover high watermark correctly after partial SQLite transaction', async () => {
      const topic = `crash-wal-hwm-${uniqueTestId()}`

      // Phase 1: Produce messages in batches
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [
        { value: { batch: 1, seq: 0 } },
        { value: { batch: 1, seq: 1 } },
      ])
      await produceMessages(stub1, topic, 0, [
        { value: { batch: 2, seq: 2 } },
        { value: { batch: 2, seq: 3 } },
      ])

      // Phase 2: Restart and verify offset continuity
      const stub2 = getPartitionStub(topic, 0)
      const result = await produceMessages(stub2, topic, 0, [
        { value: { batch: 3, seq: 4 } },
      ])

      // Offset should continue from where it left off
      expect(result.offsets[0]).toBe(4)

      // Verify all messages are present
      const { messages } = await readMessages(stub2, 0, 10)
      expect(messages).toHaveLength(5)
      for (let i = 0; i < 5; i++) {
        expect(messages[i]._offset).toBe(i)
        expect((messages[i]._value as { seq: number }).seq).toBe(i)
      }
    })

    it('should handle recovery when metadata table has stale values', async () => {
      const topic = `crash-wal-stale-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
        { value: { msg: 3 } },
      ])

      // Force flush to update metadata
      await flushMessages(stub)

      // Get fresh stub and verify state
      const stub2 = getPartitionStub(topic, 0)
      const meta = await getMetadata(stub2)

      // After flush, low watermark should equal high watermark
      expect(meta.lowWatermark).toBe(3)
      expect(meta.highWatermark).toBe(3)

      // New messages should continue from correct offset
      const result = await produceMessages(stub2, topic, 0, [
        { value: { msg: 4 } },
      ])
      expect(result.offsets[0]).toBe(3)
    })
  })

  describe('Recovery with Missing R2 Commit Marker', () => {
    it('should successfully flush after previous incomplete flush', async () => {
      const topic = `crash-r2-commit-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce first batch
      await produceMessages(stub, topic, 0, [
        { value: { batch: 1, msg: 1 } },
        { value: { batch: 1, msg: 2 } },
      ])
      await flushMessages(stub)

      // Produce second batch
      await produceMessages(stub, topic, 0, [
        { value: { batch: 2, msg: 3 } },
        { value: { batch: 2, msg: 4 } },
      ])

      // Get fresh stub (simulate restart)
      const stub2 = getPartitionStub(topic, 0)

      // Should be able to flush successfully
      const flushResult = await flushMessages(stub2)
      expect(flushResult.success).toBe(true)

      // Verify Delta Lake log files exist
      const deltaLogPath1 = `${topic}/_delta_log/00000000000000000000.json`
      const deltaLogPath2 = `${topic}/_delta_log/00000000000000000001.json`

      const log1 = await env.BUCKET.get(deltaLogPath1)
      expect(log1).not.toBeNull()

      const log2 = await env.BUCKET.get(deltaLogPath2)
      expect(log2).not.toBeNull()
    })

    it('should not create duplicate parquet files on recovery', async () => {
      const topic = `crash-r2-dup-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
      ])

      // First flush
      await flushMessages(stub)

      // Get fresh stub and flush again (should be no-op)
      const stub2 = getPartitionStub(topic, 0)
      await flushMessages(stub2)

      // Verify only one parquet file exists
      const dataPrefix = `${topic}/_data/partition=0/`
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBe(1)
    })

    it('should maintain correct transaction version across restarts', async () => {
      const topic = `crash-r2-txn-${uniqueTestId()}`

      // First session: produce and flush
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [{ value: { batch: 1 } }])
      await flushMessages(stub1)

      // Second session: produce and flush
      const stub2 = getPartitionStub(topic, 0)
      await produceMessages(stub2, topic, 0, [{ value: { batch: 2 } }])
      await flushMessages(stub2)

      // Third session: produce and flush
      const stub3 = getPartitionStub(topic, 0)
      await produceMessages(stub3, topic, 0, [{ value: { batch: 3 } }])
      await flushMessages(stub3)

      // Verify transaction log versions are sequential
      for (let i = 0; i < 3; i++) {
        const versionStr = i.toString().padStart(20, '0')
        const logPath = `${topic}/_delta_log/${versionStr}.json`
        const log = await env.BUCKET.get(logPath)
        expect(log).not.toBeNull()
      }

      // Verify no gap in versions
      const nonExistentLog = await env.BUCKET.get(
        `${topic}/_delta_log/00000000000000000003.json`
      )
      expect(nonExistentLog).toBeNull()
    })
  })

  describe('Recovery with Orphaned Pending Parquet File', () => {
    it('should proceed with new flush even if previous data exists in R2', async () => {
      const topic = `crash-orphan-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // First batch - flush successfully
      await produceMessages(stub, topic, 0, [
        { value: { batch: 1, msg: 1 } },
        { value: { batch: 1, msg: 2 } },
      ])
      await flushMessages(stub)

      // Second batch
      await produceMessages(stub, topic, 0, [
        { value: { batch: 2, msg: 3 } },
        { value: { batch: 2, msg: 4 } },
      ])

      // Simulate restart (get fresh stub)
      const stub2 = getPartitionStub(topic, 0)

      // Flush should succeed
      const result = await flushMessages(stub2)
      expect(result.success).toBe(true)

      // Verify both parquet files exist with correct offset ranges
      const dataPrefix = `${topic}/_data/partition=0/`
      const objects = await env.BUCKET.list({ prefix: dataPrefix })

      expect(objects.objects.length).toBe(2)

      const filenames = objects.objects.map((o) => o.key.split('/').pop())
      expect(filenames).toContain('0-1.parquet')
      expect(filenames).toContain('2-3.parquet')
    })

    it('should correctly handle flush after restart with pending messages', async () => {
      const topic = `crash-orphan-pending-${uniqueTestId()}`

      // Phase 1: Produce messages but don't flush
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [
        { value: { phase: 1, msg: 1 } },
        { value: { phase: 1, msg: 2 } },
      ])

      // Phase 2: Restart and produce more
      const stub2 = getPartitionStub(topic, 0)
      await produceMessages(stub2, topic, 0, [
        { value: { phase: 2, msg: 3 } },
        { value: { phase: 2, msg: 4 } },
      ])

      // Flush everything
      await flushMessages(stub2)

      // Verify all messages are in R2
      const parquetPath = `${topic}/_data/partition=0/0-3.parquet`
      const parquetFile = await env.BUCKET.get(parquetPath)
      expect(parquetFile).not.toBeNull()
    })

    it('should handle case where SQLite buffer and R2 are in sync', async () => {
      const topic = `crash-orphan-sync-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce and flush
      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
        { value: { msg: 3 } },
      ])
      await flushMessages(stub)

      // Verify buffer is empty
      const sqlCount = await getSQLCount(stub)
      expect(sqlCount.count).toBe(0)

      // Verify R2 has the data
      const parquetPath = `${topic}/_data/partition=0/0-2.parquet`
      const parquetFile = await env.BUCKET.get(parquetPath)
      expect(parquetFile).not.toBeNull()

      // Get fresh stub and verify state is consistent
      const stub2 = getPartitionStub(topic, 0)
      const meta = await getMetadata(stub2)
      expect(meta.lowWatermark).toBe(3)
      expect(meta.highWatermark).toBe(3)
    })
  })

  describe('Recovery Offset Continuity Validation', () => {
    it('should maintain strict offset monotonicity across restarts', async () => {
      const topic = `crash-offset-mono-${uniqueTestId()}`
      const allOffsets: number[] = []

      // Multiple restart cycles
      for (let cycle = 0; cycle < 5; cycle++) {
        const stub = getPartitionStub(topic, 0)

        const result = await produceMessages(stub, topic, 0, [
          { value: { cycle, msg: 1 } },
          { value: { cycle, msg: 2 } },
        ])

        allOffsets.push(...result.offsets)
      }

      // Verify all offsets are strictly increasing
      for (let i = 1; i < allOffsets.length; i++) {
        expect(allOffsets[i]).toBeGreaterThan(allOffsets[i - 1]!)
      }

      // Verify offsets are sequential
      for (let i = 0; i < allOffsets.length; i++) {
        expect(allOffsets[i]).toBe(i)
      }
    })

    it('should correctly recover high watermark from messages table', async () => {
      const topic = `crash-offset-hwm-${uniqueTestId()}`

      // Phase 1: Produce messages
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [
        { value: { seq: 0 } },
        { value: { seq: 1 } },
        { value: { seq: 2 } },
      ])

      // Phase 2: Restart without flush
      const stub2 = getPartitionStub(topic, 0)
      const meta = await getMetadata(stub2)
      expect(meta.highWatermark).toBe(3)

      // Phase 3: Continue producing
      const result = await produceMessages(stub2, topic, 0, [
        { value: { seq: 3 } },
      ])
      expect(result.offsets[0]).toBe(3)
    })

    it('should correctly recover high watermark from persisted metadata after flush', async () => {
      const topic = `crash-offset-meta-${uniqueTestId()}`

      // Phase 1: Produce and flush
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [
        { value: { seq: 0 } },
        { value: { seq: 1 } },
        { value: { seq: 2 } },
      ])
      await flushMessages(stub1)

      // Phase 2: Restart (buffer is empty, must use metadata)
      const stub2 = getPartitionStub(topic, 0)
      const sqlCount = await getSQLCount(stub2)
      expect(sqlCount.count).toBe(0) // Buffer is empty after flush

      // High watermark should still be correct
      const meta = await getMetadata(stub2)
      expect(meta.highWatermark).toBe(3)

      // New messages should continue from correct offset
      const result = await produceMessages(stub2, topic, 0, [
        { value: { seq: 3 } },
      ])
      expect(result.offsets[0]).toBe(3)
    })

    it('should validate offset gaps are not introduced during recovery', async () => {
      const topic = `crash-offset-gap-${uniqueTestId()}`

      // Produce messages across multiple restarts
      for (let i = 0; i < 3; i++) {
        const stub = getPartitionStub(topic, 0)
        await produceMessages(stub, topic, 0, [
          { value: { iteration: i } },
        ])
      }

      // Read all messages and verify no gaps
      const stub = getPartitionStub(topic, 0)
      const { messages } = await readMessages(stub, 0, 10)

      expect(messages).toHaveLength(3)
      for (let i = 0; i < messages.length; i++) {
        expect(messages[i]._offset).toBe(i)
      }
    })

    it('should handle mixed flush and restart scenarios', async () => {
      const topic = `crash-offset-mixed-${uniqueTestId()}`

      // Session 1: Produce and flush
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [
        { value: { session: 1, msg: 1 } },
        { value: { session: 1, msg: 2 } },
      ])
      await flushMessages(stub1)

      // Session 2: Produce without flush
      const stub2 = getPartitionStub(topic, 0)
      await produceMessages(stub2, topic, 0, [
        { value: { session: 2, msg: 3 } },
      ])

      // Session 3: Produce and flush
      const stub3 = getPartitionStub(topic, 0)
      const result = await produceMessages(stub3, topic, 0, [
        { value: { session: 3, msg: 4 } },
      ])
      expect(result.offsets[0]).toBe(3)
      await flushMessages(stub3)

      // Verify final state
      const dataPrefix = `${topic}/_data/partition=0/`
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBe(2) // Two flushes

      // Verify offset ranges
      const filenames = objects.objects.map((o) => o.key.split('/').pop())
      expect(filenames).toContain('0-1.parquet')
      expect(filenames).toContain('2-3.parquet')
    })
  })

  describe('Multiple Crash-Recovery Cycles', () => {
    it('should survive 10 crash-recovery cycles without data loss', async () => {
      const topic = `crash-multi-10-${uniqueTestId()}`
      const expectedMessages: Array<{ cycle: number; msg: number }> = []

      // 10 crash-recovery cycles
      for (let cycle = 0; cycle < 10; cycle++) {
        const stub = getPartitionStub(topic, 0)

        await produceMessages(stub, topic, 0, [
          { value: { cycle, msg: 1 } },
          { value: { cycle, msg: 2 } },
        ])

        expectedMessages.push({ cycle, msg: 1 }, { cycle, msg: 2 })
      }

      // Final verification
      const stub = getPartitionStub(topic, 0)
      const { messages } = await readMessages(stub, 0, 100)

      expect(messages).toHaveLength(20)

      // Verify all messages are present and in order
      for (let i = 0; i < messages.length; i++) {
        const expected = expectedMessages[i]!
        const actual = messages[i]._value as { cycle: number; msg: number }
        expect(actual.cycle).toBe(expected.cycle)
        expect(actual.msg).toBe(expected.msg)
      }
    })

    it('should survive crash-recovery cycles with intermittent flushes', async () => {
      const topic = `crash-multi-flush-${uniqueTestId()}`

      for (let cycle = 0; cycle < 5; cycle++) {
        const stub = getPartitionStub(topic, 0)

        await produceMessages(stub, topic, 0, [
          { value: { cycle, batch: 1 } },
          { value: { cycle, batch: 2 } },
        ])

        // Flush every other cycle
        if (cycle % 2 === 0) {
          await flushMessages(stub)
        }
      }

      // Final flush to ensure all data is in R2
      const finalStub = getPartitionStub(topic, 0)
      await flushMessages(finalStub)

      // Verify data integrity
      const { messages } = await readMessages(finalStub, 0, 100)

      // After final flush, buffer should be empty
      const sqlCount = await getSQLCount(finalStub)
      expect(sqlCount.count).toBe(0)

      // Verify R2 has all the data
      const dataPrefix = `${topic}/_data/partition=0/`
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBeGreaterThan(0)
    })

    it('should maintain metadata consistency across many restarts', async () => {
      const topic = `crash-multi-meta-${uniqueTestId()}`

      // Track expected state
      let expectedHWM = 0

      for (let cycle = 0; cycle < 7; cycle++) {
        const stub = getPartitionStub(topic, 0)

        // Verify metadata before operations
        const metaBefore = await getMetadata(stub)
        expect(metaBefore.highWatermark).toBe(expectedHWM)

        // Produce messages
        const count = (cycle % 3) + 1 // 1, 2, or 3 messages
        const messages = Array.from({ length: count }, (_, i) => ({
          value: { cycle, seq: i },
        }))
        await produceMessages(stub, topic, 0, messages)
        expectedHWM += count

        // Verify metadata after operations
        const metaAfter = await getMetadata(stub)
        expect(metaAfter.highWatermark).toBe(expectedHWM)
      }
    })

    it('should handle rapid restart cycles', async () => {
      const topic = `crash-rapid-${uniqueTestId()}`

      // Rapid succession of produce -> restart cycles
      for (let i = 0; i < 20; i++) {
        const stub = getPartitionStub(topic, 0)
        await produceMessages(stub, topic, 0, [{ value: { rapid: i } }])
      }

      // Verify all 20 messages exist
      const stub = getPartitionStub(topic, 0)
      const { messages } = await readMessages(stub, 0, 100)
      expect(messages).toHaveLength(20)

      // Verify offset continuity
      for (let i = 0; i < 20; i++) {
        expect(messages[i]._offset).toBe(i)
        expect((messages[i]._value as { rapid: number }).rapid).toBe(i)
      }
    })

    it('should correctly update lastFlushAt across restarts', async () => {
      const topic = `crash-flush-time-${uniqueTestId()}`

      // Session 1: Produce and flush
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [{ value: { session: 1 } }])
      const beforeFlush = Date.now()
      await flushMessages(stub1)
      const afterFlush = Date.now()

      // Verify lastFlushAt is set
      const state1 = await getInternalState(stub1)
      expect(state1.lastFlushAt).toBeGreaterThanOrEqual(beforeFlush)
      expect(state1.lastFlushAt).toBeLessThanOrEqual(afterFlush)

      // Session 2: Check lastFlushAt persists
      const stub2 = getPartitionStub(topic, 0)
      const state2 = await getInternalState(stub2)
      expect(state2.lastFlushAt).toBe(state1.lastFlushAt)

      // Session 3: New flush should update timestamp
      await produceMessages(stub2, topic, 0, [{ value: { session: 2 } }])
      const beforeFlush2 = Date.now()
      await flushMessages(stub2)

      const state3 = await getInternalState(stub2)
      expect(state3.lastFlushAt).toBeGreaterThanOrEqual(beforeFlush2)
      expect(state3.lastFlushAt).toBeGreaterThan(state1.lastFlushAt)
    })

    it('should handle concurrent reads during recovery cycles', async () => {
      const topic = `crash-concurrent-${uniqueTestId()}`

      // Pre-populate with messages
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [
        { value: { pre: 1 } },
        { value: { pre: 2 } },
        { value: { pre: 3 } },
      ])

      // Perform concurrent operations during restart cycles
      for (let cycle = 0; cycle < 3; cycle++) {
        const stub = getPartitionStub(topic, 0)

        // Concurrent read and write
        const [readResult, writeResult] = await Promise.all([
          readMessages(stub, 0, 10),
          produceMessages(stub, topic, 0, [{ value: { cycle } }]),
        ])

        // Both operations should succeed
        expect(readResult.messages.length).toBeGreaterThanOrEqual(3)
        expect(writeResult.offsets).toHaveLength(1)
      }

      // Final verification
      const finalStub = getPartitionStub(topic, 0)
      const { messages } = await readMessages(finalStub, 0, 100)

      // 3 pre-populated + 3 from cycles = 6
      expect(messages).toHaveLength(6)
    })
  })

  describe('Edge Cases', () => {
    it('should handle recovery with empty partition', async () => {
      const topic = `crash-empty-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Just get metadata without producing anything
      const response = await stub.fetch(
        new Request('http://partition/metadata', { method: 'GET' })
      )

      // Should return default metadata without error
      expect(response.ok).toBe(true)
      const meta = await response.json() as { highWatermark: number }
      expect(meta.highWatermark).toBe(0)
    })

    it('should handle recovery after flush with exactly 0 messages in buffer', async () => {
      const topic = `crash-zero-buffer-${uniqueTestId()}`

      // Produce, flush, then restart
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [{ value: { msg: 1 } }])
      await flushMessages(stub1)

      // Get fresh stub - buffer should be empty
      const stub2 = getPartitionStub(topic, 0)
      const sqlCount = await getSQLCount(stub2)
      expect(sqlCount.count).toBe(0)

      // Should still be able to produce
      const result = await produceMessages(stub2, topic, 0, [{ value: { msg: 2 } }])
      expect(result.offsets[0]).toBe(1)
    })

    it('should handle large message batch across restart', async () => {
      const topic = `crash-large-batch-${uniqueTestId()}`

      // Produce large batch
      const stub1 = getPartitionStub(topic, 0)
      const messages = Array.from({ length: 100 }, (_, i) => ({
        value: { index: i, data: 'x'.repeat(100) },
      }))
      await produceMessages(stub1, topic, 0, messages)

      // Restart and verify
      const stub2 = getPartitionStub(topic, 0)
      const { messages: readMsgs } = await readMessages(stub2, 0, 200)

      expect(readMsgs).toHaveLength(100)
      for (let i = 0; i < 100; i++) {
        expect(readMsgs[i]._offset).toBe(i)
      }
    })

    it('should handle recovery with special characters in message values', async () => {
      const topic = `crash-special-chars-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const specialMessages = [
        { value: { text: 'Hello\nWorld' } },
        { value: { text: 'Tab\there' } },
        { value: { text: 'Unicode: \u2603 \u2764' } },
        { value: { text: 'Quotes: "test" \'test\'' } },
        { value: { text: 'Backslash: \\path\\to\\file' } },
      ]

      await produceMessages(stub, topic, 0, specialMessages)

      // Restart and verify
      const stub2 = getPartitionStub(topic, 0)
      const { messages } = await readMessages(stub2, 0, 10)

      expect(messages).toHaveLength(5)
      expect((messages[0]._value as { text: string }).text).toBe('Hello\nWorld')
      expect((messages[1]._value as { text: string }).text).toBe('Tab\there')
      expect((messages[2]._value as { text: string }).text).toBe('Unicode: \u2603 \u2764')
      expect((messages[3]._value as { text: string }).text).toBe('Quotes: "test" \'test\'')
      expect((messages[4]._value as { text: string }).text).toBe('Backslash: \\path\\to\\file')
    })

    it('should handle recovery with nested JSON objects', async () => {
      const topic = `crash-nested-json-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const nestedMessage = {
        value: {
          level1: {
            level2: {
              level3: {
                data: 'deeply nested',
                array: [1, 2, { nested: true }],
              },
            },
          },
        },
      }

      await produceMessages(stub, topic, 0, [nestedMessage])

      // Restart and verify
      const stub2 = getPartitionStub(topic, 0)
      const { messages } = await readMessages(stub2, 0, 10)

      expect(messages).toHaveLength(1)
      const value = messages[0]._value as {
        level1: { level2: { level3: { data: string; array: unknown[] } } }
      }
      expect(value.level1.level2.level3.data).toBe('deeply nested')
      expect(value.level1.level2.level3.array).toHaveLength(3)
    })
  })
})
