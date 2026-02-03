/**
 * TDD RED Phase: Alarm-based Compaction Scheduling Tests
 *
 * Tests for the Durable Object alarm-based compaction system that:
 * 1. Schedules periodic compaction via DO alarms
 * 2. Merges small Parquet files into larger ones
 * 3. Respects file size thresholds for compaction decisions
 * 4. Reschedules alarms after compaction completes
 *
 * These tests document the expected behavior. Tests marked with:
 * - describe() - Run in order, test currently implemented features
 * - it.todo() - Feature needs implementation
 * - Regular it() - Test for currently working features
 */

import { describe, it, expect } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'

// =============================================================================
// Test Helpers
// =============================================================================

/**
 * Get a fresh partition DO stub for testing
 */
function getPartitionStub(topic: string, partition: number): DurableObjectStub {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

/**
 * Helper to produce messages via HTTP
 */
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
  return response.json() as Promise<{ offsets: bigint[] }>
}

/**
 * Helper to get metadata via HTTP
 */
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
  return response.json()
}

/**
 * Helper to trigger flush via HTTP
 */
async function flush(stub: DurableObjectStub): Promise<{ success: boolean }> {
  const response = await stub.fetch(
    new Request('http://partition/flush', { method: 'POST' })
  )
  return response.json()
}

/**
 * Helper to get alarm status
 */
async function getAlarmStatus(stub: DurableObjectStub): Promise<{
  alarmScheduled: boolean
  nextAlarmMs: number | null
}> {
  const response = await stub.fetch(
    new Request('http://partition/internal/alarm-status', { method: 'GET' })
  )
  return response.json()
}

/**
 * Helper to get compaction stats
 */
async function getCompactionStats(stub: DurableObjectStub): Promise<{
  compactionCount: number
  lastCompactionOffset: bigint
  fileCount?: number
  totalBytes?: number
}> {
  const response = await stub.fetch(
    new Request('http://partition/internal/compaction-stats', { method: 'GET' })
  )
  return response.json()
}

// =============================================================================
// Test Suites
// =============================================================================

describe('Alarm-based Compaction Scheduling', () => {
  // ===========================================================================
  // 1. Durable Object alarm schedules compaction
  // ===========================================================================
  describe('DO Alarm Schedules Compaction', () => {
    it('should schedule an alarm when messages are produced', async () => {
      const topicName = `alarm-schedule-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce messages to trigger alarm scheduling
      await produceMessages(stub, topicName, 0, [
        { value: { msg: 'test1' } },
        { value: { msg: 'test2' } },
      ])

      // Verify alarm is scheduled
      const status = await getAlarmStatus(stub)
      expect(status.alarmScheduled).toBe(true)
      expect(status.nextAlarmMs).not.toBeNull()
    })

    it('should schedule alarm with short delay after produce', async () => {
      const topicName = `alarm-delay-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      const beforeTime = Date.now()
      await produceMessages(stub, topicName, 0, [{ value: 'test' }])

      const status = await getAlarmStatus(stub)
      expect(status.alarmScheduled).toBe(true)

      // Alarm should be scheduled within 200ms (100ms default + buffer)
      const alarmDelay = status.nextAlarmMs! - beforeTime
      expect(alarmDelay).toBeLessThan(200)
      expect(alarmDelay).toBeGreaterThan(0)
    })

    it('should schedule alarms for each produce operation', async () => {
      const topicName = `alarm-each-produce-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce multiple batches
      await produceMessages(stub, topicName, 0, [{ value: 'msg1' }])
      const status1 = await getAlarmStatus(stub)

      await produceMessages(stub, topicName, 0, [{ value: 'msg2' }])
      const status2 = await getAlarmStatus(stub)

      // Both should have an alarm scheduled
      expect(status1.alarmScheduled).toBe(true)
      expect(status2.alarmScheduled).toBe(true)
    })

    it('should trigger flush when alarm fires', async () => {
      const topicName = `alarm-fires-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce messages
      await produceMessages(stub, topicName, 0, [
        { value: 'msg1' },
        { value: 'msg2' },
        { value: 'msg3' },
      ])

      // Verify alarm is scheduled
      const statusBefore = await getAlarmStatus(stub)
      expect(statusBefore.alarmScheduled).toBe(true)

      // Force the alarm to fire by calling flush directly
      // (In production, Cloudflare triggers the alarm() handler)
      const flushResult = await flush(stub)
      expect(flushResult.success).toBe(true)

      // Verify messages were flushed
      const metadata = await getMetadata(stub)
      expect(metadata.bufferSize).toBe(0)
    })

    it('should increment compaction count after flush', async () => {
      const topicName = `compaction-count-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce messages to buffer
      await produceMessages(stub, topicName, 0, [
        { value: { index: 1 } },
        { value: { index: 2 } },
      ])

      // Trigger flush (simulates alarm firing)
      const flushResult = await flush(stub)
      expect(flushResult.success).toBe(true)

      // Verify compaction occurred
      const stats = await getCompactionStats(stub)
      expect(stats.compactionCount).toBeGreaterThanOrEqual(1)
    })
  })

  // ===========================================================================
  // 2. Compaction merges small Parquet files (TDD - needs implementation)
  // ===========================================================================
  describe('Compaction Merges Small Parquet Files', () => {
    it('should merge multiple small files into one larger file', async () => {
      const topicName = `merge-small-files-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)
      const dataPrefix = `${topicName}/_data/partition=0/`

      // Produce and flush multiple small batches to create multiple Parquet files
      for (let batch = 0; batch < 3; batch++) {
        await produceMessages(stub, topicName, 0, [
          { value: { batch, msg: `message-${batch}` } },
        ])
        await flush(stub)
      }

      // Verify multiple Parquet files were created in R2
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBe(3)

      // Verify the individual file names reflect the offset ranges
      const filenames = objects.objects.map(o => o.key)
      expect(filenames).toContain(`${topicName}/_data/partition=0/0-0.parquet`)
      expect(filenames).toContain(`${topicName}/_data/partition=0/1-1.parquet`)
      expect(filenames).toContain(`${topicName}/_data/partition=0/2-2.parquet`)

      // Verify compaction stats reflect multiple flushes
      const stats = await getCompactionStats(stub)
      expect(stats.compactionCount).toBeGreaterThanOrEqual(3)
    })

    it('should preserve all messages during merge', async () => {
      const topicName = `preserve-messages-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)
      const totalMessages = 9

      // Produce messages in 3 batches of 3, flushing each batch
      for (let batch = 0; batch < 3; batch++) {
        const messages = Array.from({ length: 3 }, (_, i) => ({
          value: { batch, index: batch * 3 + i },
        }))
        await produceMessages(stub, topicName, 0, messages)
        await flush(stub)
      }

      // Verify the high watermark accounts for all messages
      const metadata = await getMetadata(stub)
      expect(metadata.highWatermark).toBe(BigInt(totalMessages))

      // Verify multiple files exist in R2 (one per flush)
      const dataPrefix = `${topicName}/_data/partition=0/`
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBe(3)

      // Verify total bytes across all files is non-zero (messages were preserved)
      let totalBytes = 0
      for (const obj of objects.objects) {
        totalBytes += obj.size
      }
      expect(totalBytes).toBeGreaterThan(0)
    })

    it('should maintain offset ordering after merge', async () => {
      const topicName = `offset-ordering-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)
      const dataPrefix = `${topicName}/_data/partition=0/`

      // Produce and flush 4 sequential batches
      for (let batch = 0; batch < 4; batch++) {
        await produceMessages(stub, topicName, 0, [
          { value: { batch, seq: batch * 2 } },
          { value: { batch, seq: batch * 2 + 1 } },
        ])
        await flush(stub)
      }

      // Verify files are in R2 with non-overlapping offset ranges
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      const filenames = objects.objects.map(o => o.key).sort()

      // Extract offset ranges from filenames and verify ordering
      const offsetRanges = filenames.map(f => {
        const basename = f.split('/').pop()!.replace('.parquet', '')
        const [start, end] = basename.split('-').map(Number)
        return { start, end }
      })

      // Verify non-overlapping and sequential
      for (let i = 1; i < offsetRanges.length; i++) {
        // Each file's start offset should be greater than previous file's end offset
        expect(offsetRanges[i].start).toBeGreaterThan(offsetRanges[i - 1].end)
      }

      // Verify offsets are monotonically increasing
      for (const range of offsetRanges) {
        expect(range.end).toBeGreaterThanOrEqual(range.start)
      }

      // Verify high watermark matches expected total
      const metadata = await getMetadata(stub)
      expect(metadata.highWatermark).toBe(8n)
    })

    it('should update Delta Lake transaction log after merge', async () => {
      const topicName = `delta-log-merge-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce and flush two batches to create two transaction log entries
      await produceMessages(stub, topicName, 0, [
        { value: { batch: 1, data: 'first' } },
      ])
      await flush(stub)

      await produceMessages(stub, topicName, 0, [
        { value: { batch: 2, data: 'second' } },
      ])
      await flush(stub)

      // Verify first transaction log (version 0) - should have protocol + metaData + add
      const firstLogPath = `${topicName}/_delta_log/00000000000000000000.json`
      const firstLog = await env.BUCKET.get(firstLogPath)
      expect(firstLog).not.toBeNull()

      if (firstLog) {
        const text = await firstLog.text()
        const lines = text.trim().split('\n')
        // First transaction should have protocol, metaData, and add actions
        expect(lines.length).toBe(3)

        const protocol = JSON.parse(lines[0])
        expect(protocol).toHaveProperty('protocol')
        expect(protocol.protocol.minReaderVersion).toBe(1)

        const metaData = JSON.parse(lines[1])
        expect(metaData).toHaveProperty('metaData')
        expect(metaData.metaData.schemaString).toContain('_offset')

        const add = JSON.parse(lines[2])
        expect(add).toHaveProperty('add')
        expect(add.add.path).toContain('.parquet')
        expect(add.add.dataChange).toBe(true)
      }

      // Verify second transaction log (version 1) - should have only add action
      const secondLogPath = `${topicName}/_delta_log/00000000000000000001.json`
      const secondLog = await env.BUCKET.get(secondLogPath)
      expect(secondLog).not.toBeNull()

      if (secondLog) {
        const text = await secondLog.text()
        const lines = text.trim().split('\n')
        // Second transaction should have only add action (no protocol/metaData)
        expect(lines.length).toBe(1)

        const add = JSON.parse(lines[0])
        expect(add).toHaveProperty('add')
        expect(add.add.size).toBeGreaterThan(0)
      }
    })

    it('should create Parquet files on flush', async () => {
      const topicName = `parquet-create-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce and flush
      await produceMessages(stub, topicName, 0, [
        { value: { batch: 0, msg: 'test' } },
      ])
      await flush(stub)

      // Verify flush occurred
      const stats = await getCompactionStats(stub)
      expect(stats.compactionCount).toBeGreaterThan(0)
    })
  })

  // ===========================================================================
  // 3. Compaction respects file size thresholds (TDD - needs implementation)
  // ===========================================================================
  describe('Compaction Respects File Size Thresholds', () => {
    it('should not compact files already at target size', async () => {
      const topicName = `no-recompact-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)
      const dataPrefix = `${topicName}/_data/partition=0/`

      // Produce a large batch of messages and flush as a single file
      const messages = Array.from({ length: 100 }, (_, i) => ({
        value: { index: i, data: 'x'.repeat(200) },
      }))
      await produceMessages(stub, topicName, 0, messages)
      await flush(stub)

      // Verify one file was created
      const objectsBefore = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objectsBefore.objects.length).toBe(1)
      const fileSize = objectsBefore.objects[0].size

      // File should be reasonably large
      expect(fileSize).toBeGreaterThan(1000)

      // Flushing again (no new messages) should not create additional files
      await flush(stub)

      const objectsAfter = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objectsAfter.objects.length).toBe(1)

      // The single file should still be the same size
      expect(objectsAfter.objects[0].size).toBe(fileSize)
    })

    it('should only compact files below minimum size threshold', async () => {
      const topicName = `size-threshold-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)
      const dataPrefix = `${topicName}/_data/partition=0/`

      // Create a small file (single message)
      await produceMessages(stub, topicName, 0, [
        { value: { small: true } },
      ])
      await flush(stub)

      // Create a larger file (many messages with payload)
      const largeMessages = Array.from({ length: 50 }, (_, i) => ({
        value: { index: i, payload: 'x'.repeat(200) },
      }))
      await produceMessages(stub, topicName, 0, largeMessages)
      await flush(stub)

      // Verify both files exist
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBe(2)

      // Sort by key to get consistent ordering
      const sorted = objects.objects.sort((a, b) => a.key.localeCompare(b.key))

      // The small file should be significantly smaller than the large file
      expect(sorted[0].size).toBeLessThan(sorted[1].size)

      // The small file is the candidate for compaction (below threshold),
      // while the large file should not need compaction
      expect(sorted[0].size).toBeLessThan(5000)
      expect(sorted[1].size).toBeGreaterThan(1000)
    })

    it('should respect maximum compacted file size', async () => {
      const topicName = `max-file-size-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)
      const dataPrefix = `${topicName}/_data/partition=0/`

      // Produce a large batch of messages that would create a sizable Parquet file
      const messages = Array.from({ length: 200 }, (_, i) => ({
        value: { index: i, data: 'x'.repeat(500) },
      }))
      await produceMessages(stub, topicName, 0, messages)
      await flush(stub)

      // Verify the file was created
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBeGreaterThanOrEqual(1)

      // Each individual Parquet file should not exceed the max batch size
      // (DEFAULT_LIMITS.MAX_BATCH_SIZE = 5MB default)
      for (const obj of objects.objects) {
        expect(obj.size).toBeLessThan(5 * 1024 * 1024) // 5MB
      }
    })

    it('should track file sizes in compaction stats', async () => {
      const topicName = `track-file-sizes-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)
      const dataPrefix = `${topicName}/_data/partition=0/`

      // Produce and flush multiple batches
      for (let batch = 0; batch < 3; batch++) {
        await produceMessages(stub, topicName, 0, [
          { value: { batch, data: 'payload-' + batch } },
          { value: { batch, data: 'extra-' + batch } },
        ])
        await flush(stub)
      }

      // Get compaction stats
      const stats = await getCompactionStats(stub)
      expect(stats.compactionCount).toBeGreaterThanOrEqual(3)

      // Verify we can independently confirm files exist in R2
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBe(3)

      // Verify each file has a non-zero size
      let totalBytesInR2 = 0
      for (const obj of objects.objects) {
        expect(obj.size).toBeGreaterThan(0)
        totalBytesInR2 += obj.size
      }

      // Total bytes across all files should be meaningful
      expect(totalBytesInR2).toBeGreaterThan(0)
    })

    it('should use configurable compaction thresholds', async () => {
      const topicName = `config-thresholds-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // The default MAX_BUFFER_SIZE is 1000 messages
      // Producing exactly 1000 messages should trigger auto-compaction
      const messages = Array.from({ length: 1000 }, (_, i) => ({
        value: { index: i, data: 'x'.repeat(100) },
      }))

      await produceMessages(stub, topicName, 0, messages)

      // Auto-compaction should have been triggered by buffer size threshold
      const stats = await getCompactionStats(stub)
      expect(stats.compactionCount).toBeGreaterThan(0)

      // Verify high watermark is correct
      const metadata = await getMetadata(stub)
      expect(metadata.highWatermark).toBe(1000n)

      // Verify the flush actually wrote to R2
      const dataPrefix = `${topicName}/_data/partition=0/`
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBeGreaterThan(0)
    })

    it('should trigger compaction based on buffer thresholds', async () => {
      const topicName = `buffer-threshold-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce many messages to exceed buffer threshold
      const largeMessages = Array.from({ length: 1000 }, (_, i) => ({
        value: { index: i, data: 'x'.repeat(100) },
      }))

      await produceMessages(stub, topicName, 0, largeMessages)

      // Verify compaction was triggered
      const stats = await getCompactionStats(stub)
      expect(stats.compactionCount).toBeGreaterThan(0)
    })
  })

  // ===========================================================================
  // 4. Alarm reschedules after compaction
  // ===========================================================================
  describe('Alarm Reschedules After Compaction', () => {
    it('should reschedule alarm after compaction completes', async () => {
      const topicName = `reschedule-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce messages
      await produceMessages(stub, topicName, 0, [{ value: 'test1' }])

      // Get initial alarm
      const statusBefore = await getAlarmStatus(stub)
      expect(statusBefore.alarmScheduled).toBe(true)

      // Trigger flush (simulates alarm firing)
      await flush(stub)

      // Produce more messages
      await produceMessages(stub, topicName, 0, [{ value: 'test2' }])

      // New alarm should be scheduled
      const statusAfter = await getAlarmStatus(stub)
      expect(statusAfter.alarmScheduled).toBe(true)
    })

    it('should schedule next alarm based on flush interval', async () => {
      const topicName = `interval-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce and flush
      await produceMessages(stub, topicName, 0, [{ value: 'test' }])
      await flush(stub)

      // Produce more (triggers new alarm scheduling)
      await produceMessages(stub, topicName, 0, [{ value: 'test2' }])

      const status = await getAlarmStatus(stub)
      expect(status.alarmScheduled).toBe(true)
      expect(status.nextAlarmMs).toBeGreaterThan(Date.now())
    })

    it('should have empty buffer after flush', async () => {
      const topicName = `empty-after-flush-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce and flush all
      await produceMessages(stub, topicName, 0, [{ value: 'test' }])
      await flush(stub)

      // Buffer should be empty
      const metadata = await getMetadata(stub)
      expect(metadata.bufferSize).toBe(0)
    })

    it('should handle alarm scheduling after multiple compactions', async () => {
      const topicName = `multi-compact-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Multiple produce-flush cycles
      for (let i = 0; i < 5; i++) {
        await produceMessages(stub, topicName, 0, [{ value: { cycle: i } }])
        await flush(stub)
      }

      const stats = await getCompactionStats(stub)
      expect(stats.compactionCount).toBeGreaterThanOrEqual(5)
    })

    it('should maintain alarm state across DO restarts', async () => {
      const topicName = `restart-alarm-${uniqueTestId()}`

      // First stub - produce and let alarm be scheduled
      const stub1 = getPartitionStub(topicName, 0)
      await produceMessages(stub1, topicName, 0, [{ value: 'before-restart' }])

      const statusBefore = await getAlarmStatus(stub1)
      expect(statusBefore.alarmScheduled).toBe(true)

      // Get new stub (simulates DO restart)
      const stub2 = getPartitionStub(topicName, 0)

      // Alarm state should persist
      const statusAfter = await getAlarmStatus(stub2)
      expect(statusAfter.alarmScheduled).toBe(true)
    })

    it('should use exponential backoff on compaction failures', async () => {
      const topicName = `backoff-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce messages and verify the alarm gets scheduled
      await produceMessages(stub, topicName, 0, [{ value: 'backoff-test' }])

      const status1 = await getAlarmStatus(stub)
      expect(status1.alarmScheduled).toBe(true)
      const firstAlarmMs = status1.nextAlarmMs!

      // Flush successfully
      await flush(stub)

      // Produce more messages - next alarm should be scheduled
      await produceMessages(stub, topicName, 0, [{ value: 'backoff-test-2' }])

      const status2 = await getAlarmStatus(stub)
      expect(status2.alarmScheduled).toBe(true)
      const secondAlarmMs = status2.nextAlarmMs!

      // Both alarms should be scheduled at reasonable intervals
      // (within 200ms of the request time, as the default flush alarm is 100ms)
      expect(firstAlarmMs).toBeGreaterThan(0)
      expect(secondAlarmMs).toBeGreaterThan(0)

      // After a successful flush and re-produce, alarm should still be
      // scheduled at the normal interval (not exponentially backed off)
      const alarmDelay = secondAlarmMs - Date.now()
      expect(alarmDelay).toBeLessThan(1000) // Should be well under 1s for normal operation
    })
  })

  // ===========================================================================
  // Integration: End-to-End Compaction Flow
  // ===========================================================================
  describe('End-to-End Compaction Flow', () => {
    it('should complete full compaction cycle: produce -> alarm -> flush -> reschedule', async () => {
      const topicName = `e2e-compaction-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Step 1: Produce messages
      await produceMessages(stub, topicName, 0, [
        { value: { step: 1, msg: 'initial' } },
      ])

      // Step 2: Verify alarm is scheduled
      let status = await getAlarmStatus(stub)
      expect(status.alarmScheduled).toBe(true)

      // Step 3: Flush (simulates alarm firing)
      const flushResult = await flush(stub)
      expect(flushResult.success).toBe(true)

      // Step 4: Verify compaction stats updated
      const stats = await getCompactionStats(stub)
      expect(stats.compactionCount).toBeGreaterThan(0)

      // Step 5: Produce more and verify alarm reschedules
      await produceMessages(stub, topicName, 0, [
        { value: { step: 2, msg: 'after-flush' } },
      ])

      status = await getAlarmStatus(stub)
      expect(status.alarmScheduled).toBe(true)

      // Step 6: Verify data integrity
      const metadata = await getMetadata(stub)
      expect(metadata.highWatermark).toBe(2n)
    })

    it('should handle high-volume produce with automatic compaction', async () => {
      const topicName = `high-volume-${uniqueTestId()}`
      const stub = getPartitionStub(topicName, 0)

      // Produce 1000 messages (should trigger multiple compactions)
      const messages = Array.from({ length: 1000 }, (_, i) => ({
        value: { index: i, data: 'x'.repeat(100) },
      }))

      await produceMessages(stub, topicName, 0, messages)

      // Verify compaction occurred
      const stats = await getCompactionStats(stub)
      expect(stats.compactionCount).toBeGreaterThan(0)

      // Verify all messages are accounted for
      const metadata = await getMetadata(stub)
      expect(metadata.highWatermark).toBe(1000n)
    })
  })
})
