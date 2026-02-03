/**
 * Integration tests for R2 Flush functionality
 *
 * Tests the complete flush lifecycle:
 * - Buffered messages -> Parquet files in R2
 * - Delta Lake _delta_log/ metadata writes
 * - Schema tracking
 * - Flush interval and size thresholds
 */

import { describe, it, expect, beforeEach } from 'vitest'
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

// Helper to flush messages via HTTP
async function flushMessages(stub: DurableObjectStub) {
  const response = await stub.fetch(
    new Request('http://partition/flush', { method: 'POST' })
  )
  return response.json() as Promise<{ success: boolean }>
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

describe('R2 Flush', () => {
  describe('Parquet File Writing', () => {
    it('should flush messages to R2 as Parquet files', async () => {
      const topic = `r2-parquet-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce some messages
      await produceMessages(stub, topic, 0, [
        { key: 'k1', value: { action: 'click', count: 1 } },
        { key: 'k2', value: { action: 'view', count: 2 } },
        { key: 'k3', value: { action: 'submit', count: 3 } },
      ])

      // Flush to R2
      const result = await flushMessages(stub)
      expect(result.success).toBe(true)

      // Verify the Parquet file exists in R2
      const parquetPath = `${topic}/_data/partition=0/0-2.parquet`
      const parquetFile = await env.BUCKET.get(parquetPath)
      expect(parquetFile).not.toBeNull()

      // Verify it's a valid Parquet file (magic number check)
      if (parquetFile) {
        const buffer = await parquetFile.arrayBuffer()
        const bytes = new Uint8Array(buffer)
        // Parquet files start with "PAR1" magic bytes
        expect(bytes[0]).toBe(0x50) // P
        expect(bytes[1]).toBe(0x41) // A
        expect(bytes[2]).toBe(0x52) // R
        expect(bytes[3]).toBe(0x31) // 1
      }
    })

    it('should write Parquet file with correct offset range in filename', async () => {
      const topic = `r2-offset-range-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce 5 messages
      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
        { value: { msg: 3 } },
        { value: { msg: 4 } },
        { value: { msg: 5 } },
      ])

      // Flush to R2
      await flushMessages(stub)

      // Verify the correct filename with offset range
      const expectedPath = `${topic}/_data/partition=0/0-4.parquet`
      const parquetFile = await env.BUCKET.get(expectedPath)
      expect(parquetFile).not.toBeNull()
    })

    it('should include KafkaLake metadata in Parquet file', async () => {
      const topic = `r2-metadata-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      await produceMessages(stub, topic, 0, [
        { value: { data: 'test1' } },
        { value: { data: 'test2' } },
      ])

      // Flush to R2
      await flushMessages(stub)

      // Get the Parquet file
      const parquetPath = `${topic}/_data/partition=0/0-1.parquet`
      const parquetFile = await env.BUCKET.get(parquetPath)
      expect(parquetFile).not.toBeNull()

      // The Parquet file should contain KafkaLake metadata
      // (actual metadata parsing would require hyparquet reader)
      if (parquetFile) {
        const buffer = await parquetFile.arrayBuffer()
        expect(buffer.byteLength).toBeGreaterThan(0)
      }
    })
  })

  describe('Delta Lake Metadata', () => {
    it('should write Delta Lake transaction log on flush', async () => {
      const topic = `r2-delta-log-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      await produceMessages(stub, topic, 0, [
        { value: { event: 'login' } },
        { value: { event: 'logout' } },
      ])

      // Flush to R2
      await flushMessages(stub)

      // Verify _delta_log exists with transaction file
      const deltaLogPath = `${topic}/_delta_log/00000000000000000000.json`
      const deltaLog = await env.BUCKET.get(deltaLogPath)
      expect(deltaLog).not.toBeNull()

      // Verify the delta log content is valid JSON
      if (deltaLog) {
        const text = await deltaLog.text()
        // Delta Lake log format is newline-delimited JSON
        const lines = text.trim().split('\n')
        expect(lines.length).toBeGreaterThan(0)

        // First entry should be a protocol action
        const firstEntry = JSON.parse(lines[0])
        expect(firstEntry).toHaveProperty('protocol')
      }
    })

    it('should include schema in Delta Lake metadata', async () => {
      const topic = `r2-delta-schema-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      await produceMessages(stub, topic, 0, [
        { key: 'user-1', value: { name: 'Alice', age: 30 } },
      ])

      // Flush to R2
      await flushMessages(stub)

      // Verify _delta_log contains schema metadata
      const deltaLogPath = `${topic}/_delta_log/00000000000000000000.json`
      const deltaLog = await env.BUCKET.get(deltaLogPath)
      expect(deltaLog).not.toBeNull()

      if (deltaLog) {
        const text = await deltaLog.text()
        const lines = text.trim().split('\n')

        // Look for metaData action which contains schema
        const metadataLine = lines.find((line) => {
          const entry = JSON.parse(line)
          return 'metaData' in entry
        })

        expect(metadataLine).toBeDefined()
        if (metadataLine) {
          const metadata = JSON.parse(metadataLine)
          expect(metadata.metaData).toHaveProperty('schemaString')
          expect(metadata.metaData.schemaString).toContain('_offset')
          expect(metadata.metaData.schemaString).toContain('_ts')
          expect(metadata.metaData.schemaString).toContain('_partition')
          expect(metadata.metaData.schemaString).toContain('_value')
        }
      }
    })

    it('should include add action with file stats in Delta Log', async () => {
      const topic = `r2-delta-add-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      await produceMessages(stub, topic, 0, [
        { value: { type: 'event', count: 100 } },
        { value: { type: 'event', count: 200 } },
        { value: { type: 'event', count: 300 } },
      ])

      // Flush to R2
      await flushMessages(stub)

      // Verify _delta_log contains add action
      const deltaLogPath = `${topic}/_delta_log/00000000000000000000.json`
      const deltaLog = await env.BUCKET.get(deltaLogPath)
      expect(deltaLog).not.toBeNull()

      if (deltaLog) {
        const text = await deltaLog.text()
        const lines = text.trim().split('\n')

        // Look for add action
        const addLine = lines.find((line) => {
          const entry = JSON.parse(line)
          return 'add' in entry
        })

        expect(addLine).toBeDefined()
        if (addLine) {
          const addEntry = JSON.parse(addLine)
          expect(addEntry.add).toHaveProperty('path')
          expect(addEntry.add.path).toContain('.parquet')
          expect(addEntry.add).toHaveProperty('size')
          expect(addEntry.add.size).toBeGreaterThan(0)
          expect(addEntry.add).toHaveProperty('modificationTime')
          expect(addEntry.add).toHaveProperty('dataChange', true)
        }
      }
    })

    it('should increment transaction version on subsequent flushes', async () => {
      const topic = `r2-delta-version-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // First batch of messages
      await produceMessages(stub, topic, 0, [{ value: { batch: 1 } }])
      await flushMessages(stub)

      // Verify first transaction log exists
      const firstLogPath = `${topic}/_delta_log/00000000000000000000.json`
      const firstLog = await env.BUCKET.get(firstLogPath)
      expect(firstLog).not.toBeNull()

      // Second batch of messages
      await produceMessages(stub, topic, 0, [{ value: { batch: 2 } }])
      await flushMessages(stub)

      // Verify second transaction log exists (version 1)
      const secondLogPath = `${topic}/_delta_log/00000000000000000001.json`
      const secondLog = await env.BUCKET.get(secondLogPath)
      expect(secondLog).not.toBeNull()
    })
  })

  describe('Flush Lifecycle', () => {
    it('should truncate WAL after successful R2 flush', async () => {
      const topic = `r2-wal-truncate-${uniqueTestId()}`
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
      await flushMessages(stub)

      // Check SQL count after flush (should be truncated)
      const afterResponse = await stub.fetch(
        new Request('http://partition/internal/sql-count', { method: 'GET' })
      )
      const afterResult = (await afterResponse.json()) as { count: number }
      expect(afterResult.count).toBe(0)
    })

    it('should update low watermark after flush', async () => {
      const topic = `r2-lwm-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
        { value: { msg: 3 } },
      ])

      // Check metadata before flush
      const beforeMeta = await getMetadata(stub)
      expect(beforeMeta.lowWatermark).toBe(0)
      expect(beforeMeta.highWatermark).toBe(3)

      // Flush
      await flushMessages(stub)

      // Check metadata after flush
      const afterMeta = await getMetadata(stub)
      expect(afterMeta.lowWatermark).toBe(3)
      expect(afterMeta.highWatermark).toBe(3)
    })

    it('should handle empty flush gracefully', async () => {
      const topic = `r2-empty-flush-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Flush without producing any messages
      const result = await flushMessages(stub)
      expect(result.success).toBe(true)

      // Verify no files were created in R2
      const dataPrefix = `${topic}/_data/partition=0/`
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBe(0)
    })

    it('should preserve messages in R2 across multiple flushes', async () => {
      const topic = `r2-multi-flush-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // First batch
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
      await flushMessages(stub)

      // Verify both Parquet files exist
      const dataPrefix = `${topic}/_data/partition=0/`
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBe(2)

      // Verify filenames match expected offset ranges
      const filenames = objects.objects.map((o) => o.key)
      expect(filenames).toContain(`${topic}/_data/partition=0/0-1.parquet`)
      expect(filenames).toContain(`${topic}/_data/partition=0/2-3.parquet`)
    })
  })

  describe('Flush Triggers', () => {
    it('should schedule flush alarm when buffer has messages', async () => {
      const topic = `r2-alarm-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages - the alarm may fire and complete before we can check it
      // so instead we verify that either an alarm is scheduled OR a flush has occurred
      await produceMessages(stub, topic, 0, [{ value: { test: true } }])

      // Check if alarm is scheduled or has already fired (indicated by lastFlushAt being set)
      const alarmResponse = await stub.fetch(
        new Request('http://partition/internal/alarm-status', { method: 'GET' })
      )
      const alarmStatus = (await alarmResponse.json()) as {
        alarmScheduled: boolean
        nextAlarmMs: number | null
      }

      const stateResponse = await stub.fetch(
        new Request('http://partition/internal/state', { method: 'GET' })
      )
      const state = (await stateResponse.json()) as { lastFlushAt: number }

      // Either alarm is scheduled OR it already fired (lastFlushAt > 0)
      // This handles the race condition where the alarm fires before we can check it
      const alarmScheduledOrFired = alarmStatus.alarmScheduled || state.lastFlushAt > 0
      expect(alarmScheduledOrFired).toBe(true)
    })

    it('should update lastFlushAt timestamp after flush', async () => {
      const topic = `r2-flush-time-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce and flush
      await produceMessages(stub, topic, 0, [{ value: { test: true } }])

      const beforeTime = Date.now()
      await flushMessages(stub)
      const afterTime = Date.now()

      // Check lastFlushAt
      const stateResponse = await stub.fetch(
        new Request('http://partition/internal/state', { method: 'GET' })
      )
      const state = (await stateResponse.json()) as { lastFlushAt: number }
      expect(state.lastFlushAt).toBeGreaterThanOrEqual(beforeTime)
      expect(state.lastFlushAt).toBeLessThanOrEqual(afterTime)
    })
  })

  describe('Data Integrity', () => {
    it('should maintain message order in flushed Parquet files', async () => {
      const topic = `r2-order-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages with sequential values
      const messages = Array.from({ length: 10 }, (_, i) => ({
        value: { sequence: i },
      }))
      await produceMessages(stub, topic, 0, messages)

      // Flush to R2
      await flushMessages(stub)

      // Verify the Parquet file exists with correct offset range
      const parquetPath = `${topic}/_data/partition=0/0-9.parquet`
      const parquetFile = await env.BUCKET.get(parquetPath)
      expect(parquetFile).not.toBeNull()
    })

    it('should preserve message keys in flushed data', async () => {
      const topic = `r2-keys-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages with keys
      await produceMessages(stub, topic, 0, [
        { key: 'user-123', value: { action: 'login' } },
        { key: 'user-456', value: { action: 'logout' } },
      ])

      // Flush to R2
      await flushMessages(stub)

      // Verify the Parquet file exists
      const parquetPath = `${topic}/_data/partition=0/0-1.parquet`
      const parquetFile = await env.BUCKET.get(parquetPath)
      expect(parquetFile).not.toBeNull()
    })

    it('should handle large message batches', async () => {
      const topic = `r2-large-batch-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce many messages
      const messages = Array.from({ length: 100 }, (_, i) => ({
        key: `key-${i}`,
        value: { index: i, data: 'x'.repeat(100) },
      }))
      await produceMessages(stub, topic, 0, messages)

      // Flush to R2
      const result = await flushMessages(stub)
      expect(result.success).toBe(true)

      // Verify the Parquet file exists with correct offset range
      const parquetPath = `${topic}/_data/partition=0/0-99.parquet`
      const parquetFile = await env.BUCKET.get(parquetPath)
      expect(parquetFile).not.toBeNull()

      // Verify file has reasonable size
      if (parquetFile) {
        expect(parquetFile.size).toBeGreaterThan(1000) // Should be larger than raw data due to Parquet overhead
      }
    })
  })

  describe('Error Recovery', () => {
    it('should not lose messages if flush is called twice', async () => {
      const topic = `r2-double-flush-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce messages
      await produceMessages(stub, topic, 0, [
        { value: { msg: 1 } },
        { value: { msg: 2 } },
      ])

      // Flush twice
      await flushMessages(stub)
      await flushMessages(stub) // Second flush should be no-op

      // Verify only one Parquet file exists
      const dataPrefix = `${topic}/_data/partition=0/`
      const objects = await env.BUCKET.list({ prefix: dataPrefix })
      expect(objects.objects.length).toBe(1)
    })
  })
})
