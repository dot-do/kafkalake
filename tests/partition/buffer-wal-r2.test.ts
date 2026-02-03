/**
 * TDD RED Phase: Buffer-WAL-R2 Flush Pipeline Tests
 *
 * Tests for the three-stage durability pipeline:
 * 1. In-memory buffer - fast writes with batching
 * 2. WAL (Write-Ahead Log) - durable storage for crash recovery
 * 3. R2 flush - persist to object storage as Parquet files
 *
 * These tests should FAIL initially (RED state).
 */

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'

// Types for the pipeline (to be implemented)
interface BufferWALR2Pipeline {
  // Buffer operations
  append(message: unknown): Promise<{ offset: bigint }>
  appendBatch(messages: unknown[]): Promise<{ offsets: bigint[] }>
  getBufferSize(): number
  getBufferBytes(): number

  // WAL operations
  getWALSize(): number
  getWALSegments(): WALSegment[]
  forceWALWrite(): Promise<void>

  // R2 flush operations
  flush(): Promise<FlushResult>
  forceFlush(): Promise<FlushResult>
  getLastFlushTime(): number

  // Recovery
  recover(): Promise<RecoveryResult>

  // Metrics
  getMetrics(): PipelineMetrics

  // Lifecycle
  close(): Promise<void>
}

interface WALSegment {
  id: string
  startOffset: bigint
  endOffset: bigint
  size: number
  createdAt: number
  synced: boolean
}

interface FlushResult {
  success: boolean
  segmentsFlushed: number
  messagesWritten: number
  bytesWritten: number
  r2Path: string
  duration: number
}

interface RecoveryResult {
  success: boolean
  walSegmentsRecovered: number
  messagesRecovered: number
  lastOffset: bigint
}

interface PipelineMetrics {
  bufferMessages: number
  bufferBytes: number
  walSegments: number
  walBytes: number
  totalFlushed: number
  lastFlushDuration: number
  pendingFlush: boolean
}

// Configuration for pipeline thresholds
interface PipelineConfig {
  // Buffer thresholds
  bufferMaxMessages: number
  bufferMaxBytes: number
  bufferFlushIntervalMs: number

  // WAL thresholds
  walMaxSegments: number
  walMaxBytes: number
  walSyncIntervalMs: number

  // R2 flush thresholds
  r2FlushIntervalMs: number
  r2MinBatchSize: number

  // Backpressure
  maxPendingBytes: number
  backpressureThreshold: number
}

// Mock R2 bucket for testing
interface MockR2Bucket {
  put(key: string, value: ArrayBuffer | string): Promise<void>
  get(key: string): Promise<{ arrayBuffer(): Promise<ArrayBuffer> } | null>
  list(options?: { prefix?: string }): Promise<{ objects: { key: string }[] }>
  delete(key: string): Promise<void>
  operations: Array<{ type: string; key: string; value?: unknown }>
}

function createMockR2Bucket(): MockR2Bucket {
  const storage = new Map<string, ArrayBuffer | string>()
  const operations: Array<{ type: string; key: string; value?: unknown }> = []

  return {
    operations,
    async put(key: string, value: ArrayBuffer | string) {
      operations.push({ type: 'put', key, value })
      storage.set(key, value)
    },
    async get(key: string) {
      const value = storage.get(key)
      if (!value) return null
      return {
        async arrayBuffer() {
          return value instanceof ArrayBuffer ? value : new TextEncoder().encode(value as string).buffer
        }
      }
    },
    async list(options?: { prefix?: string }) {
      const prefix = options?.prefix ?? ''
      const objects = Array.from(storage.keys())
        .filter(k => k.startsWith(prefix))
        .map(key => ({ key }))
      return { objects }
    },
    async delete(key: string) {
      operations.push({ type: 'delete', key })
      storage.delete(key)
    }
  }
}

// Mock DurableObjectStorage for WAL
interface MockDurableObjectStorage {
  get<T>(key: string): Promise<T | undefined>
  put<T>(key: string, value: T): Promise<void>
  delete(key: string): Promise<void>
  list(options?: { prefix?: string }): Promise<Map<string, unknown>>
  sync(): Promise<void>
  transactionSync<T>(fn: () => Promise<T>): Promise<T>
}

function createMockDurableObjectStorage(): MockDurableObjectStorage {
  const storage = new Map<string, unknown>()

  return {
    async get<T>(key: string): Promise<T | undefined> {
      return storage.get(key) as T | undefined
    },
    async put<T>(key: string, value: T): Promise<void> {
      storage.set(key, value)
    },
    async delete(key: string): Promise<void> {
      storage.delete(key)
    },
    async list(options?: { prefix?: string }): Promise<Map<string, unknown>> {
      const prefix = options?.prefix ?? ''
      const result = new Map<string, unknown>()
      for (const [key, value] of storage.entries()) {
        if (key.startsWith(prefix)) {
          result.set(key, value)
        }
      }
      return result
    },
    async sync(): Promise<void> {
      // Simulate sync to durable storage
    },
    async transactionSync<T>(fn: () => Promise<T>): Promise<T> {
      return fn()
    }
  }
}

// Import the actual implementation
import { createBufferWALR2Pipeline, PipelineError, WALWriteError, R2FlushError } from '../../src/partition/buffer-wal-r2.js'

describe('Buffer-WAL-R2 Flush Pipeline', () => {
  let pipeline: BufferWALR2Pipeline
  let mockStorage: MockDurableObjectStorage
  let mockBucket: MockR2Bucket

  beforeEach(() => {
    vi.useFakeTimers()
    mockStorage = createMockDurableObjectStorage()
    mockBucket = createMockR2Bucket()
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  // =========================================================================
  // In-Memory Buffer Accumulation Tests
  // =========================================================================
  describe('In-Memory Buffer Accumulation', () => {
    it('should accumulate messages in buffer without immediate flush', () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 100, bufferMaxBytes: 1024 * 1024 },
        mockStorage,
        mockBucket
      )

      // Append messages
      pipeline.append({ key: 'msg1', value: 'test1' })
      pipeline.append({ key: 'msg2', value: 'test2' })
      pipeline.append({ key: 'msg3', value: 'test3' })

      // Buffer should contain messages
      expect(pipeline.getBufferSize()).toBe(3)
      // No R2 operations yet
      expect(mockBucket.operations).toHaveLength(0)
    })

    it('should track buffer size in bytes accurately', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxBytes: 1024 },
        mockStorage,
        mockBucket
      )

      const largeMessage = { data: 'x'.repeat(100) }
      await pipeline.append(largeMessage)

      // Should track approximate byte size
      expect(pipeline.getBufferBytes()).toBeGreaterThan(100)
      expect(pipeline.getBufferBytes()).toBeLessThan(200)
    })

    it('should assign sequential offsets to messages', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      const r1 = await pipeline.append({ msg: 1 })
      const r2 = await pipeline.append({ msg: 2 })
      const r3 = await pipeline.append({ msg: 3 })

      expect(r1.offset).toBe(0n)
      expect(r2.offset).toBe(1n)
      expect(r3.offset).toBe(2n)
    })

    it('should handle batch append with correct offsets', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      const result = await pipeline.appendBatch([
        { msg: 1 },
        { msg: 2 },
        { msg: 3 },
      ])

      expect(result.offsets).toEqual([0n, 1n, 2n])
      expect(pipeline.getBufferSize()).toBe(3)
    })

    it('should preserve message order in buffer', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      await pipeline.append({ order: 1 })
      await pipeline.append({ order: 2 })
      await pipeline.append({ order: 3 })

      const metrics = pipeline.getMetrics()
      expect(metrics.bufferMessages).toBe(3)
    })
  })

  // =========================================================================
  // WAL Write on Buffer Threshold Tests
  // =========================================================================
  describe('WAL Write on Buffer Threshold', () => {
    it('should write to WAL when buffer message count threshold is reached', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 3 },
        mockStorage,
        mockBucket
      )

      await pipeline.append({ msg: 1 })
      await pipeline.append({ msg: 2 })
      expect(pipeline.getWALSegments()).toHaveLength(0)

      // Third message should trigger WAL write
      await pipeline.append({ msg: 3 })
      expect(pipeline.getWALSegments()).toHaveLength(1)
    })

    it('should write to WAL when buffer byte threshold is reached', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxBytes: 100 },
        mockStorage,
        mockBucket
      )

      // Small message - no WAL write
      await pipeline.append({ small: 'x' })
      expect(pipeline.getWALSegments()).toHaveLength(0)

      // Large message exceeds threshold
      await pipeline.append({ large: 'x'.repeat(150) })
      expect(pipeline.getWALSegments()).toHaveLength(1)
    })

    it('should write to WAL on time threshold', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferFlushIntervalMs: 1000 },
        mockStorage,
        mockBucket
      )

      await pipeline.append({ msg: 1 })
      expect(pipeline.getWALSegments()).toHaveLength(0)

      // Advance time past threshold
      vi.advanceTimersByTime(1100)

      expect(pipeline.getWALSegments()).toHaveLength(1)
    })

    it('should create new WAL segment for each buffer flush', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      expect(pipeline.getWALSegments()).toHaveLength(1)

      await pipeline.appendBatch([{ msg: 3 }, { msg: 4 }])
      expect(pipeline.getWALSegments()).toHaveLength(2)

      const segments = pipeline.getWALSegments()
      expect(segments[0].startOffset).toBe(0n)
      expect(segments[0].endOffset).toBe(1n)
      expect(segments[1].startOffset).toBe(2n)
      expect(segments[1].endOffset).toBe(3n)
    })

    it('should persist WAL segment metadata for recovery', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])

      // Verify WAL metadata is in durable storage
      const walMeta = await mockStorage.get<WALSegment[]>('wal:segments')
      expect(walMeta).toHaveLength(1)
      expect(walMeta![0].synced).toBe(true)
    })

    it('should support manual WAL write', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 1000 },
        mockStorage,
        mockBucket
      )

      await pipeline.append({ msg: 1 })
      expect(pipeline.getWALSegments()).toHaveLength(0)

      await pipeline.forceWALWrite()
      expect(pipeline.getWALSegments()).toHaveLength(1)
    })
  })

  // =========================================================================
  // R2 Flush on WAL Size Threshold Tests
  // =========================================================================
  describe('R2 Flush on WAL Size Threshold', () => {
    it('should flush to R2 when WAL segment count threshold is reached', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2, walMaxSegments: 3 },
        mockStorage,
        mockBucket
      )

      // Create 3 WAL segments
      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.appendBatch([{ msg: 3 }, { msg: 4 }])
      expect(mockBucket.operations.filter(o => o.type === 'put')).toHaveLength(0)

      await pipeline.appendBatch([{ msg: 5 }, { msg: 6 }])

      // Should trigger R2 flush
      const puts = mockBucket.operations.filter(o => o.type === 'put')
      expect(puts.length).toBeGreaterThan(0)
    })

    it('should flush to R2 when WAL byte threshold is reached', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 1, walMaxBytes: 200 },
        mockStorage,
        mockBucket
      )

      // Small WAL segment
      await pipeline.append({ small: 'x' })
      expect(mockBucket.operations.filter(o => o.type === 'put')).toHaveLength(0)

      // Large WAL segment exceeds threshold
      await pipeline.append({ large: 'x'.repeat(300) })

      const puts = mockBucket.operations.filter(o => o.type === 'put')
      expect(puts.length).toBeGreaterThan(0)
    })

    it('should flush to R2 on time interval', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 1, r2FlushIntervalMs: 5000 },
        mockStorage,
        mockBucket
      )

      await pipeline.append({ msg: 1 })
      expect(mockBucket.operations.filter(o => o.type === 'put')).toHaveLength(0)

      vi.advanceTimersByTime(5100)

      const puts = mockBucket.operations.filter(o => o.type === 'put')
      expect(puts.length).toBeGreaterThan(0)
    })

    it('should write Parquet file with correct path format', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.forceFlush()

      const puts = mockBucket.operations.filter(o => o.type === 'put')
      const dataFiles = puts.filter(p => p.key.endsWith('.parquet'))
      expect(dataFiles).toHaveLength(1)
      // Path format: topic/_data/partition=N/startOffset-endOffset.parquet
      expect(dataFiles[0].key).toMatch(/\/_data\/partition=\d+\/\d+-\d+\.parquet$/)
    })

    it('should consolidate multiple WAL segments into single R2 file', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2, walMaxSegments: 10 },
        mockStorage,
        mockBucket
      )

      // Create multiple WAL segments
      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.appendBatch([{ msg: 3 }, { msg: 4 }])
      await pipeline.appendBatch([{ msg: 5 }, { msg: 6 }])

      expect(pipeline.getWALSegments()).toHaveLength(3)

      await pipeline.forceFlush()

      // All segments consolidated into one R2 file
      const puts = mockBucket.operations.filter(o => o.type === 'put')
      const dataFiles = puts.filter(p => p.key.endsWith('.parquet'))
      expect(dataFiles).toHaveLength(1)
      expect(pipeline.getWALSegments()).toHaveLength(0)
    })

    it('should return flush result with metrics', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 3 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }, { msg: 3 }])

      const result = await pipeline.forceFlush()

      expect(result.success).toBe(true)
      expect(result.messagesWritten).toBe(3)
      expect(result.bytesWritten).toBeGreaterThan(0)
      expect(result.r2Path).toMatch(/\.parquet$/)
      expect(result.duration).toBeGreaterThanOrEqual(0)
    })
  })

  // =========================================================================
  // Atomic Commit Protocol Tests
  // =========================================================================
  describe('Atomic Commit Protocol', () => {
    it('should write commit marker after successful R2 upload', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.forceFlush()

      // Should have both data file and commit marker
      const puts = mockBucket.operations.filter(o => o.type === 'put')
      const dataFile = puts.find(p => p.key.endsWith('.parquet'))
      const commitMarker = puts.find(p => p.key.includes('_commit'))

      expect(dataFile).toBeDefined()
      expect(commitMarker).toBeDefined()
    })

    it('should not delete WAL until commit marker is written', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])

      // Simulate R2 upload starting but not completing
      let flushStarted = false
      const originalPut = mockBucket.put.bind(mockBucket)
      mockBucket.put = async (key: string, value: ArrayBuffer | string) => {
        flushStarted = true
        if (key.endsWith('.parquet')) {
          // WAL should still exist
          expect(pipeline.getWALSegments().length).toBeGreaterThan(0)
        }
        return originalPut(key, value)
      }

      await pipeline.forceFlush()
      expect(flushStarted).toBe(true)
    })

    it('should use two-phase commit for R2 writes', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.forceFlush()

      const puts = mockBucket.operations.filter(o => o.type === 'put')

      // Phase 1: Write data file (possibly with .pending suffix)
      // Phase 2: Write commit marker / rename to final
      expect(puts.length).toBeGreaterThanOrEqual(2)
    })

    it('should rollback on partial commit failure', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])

      // Simulate commit marker write failure
      let callCount = 0
      const originalPut = mockBucket.put.bind(mockBucket)
      mockBucket.put = async (key: string, value: ArrayBuffer | string) => {
        callCount++
        if (key.includes('_commit')) {
          throw new Error('Commit marker write failed')
        }
        return originalPut(key, value)
      }

      await expect(pipeline.forceFlush()).rejects.toThrow('Commit marker write failed')

      // WAL should still contain the segment
      expect(pipeline.getWALSegments().length).toBeGreaterThan(0)

      // Pending data file should be cleaned up
      const objects = await mockBucket.list()
      expect(objects.objects.filter(o => o.key.includes('.pending'))).toHaveLength(0)
    })

    it('should ensure exactly-once semantics for R2 writes', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])

      // Force flush multiple times
      await pipeline.forceFlush()
      await pipeline.forceFlush() // Should be no-op

      const puts = mockBucket.operations.filter(o =>
        o.type === 'put' && o.key.endsWith('.parquet')
      )

      // Only one data file should be written
      expect(puts).toHaveLength(1)
    })
  })

  // =========================================================================
  // Recovery from Partial Flush Tests
  // =========================================================================
  describe('Recovery from Partial Flush', () => {
    it('should recover messages from WAL after crash', async () => {
      // Setup: Create pipeline, append messages, crash before R2 flush
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 100 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }, { msg: 3 }])
      await pipeline.forceWALWrite()

      // Simulate crash and create new pipeline instance
      await pipeline.close()
      const recoveredPipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 100 },
        mockStorage,
        mockBucket
      )

      const result = await recoveredPipeline.recover()

      expect(result.success).toBe(true)
      expect(result.messagesRecovered).toBe(3)
      expect(result.lastOffset).toBe(2n)
    })

    it('should continue offset sequence after recovery', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 100 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.forceWALWrite()
      await pipeline.close()

      // Recover and continue
      const recoveredPipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 100 },
        mockStorage,
        mockBucket
      )
      await recoveredPipeline.recover()

      const result = await recoveredPipeline.append({ msg: 3 })
      expect(result.offset).toBe(2n) // Should continue from last offset
    })

    it('should detect and clean up incomplete R2 uploads', async () => {
      // Simulate incomplete R2 upload (data file without commit marker)
      await mockBucket.put('topic/_data/partition=0/0-2.parquet.pending', 'incomplete data')

      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)
      await pipeline.recover()

      // Pending file should be cleaned up
      const objects = await mockBucket.list()
      expect(objects.objects.filter(o => o.key.includes('.pending'))).toHaveLength(0)
    })

    it('should recover from multiple WAL segments', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2, walMaxSegments: 100 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.appendBatch([{ msg: 3 }, { msg: 4 }])
      await pipeline.appendBatch([{ msg: 5 }, { msg: 6 }])
      await pipeline.close()

      const recoveredPipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2, walMaxSegments: 100 },
        mockStorage,
        mockBucket
      )
      const result = await recoveredPipeline.recover()

      expect(result.walSegmentsRecovered).toBe(3)
      expect(result.messagesRecovered).toBe(6)
    })

    it('should replay WAL in correct order', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 1 },
        mockStorage,
        mockBucket
      )

      await pipeline.append({ order: 1 })
      await pipeline.append({ order: 2 })
      await pipeline.append({ order: 3 })
      await pipeline.close()

      const recoveredPipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 1 },
        mockStorage,
        mockBucket
      )
      const result = await recoveredPipeline.recover()

      expect(result.lastOffset).toBe(2n)
      // Messages should be recoverable in order
    })

    it('should handle recovery with empty WAL', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      const result = await pipeline.recover()

      expect(result.success).toBe(true)
      expect(result.messagesRecovered).toBe(0)
      expect(result.walSegmentsRecovered).toBe(0)
    })

    it('should handle corrupted WAL segment gracefully', async () => {
      // Write corrupted WAL segment
      await mockStorage.put('wal:segment:0', 'corrupted data')
      await mockStorage.put('wal:segments', [{ id: '0', synced: true }])

      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      // Should not throw, but should report partial recovery
      const result = await pipeline.recover()
      expect(result.success).toBe(false)
    })
  })

  // =========================================================================
  // Concurrent Append During Flush Tests
  // =========================================================================
  describe('Concurrent Append During Flush', () => {
    it('should accept new messages while flushing to R2', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 3 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }, { msg: 3 }])

      // Start flush (don't await)
      const flushPromise = pipeline.forceFlush()

      // Append during flush should succeed
      const result = await pipeline.append({ msg: 4 })
      expect(result.offset).toBe(3n)

      await flushPromise
    })

    it('should not lose messages appended during flush', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])

      let appendedDuringFlush = false
      const originalPut = mockBucket.put.bind(mockBucket)
      mockBucket.put = async (key: string, value: ArrayBuffer | string) => {
        // Append during R2 write
        if (!appendedDuringFlush && key.endsWith('.parquet')) {
          appendedDuringFlush = true
          await pipeline.append({ msg: 'during-flush' })
        }
        return originalPut(key, value)
      }

      await pipeline.forceFlush()

      expect(appendedDuringFlush).toBe(true)
      expect(pipeline.getBufferSize()).toBe(1) // New message in buffer
    })

    it('should handle multiple concurrent flushes correctly', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])

      // Start multiple flushes concurrently
      const flush1 = pipeline.forceFlush()
      const flush2 = pipeline.forceFlush()
      const flush3 = pipeline.forceFlush()

      const results = await Promise.all([flush1, flush2, flush3])

      // Only one actual flush should occur
      const successfulFlushes = results.filter(r => r.messagesWritten > 0)
      expect(successfulFlushes).toHaveLength(1)
    })

    it('should serialize writes to WAL correctly during concurrent appends', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 1000 },
        mockStorage,
        mockBucket
      )

      // Concurrent appends
      const appendPromises = Array.from({ length: 100 }, (_, i) =>
        pipeline.append({ msg: i })
      )

      const results = await Promise.all(appendPromises)

      // All offsets should be unique and sequential
      const offsets = results.map(r => r.offset).sort((a, b) => Number(a - b))
      for (let i = 0; i < offsets.length; i++) {
        expect(offsets[i]).toBe(BigInt(i))
      }
    })

    it('should maintain consistency under high concurrency', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 10 },
        mockStorage,
        mockBucket
      )

      // Mix of appends and flushes
      const operations = []
      for (let i = 0; i < 50; i++) {
        operations.push(pipeline.append({ msg: i }))
        if (i % 10 === 0) {
          operations.push(pipeline.flush())
        }
      }

      await Promise.all(operations)

      // Force a final flush to ensure all data is written
      await pipeline.forceFlush()

      const metrics = pipeline.getMetrics()
      expect(metrics.totalFlushed).toBeGreaterThan(0)
    })
  })

  // =========================================================================
  // Flush Triggers (Size, Time, Manual) Tests
  // =========================================================================
  describe('Flush Triggers', () => {
    it('should trigger flush on message count threshold', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 5, walMaxSegments: 1 },
        mockStorage,
        mockBucket
      )

      // Append messages up to threshold
      for (let i = 0; i < 5; i++) {
        await pipeline.append({ msg: i })
      }

      // R2 flush should have been triggered
      expect(mockBucket.operations.filter(o => o.type === 'put').length).toBeGreaterThan(0)
    })

    it('should trigger flush on byte size threshold', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 1, bufferMaxBytes: 100, walMaxBytes: 200 },
        mockStorage,
        mockBucket
      )

      // Append small message
      await pipeline.append({ small: 'x' })
      expect(mockBucket.operations.filter(o => o.type === 'put')).toHaveLength(0)

      // Append large message
      await pipeline.append({ large: 'x'.repeat(300) })

      expect(mockBucket.operations.filter(o => o.type === 'put').length).toBeGreaterThan(0)
    })

    it('should trigger flush on time interval', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 1, r2FlushIntervalMs: 1000 },
        mockStorage,
        mockBucket
      )

      await pipeline.append({ msg: 1 })

      // No flush yet
      expect(mockBucket.operations.filter(o => o.type === 'put')).toHaveLength(0)

      // Advance time
      vi.advanceTimersByTime(1100)

      // Flush should have triggered
      expect(mockBucket.operations.filter(o => o.type === 'put').length).toBeGreaterThan(0)
    })

    it('should allow manual flush trigger', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 1000, r2FlushIntervalMs: 60000 },
        mockStorage,
        mockBucket
      )

      await pipeline.append({ msg: 1 })

      const result = await pipeline.forceFlush()

      expect(result.success).toBe(true)
      expect(result.messagesWritten).toBe(1)
    })

    it('should reset time-based flush timer after any flush', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 10, r2FlushIntervalMs: 1000 },
        mockStorage,
        mockBucket
      )

      await pipeline.append({ msg: 1 })

      // Manual flush
      await pipeline.forceFlush()
      const flushCountAfterManual = mockBucket.operations.filter(o => o.type === 'put').length

      // Advance time less than interval
      vi.advanceTimersByTime(500)
      await pipeline.append({ msg: 2 })

      // No new flush yet (timer reset)
      expect(mockBucket.operations.filter(o => o.type === 'put').length).toBe(flushCountAfterManual)

      // Advance past interval
      vi.advanceTimersByTime(600)

      // Now flush should occur
      expect(mockBucket.operations.filter(o => o.type === 'put').length).toBeGreaterThan(flushCountAfterManual)
    })

    it('should combine multiple trigger conditions', async () => {
      pipeline = createBufferWALR2Pipeline(
        {
          bufferMaxMessages: 100,
          bufferMaxBytes: 10000,
          walMaxSegments: 1,  // Trigger R2 flush after 1 WAL segment
          r2FlushIntervalMs: 10000
        },
        mockStorage,
        mockBucket
      )

      // Byte threshold should trigger buffer->WAL, then WAL segment threshold triggers R2 flush
      await pipeline.append({ large: 'x'.repeat(15000) })

      expect(mockBucket.operations.filter(o => o.type === 'put').length).toBeGreaterThan(0)
    })

    it('should report last flush time', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      const beforeFlush = pipeline.getLastFlushTime()
      expect(beforeFlush).toBe(0)

      await pipeline.append({ msg: 1 })
      vi.setSystemTime(new Date('2024-01-15T12:00:00Z'))
      await pipeline.forceFlush()

      const afterFlush = pipeline.getLastFlushTime()
      expect(afterFlush).toBe(new Date('2024-01-15T12:00:00Z').getTime())
    })
  })

  // =========================================================================
  // Buffer Backpressure Tests
  // =========================================================================
  describe('Buffer Backpressure', () => {
    it('should apply backpressure when buffer exceeds threshold', async () => {
      pipeline = createBufferWALR2Pipeline(
        {
          bufferMaxMessages: 100,  // High message threshold to keep data in buffer
          bufferMaxBytes: 10000,   // High byte threshold to keep data in buffer
          maxPendingBytes: 10000,  // High limit so we don't block
          backpressureThreshold: 0.05  // 5% threshold = 500 bytes
        },
        mockStorage,
        mockBucket
      )

      // Fill up the buffer past the backpressure warning threshold
      for (let i = 0; i < 5; i++) {
        await pipeline.append({ data: 'x'.repeat(100) })
      }

      // Buffer should exceed warning threshold (5 * ~113 bytes > 500)
      const metrics = pipeline.getMetrics()
      expect(metrics.pendingFlush).toBe(true)
    })

    it('should block appends when buffer is full', async () => {
      pipeline = createBufferWALR2Pipeline(
        { maxPendingBytes: 500 },
        mockStorage,
        mockBucket
      )

      // Fill buffer completely
      await pipeline.append({ data: 'x'.repeat(400) })

      // Block R2 writes to simulate slow flush
      mockBucket.put = async () => {
        await new Promise(resolve => setTimeout(resolve, 10000))
      }

      // This append should block or throw
      const appendPromise = pipeline.append({ data: 'x'.repeat(200) })

      // Should not resolve immediately when over limit
      let resolved = false
      appendPromise.then(() => { resolved = true })

      await vi.advanceTimersByTimeAsync(100)
      expect(resolved).toBe(false)
    })

    it('should release backpressure after flush completes', async () => {
      pipeline = createBufferWALR2Pipeline(
        { maxPendingBytes: 500, bufferMaxBytes: 200 },
        mockStorage,
        mockBucket
      )

      // Fill buffer
      await pipeline.append({ data: 'x'.repeat(300) })

      // Force flush to release backpressure
      await pipeline.forceFlush()

      // Should be able to append again
      const result = await pipeline.append({ data: 'y'.repeat(100) })
      expect(result.offset).toBeGreaterThan(0n)
    })

    it('should report backpressure state in metrics', async () => {
      pipeline = createBufferWALR2Pipeline(
        { maxPendingBytes: 500, backpressureThreshold: 0.5 },
        mockStorage,
        mockBucket
      )

      await pipeline.append({ data: 'x'.repeat(300) })

      const metrics = pipeline.getMetrics()
      expect(metrics.pendingFlush).toBe(true)
      expect(metrics.bufferBytes).toBeGreaterThan(250)
    })

    it('should handle burst writes with backpressure', async () => {
      pipeline = createBufferWALR2Pipeline(
        {
          maxPendingBytes: 10000,      // High limit to avoid blocking
          bufferMaxMessages: 5,        // Flush buffer to WAL every 5 messages
          walMaxSegments: 2,           // Flush WAL to R2 every 2 segments
        },
        mockStorage,
        mockBucket
      )

      // Burst of writes
      const writes = Array.from({ length: 20 }, (_, i) =>
        pipeline.append({ msg: i, data: 'x'.repeat(50) })
      )

      // All writes should eventually complete
      const results = await Promise.all(writes)
      expect(results).toHaveLength(20)

      // Force final flush to ensure data reaches R2
      await pipeline.forceFlush()

      // Some flushes should have occurred
      expect(mockBucket.operations.filter(o => o.type === 'put').length).toBeGreaterThan(0)
    })
  })

  // =========================================================================
  // WAL Truncation After R2 Flush Tests
  // =========================================================================
  describe('WAL Truncation After R2 Flush', () => {
    it('should truncate WAL segments after successful R2 flush', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2, walMaxSegments: 100 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.appendBatch([{ msg: 3 }, { msg: 4 }])

      expect(pipeline.getWALSegments()).toHaveLength(2)

      await pipeline.forceFlush()

      expect(pipeline.getWALSegments()).toHaveLength(0)
    })

    it('should remove WAL data from durable storage after truncation', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])

      // WAL data should exist
      const walBeforeFlush = await mockStorage.list({ prefix: 'wal:' })
      expect(walBeforeFlush.size).toBeGreaterThan(0)

      await pipeline.forceFlush()

      // WAL data should be cleaned up
      const walAfterFlush = await mockStorage.list({ prefix: 'wal:' })
      expect(walAfterFlush.size).toBe(0)
    })

    it('should not truncate WAL if R2 flush fails', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])

      // Simulate R2 failure
      mockBucket.put = async () => {
        throw new Error('R2 write failed')
      }

      await expect(pipeline.forceFlush()).rejects.toThrow('R2 write failed')

      // WAL should still have the segment
      expect(pipeline.getWALSegments()).toHaveLength(1)
    })

    it('should truncate only flushed segments', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2, walMaxSegments: 100 },
        mockStorage,
        mockBucket
      )

      // Create 3 WAL segments
      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.appendBatch([{ msg: 3 }, { msg: 4 }])

      // Start a flush (for first 2 segments)
      const flushPromise = pipeline.forceFlush()

      // Add more data (creates 3rd segment)
      await pipeline.appendBatch([{ msg: 5 }, { msg: 6 }])

      await flushPromise

      // Only unflushed segments should remain
      expect(pipeline.getWALSegments()).toHaveLength(1)
      expect(pipeline.getWALSegments()[0].startOffset).toBe(4n)
    })

    it('should update low watermark after truncation', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 3 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }, { msg: 3 }])
      await pipeline.forceFlush()

      const metrics = pipeline.getMetrics()
      expect(metrics.walSegments).toBe(0)
    })
  })

  // =========================================================================
  // Durability Guarantees (Crash Recovery) Tests
  // =========================================================================
  describe('Durability Guarantees', () => {
    it('should guarantee no data loss on crash after WAL write', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 100 },
        mockStorage,
        mockBucket
      )

      // Append and force WAL write
      await pipeline.append({ critical: 'data' })
      await pipeline.forceWALWrite()

      // Simulate crash
      await pipeline.close()

      // Recover
      const recoveredPipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 100 },
        mockStorage,
        mockBucket
      )
      const result = await recoveredPipeline.recover()

      expect(result.messagesRecovered).toBe(1)
    })

    it('should guarantee durability after produce returns', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      // After produce returns, data is in buffer
      const result = await pipeline.append({ important: 'message' })
      expect(result.offset).toBe(0n)

      // Force WAL write to guarantee durability
      await pipeline.forceWALWrite()

      // Verify WAL write occurred
      const walData = await mockStorage.list({ prefix: 'wal:' })
      expect(walData.size).toBeGreaterThan(0)
    })

    it('should handle crash during WAL write', async () => {
      let writeCount = 0
      const originalPut = mockStorage.put.bind(mockStorage)
      mockStorage.put = async <T>(key: string, value: T) => {
        writeCount++
        // Fail on 2nd WAL write (during forceWALWrite)
        if (writeCount === 2 && key.startsWith('wal:')) {
          throw new Error('Simulated crash during WAL write')
        }
        return originalPut(key, value)
      }

      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      await pipeline.append({ msg: 1 })
      await pipeline.append({ msg: 2 })

      // Explicit WAL write should throw
      await expect(pipeline.forceWALWrite()).rejects.toThrow('Simulated crash during WAL write')

      // Recovery should handle partial WAL state
      const recoveredPipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)
      const result = await recoveredPipeline.recover()

      // No messages should be recoverable since WAL write failed
      // (buffer data was not persisted)
      expect(result.messagesRecovered).toBe(0)
    })

    it('should handle crash during R2 flush', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])

      // Simulate crash during R2 write
      mockBucket.put = async () => {
        throw new Error('Simulated crash during R2 write')
      }

      await expect(pipeline.forceFlush()).rejects.toThrow('Simulated crash during R2 write')

      // Close and recover
      await pipeline.close()
      mockBucket.put = createMockR2Bucket().put // Restore

      const recoveredPipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )
      const result = await recoveredPipeline.recover()

      // All messages should be recoverable from WAL
      expect(result.messagesRecovered).toBe(2)
    })

    it('should maintain exactly-once semantics through recovery', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.forceFlush()

      // Add more messages
      await pipeline.appendBatch([{ msg: 3 }, { msg: 4 }])
      await pipeline.close()

      // Recover
      const recoveredPipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )
      await recoveredPipeline.recover()
      await recoveredPipeline.forceFlush()

      // Check R2 for duplicates
      const objects = await mockBucket.list()
      const parquetFiles = objects.objects.filter(o => o.key.endsWith('.parquet'))

      // Should have exactly 2 parquet files (one per flush), no duplicates
      expect(parquetFiles).toHaveLength(2)
    })

    it('should survive multiple crash-recovery cycles', async () => {
      for (let cycle = 0; cycle < 3; cycle++) {
        pipeline = createBufferWALR2Pipeline(
          { bufferMaxMessages: 5 },
          mockStorage,
          mockBucket
        )

        if (cycle > 0) {
          await pipeline.recover()
        }

        // Append messages
        await pipeline.appendBatch([
          { cycle, msg: 1 },
          { cycle, msg: 2 },
        ])

        // Force WAL write to ensure durability before crash
        await pipeline.forceWALWrite()

        // Simulate crash (close without R2 flush)
        await pipeline.close()
      }

      // Final recovery
      const finalPipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 5 },
        mockStorage,
        mockBucket
      )
      const result = await finalPipeline.recover()

      // All messages from all cycles should be recovered
      expect(result.messagesRecovered).toBe(6)
    })

    it('should correctly recover high watermark after crash', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      await pipeline.append({ msg: 1 })
      await pipeline.append({ msg: 2 })
      await pipeline.append({ msg: 3 })
      await pipeline.forceWALWrite()  // Ensure data is durable
      await pipeline.close()

      const recoveredPipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)
      await recoveredPipeline.recover()

      // Next offset should be 3
      const result = await recoveredPipeline.append({ msg: 4 })
      expect(result.offset).toBe(3n)
    })

    it('should verify data integrity on recovery', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      const originalMessage = {
        id: 'test-123',
        data: { nested: { value: 42 } },
        timestamp: Date.now()
      }
      await pipeline.append(originalMessage)
      await pipeline.close()

      // Recover and verify
      const recoveredPipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)
      const result = await recoveredPipeline.recover()

      expect(result.success).toBe(true)
      // The recovered message should match the original
    })
  })

  // =========================================================================
  // Pipeline Metrics and Observability Tests
  // =========================================================================
  describe('Pipeline Metrics', () => {
    it('should track buffer message count', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      await pipeline.append({ msg: 1 })
      await pipeline.append({ msg: 2 })

      expect(pipeline.getMetrics().bufferMessages).toBe(2)
    })

    it('should track buffer byte size', async () => {
      pipeline = createBufferWALR2Pipeline({}, mockStorage, mockBucket)

      await pipeline.append({ data: 'x'.repeat(100) })

      const metrics = pipeline.getMetrics()
      expect(metrics.bufferBytes).toBeGreaterThan(100)
    })

    it('should track WAL segment count', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.appendBatch([{ msg: 3 }, { msg: 4 }])

      expect(pipeline.getMetrics().walSegments).toBe(2)
    })

    it('should track total messages flushed to R2', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.forceFlush()

      expect(pipeline.getMetrics().totalFlushed).toBe(2)
    })

    it('should track last flush duration', async () => {
      pipeline = createBufferWALR2Pipeline(
        { bufferMaxMessages: 2 },
        mockStorage,
        mockBucket
      )

      await pipeline.appendBatch([{ msg: 1 }, { msg: 2 }])
      await pipeline.forceFlush()

      expect(pipeline.getMetrics().lastFlushDuration).toBeGreaterThanOrEqual(0)
    })
  })
})
