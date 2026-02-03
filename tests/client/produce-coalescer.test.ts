/**
 * Tests for ProduceCoalescer - request coalescing for high-frequency produce.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import {
  ProduceCoalescer,
  type FlushFunction,
} from '../../src/client/produce-coalescer.js'
import type { ProduceMessage, PartitionResult } from '../../src/types.js'

/**
 * Creates a trackable flush function for testing.
 * Tracks call count and arguments without using vi.fn().
 */
function createTrackableFlush(
  impl?: (topic: string, messages: ProduceMessage<unknown>[]) => Promise<PartitionResult[]>
): {
  fn: FlushFunction
  calls: Array<{ topic: string; messages: ProduceMessage<unknown>[] }>
  callCount: () => number
  setImpl: (newImpl: (topic: string, messages: ProduceMessage<unknown>[]) => Promise<PartitionResult[]>) => void
  setResolvedValue: (value: PartitionResult[]) => void
  setRejectedValue: (error: Error) => void
} {
  const calls: Array<{ topic: string; messages: ProduceMessage<unknown>[] }> = []
  let currentImpl = impl ?? (async () => [{ offsets: [0n], partition: 0 }])

  const fn: FlushFunction = async (topic, messages) => {
    calls.push({ topic, messages: [...messages] })
    return currentImpl(topic, messages)
  }

  return {
    fn,
    calls,
    callCount: () => calls.length,
    setImpl: (newImpl) => { currentImpl = newImpl },
    setResolvedValue: (value) => { currentImpl = async () => value },
    setRejectedValue: (error) => { currentImpl = async () => { throw error } },
  }
}

describe('ProduceCoalescer', () => {
  let flush: ReturnType<typeof createTrackableFlush>
  let coalescer: ProduceCoalescer

  beforeEach(() => {
    vi.useFakeTimers()
    flush = createTrackableFlush()
  })

  afterEach(() => {
    coalescer?.dispose()
    vi.useRealTimers()
  })

  // ============================================================
  // CONSTRUCTION
  // ============================================================
  describe('construction', () => {
    it('should create with default config', () => {
      coalescer = new ProduceCoalescer(flush.fn)
      expect(coalescer).toBeDefined()
    })

    it('should create with custom config', () => {
      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 50,
        maxWaitMs: 10,
      })
      expect(coalescer).toBeDefined()
    })

    it('should throw on maxBatchSize < 1', () => {
      expect(() => new ProduceCoalescer(flush.fn, { maxBatchSize: 0 }))
        .toThrow('maxBatchSize must be at least 1')
    })

    it('should throw on negative maxWaitMs', () => {
      expect(() => new ProduceCoalescer(flush.fn, { maxWaitMs: -1 }))
        .toThrow('maxWaitMs must be non-negative')
    })
  })

  // ============================================================
  // BATCHING BEHAVIOR
  // ============================================================
  describe('batching behavior', () => {
    it('should batch multiple produce calls into a single flush', async () => {
      // Returns enough offsets for 3 messages
      flush.setResolvedValue([
        { offsets: [0n, 1n, 2n], partition: 0 },
      ])

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 10,
        maxWaitMs: 50,
      })

      // Issue 3 produce calls
      const p1 = coalescer.produce('events', { value: { a: 1 } })
      const p2 = coalescer.produce('events', { value: { a: 2 } })
      const p3 = coalescer.produce('events', { value: { a: 3 } })

      // Advance time to trigger flush
      vi.advanceTimersByTime(50)

      const [r1, r2, r3] = await Promise.all([p1, p2, p3])

      // Only one flush call should have been made
      expect(flush.callCount()).toBe(1)
      expect(flush.calls[0]?.topic).toBe('events')
      expect(flush.calls[0]?.messages).toEqual([
        { value: { a: 1 } },
        { value: { a: 2 } },
        { value: { a: 3 } },
      ])

      // Each caller gets their individual result
      expect(r1).toEqual({ offset: 0n, partition: 0 })
      expect(r2).toEqual({ offset: 1n, partition: 0 })
      expect(r3).toEqual({ offset: 2n, partition: 0 })
    })

    it('should keep separate buffers for different topics', async () => {
      flush.setImpl(async (_topic: string, messages: ProduceMessage<unknown>[]) => {
        const offsets = messages.map((_, i) => BigInt(i))
        return [{ offsets, partition: 0 }]
      })

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 10,
        maxWaitMs: 50,
      })

      const p1 = coalescer.produce('topic-a', { value: 'a1' })
      const p2 = coalescer.produce('topic-b', { value: 'b1' })
      const p3 = coalescer.produce('topic-a', { value: 'a2' })

      vi.advanceTimersByTime(50)

      await Promise.all([p1, p2, p3])

      // Two flush calls: one for topic-a, one for topic-b
      expect(flush.callCount()).toBe(2)

      const topicACalls = flush.calls.filter(c => c.topic === 'topic-a')
      const topicBCalls = flush.calls.filter(c => c.topic === 'topic-b')

      expect(topicACalls).toHaveLength(1)
      expect(topicACalls[0]?.messages).toEqual([
        { value: 'a1' },
        { value: 'a2' },
      ])
      expect(topicBCalls).toHaveLength(1)
      expect(topicBCalls[0]?.messages).toEqual([
        { value: 'b1' },
      ])
    })

    it('should include key and headers in batched messages', async () => {
      flush.setResolvedValue([
        { offsets: [0n, 1n], partition: 0 },
      ])

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 10,
        maxWaitMs: 50,
      })

      coalescer.produce('events', {
        key: 'user-1',
        value: { a: 1 },
        headers: { 'x-trace': 'abc' },
      })
      coalescer.produce('events', {
        key: 'user-2',
        value: { a: 2 },
      })

      vi.advanceTimersByTime(50)

      // Wait for promises to settle
      await vi.runAllTimersAsync()

      expect(flush.calls[0]?.topic).toBe('events')
      expect(flush.calls[0]?.messages).toEqual([
        { key: 'user-1', value: { a: 1 }, headers: { 'x-trace': 'abc' } },
        { key: 'user-2', value: { a: 2 } },
      ])
    })
  })

  // ============================================================
  // FLUSH ON THRESHOLD
  // ============================================================
  describe('flush on threshold', () => {
    it('should flush immediately when maxBatchSize is reached', async () => {
      flush.setImpl(async (_topic: string, messages: ProduceMessage<unknown>[]) => {
        const offsets = messages.map((_, i) => BigInt(i))
        return [{ offsets, partition: 0 }]
      })

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 3,
        maxWaitMs: 5000, // Long timer - should not be the trigger
      })

      // Add 3 messages (equals maxBatchSize)
      const p1 = coalescer.produce('events', { value: 1 })
      const p2 = coalescer.produce('events', { value: 2 })
      const p3 = coalescer.produce('events', { value: 3 })

      // Flush should have been triggered immediately without timer
      const [r1, r2, r3] = await Promise.all([p1, p2, p3])

      expect(flush.callCount()).toBe(1)
      expect(r1.offset).toBe(0n)
      expect(r2.offset).toBe(1n)
      expect(r3.offset).toBe(2n)
    })

    it('should flush in multiple batches when exceeding maxBatchSize', async () => {
      let implCallCount = 0
      flush.setImpl(async (_topic: string, messages: ProduceMessage<unknown>[]) => {
        const baseOffset = BigInt(implCallCount * 3)
        implCallCount++
        const offsets = messages.map((_, i) => baseOffset + BigInt(i))
        return [{ offsets, partition: 0 }]
      })

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 3,
        maxWaitMs: 5000,
      })

      // Add 3 messages (triggers first flush)
      const p1 = coalescer.produce('events', { value: 1 })
      const p2 = coalescer.produce('events', { value: 2 })
      const p3 = coalescer.produce('events', { value: 3 })

      // Add 2 more (does not reach threshold yet)
      const p4 = coalescer.produce('events', { value: 4 })
      const p5 = coalescer.produce('events', { value: 5 })

      // First batch should have flushed immediately
      const [r1, r2, r3] = await Promise.all([p1, p2, p3])
      expect(flush.callCount()).toBe(1)

      // Advance timer to flush remaining
      vi.advanceTimersByTime(5000)
      const [r4, r5] = await Promise.all([p4, p5])

      expect(flush.callCount()).toBe(2)
      expect(r4.offset).toBe(3n)
      expect(r5.offset).toBe(4n)
    })

    it('should flush with maxBatchSize of 1 (every message)', async () => {
      let implCallCount = 0
      flush.setImpl(async () => {
        return [{ offsets: [BigInt(implCallCount++)], partition: 0 }]
      })

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 1,
        maxWaitMs: 5000,
      })

      const r1 = await coalescer.produce('events', { value: 'a' })
      const r2 = await coalescer.produce('events', { value: 'b' })

      expect(flush.callCount()).toBe(2)
      expect(r1.offset).toBe(0n)
      expect(r2.offset).toBe(1n)
    })
  })

  // ============================================================
  // FLUSH ON TIMER
  // ============================================================
  describe('flush on timer', () => {
    it('should flush after maxWaitMs elapses', async () => {
      flush.setResolvedValue([
        { offsets: [0n], partition: 0 },
      ])

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 25,
      })

      const p = coalescer.produce('events', { value: 'hello' })

      // Not flushed yet
      expect(flush.callCount()).toBe(0)

      // Advance time past the wait threshold
      vi.advanceTimersByTime(25)

      const result = await p
      expect(flush.callCount()).toBe(1)
      expect(result.offset).toBe(0n)
    })

    it('should not flush before maxWaitMs', async () => {
      flush.setResolvedValue([
        { offsets: [0n], partition: 0 },
      ])

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 50,
      })

      coalescer.produce('events', { value: 'hello' })

      // Advance only 30ms (less than maxWaitMs)
      vi.advanceTimersByTime(30)

      expect(flush.callCount()).toBe(0)

      // Now advance past the threshold
      vi.advanceTimersByTime(20)

      expect(flush.callCount()).toBe(1)
    })

    it('should handle maxWaitMs of 0 (immediate flush on next tick)', async () => {
      flush.setResolvedValue([
        { offsets: [0n], partition: 0 },
      ])

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 0,
      })

      const p = coalescer.produce('events', { value: 'immediate' })

      vi.advanceTimersByTime(0)

      const result = await p
      expect(flush.callCount()).toBe(1)
      expect(result.offset).toBe(0n)
    })
  })

  // ============================================================
  // ERROR PROPAGATION
  // ============================================================
  describe('error propagation', () => {
    it('should reject all pending promises when flush fails', async () => {
      const flushError = new Error('Partition unavailable')
      flush.setRejectedValue(flushError)

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 10,
        maxWaitMs: 50,
      })

      const p1 = coalescer.produce('events', { value: 1 })
      const p2 = coalescer.produce('events', { value: 2 })

      vi.advanceTimersByTime(50)

      await expect(p1).rejects.toThrow('Partition unavailable')
      await expect(p2).rejects.toThrow('Partition unavailable')
    })

    it('should not affect other topics when one flush fails', async () => {
      flush.setImpl(async (topic: string) => {
        if (topic === 'failing-topic') {
          throw new Error('Topic failed')
        }
        return [{ offsets: [0n], partition: 0 }]
      })

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 10,
        maxWaitMs: 50,
      })

      const pFail = coalescer.produce('failing-topic', { value: 'bad' })
      const pOk = coalescer.produce('ok-topic', { value: 'good' })

      vi.advanceTimersByTime(50)

      await expect(pFail).rejects.toThrow('Topic failed')
      const result = await pOk
      expect(result.offset).toBe(0n)
    })

    it('should continue working after a flush error', async () => {
      let implCallCount = 0
      flush.setImpl(async () => {
        implCallCount++
        if (implCallCount === 1) {
          throw new Error('Transient error')
        }
        return [{ offsets: [0n], partition: 0 }]
      })

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 10,
        maxWaitMs: 50,
      })

      // First batch fails
      const p1 = coalescer.produce('events', { value: 'first' })
      vi.advanceTimersByTime(50)
      await expect(p1).rejects.toThrow('Transient error')

      // Second batch should succeed
      const p2 = coalescer.produce('events', { value: 'second' })
      vi.advanceTimersByTime(50)
      const result = await p2
      expect(result.offset).toBe(0n)
    })
  })

  // ============================================================
  // PENDING COUNTS
  // ============================================================
  describe('pending counts', () => {
    it('should track pending count per topic', () => {
      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 5000,
      })

      coalescer.produce('topic-a', { value: 1 })
      coalescer.produce('topic-a', { value: 2 })
      coalescer.produce('topic-b', { value: 3 })

      expect(coalescer.pendingCount('topic-a')).toBe(2)
      expect(coalescer.pendingCount('topic-b')).toBe(1)
      expect(coalescer.pendingCount('topic-c')).toBe(0)
    })

    it('should track total pending count', () => {
      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 5000,
      })

      coalescer.produce('topic-a', { value: 1 })
      coalescer.produce('topic-a', { value: 2 })
      coalescer.produce('topic-b', { value: 3 })

      expect(coalescer.totalPendingCount()).toBe(3)
    })

    it('should reset pending count after flush', async () => {
      flush.setResolvedValue([
        { offsets: [0n, 1n], partition: 0 },
      ])

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 50,
      })

      coalescer.produce('events', { value: 1 })
      coalescer.produce('events', { value: 2 })

      expect(coalescer.pendingCount('events')).toBe(2)

      vi.advanceTimersByTime(50)

      // After flush, buffer should be empty
      // Need to wait for the flush promise to resolve
      await vi.runAllTimersAsync()

      expect(coalescer.pendingCount('events')).toBe(0)
      expect(coalescer.totalPendingCount()).toBe(0)
    })
  })

  // ============================================================
  // FLUSH ALL
  // ============================================================
  describe('flushAll', () => {
    it('should flush all topic buffers', async () => {
      flush.setImpl(async (_topic: string, messages: ProduceMessage<unknown>[]) => {
        const offsets = messages.map((_, i) => BigInt(i))
        return [{ offsets, partition: 0 }]
      })

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 5000,
      })

      const p1 = coalescer.produce('topic-a', { value: 1 })
      const p2 = coalescer.produce('topic-b', { value: 2 })

      await coalescer.flushAll()

      // Both topics should have been flushed
      expect(flush.callCount()).toBe(2)

      const [r1, r2] = await Promise.all([p1, p2])
      expect(r1.offset).toBe(0n)
      expect(r2.offset).toBe(0n)
    })
  })

  // ============================================================
  // DISPOSE
  // ============================================================
  describe('dispose', () => {
    it('should reject pending messages on dispose', async () => {
      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 5000,
      })

      const p1 = coalescer.produce('events', { value: 1 })
      const p2 = coalescer.produce('events', { value: 2 })

      coalescer.dispose()

      await expect(p1).rejects.toThrow('disposed')
      await expect(p2).rejects.toThrow('disposed')
    })

    it('should reject new produce calls after dispose', async () => {
      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 5000,
      })

      coalescer.dispose()

      await expect(
        coalescer.produce('events', { value: 'too late' })
      ).rejects.toThrow('disposed')
    })

    it('should clear timers on dispose', () => {
      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 100,
        maxWaitMs: 5000,
      })

      coalescer.produce('events', { value: 1 })

      coalescer.dispose()

      // Advancing time should not trigger a flush
      vi.advanceTimersByTime(10000)
      expect(flush.callCount()).toBe(0)
    })
  })

  // ============================================================
  // INTEGRATION-STYLE TESTS
  // ============================================================
  describe('integration with KafkaLakeClient pattern', () => {
    it('should work with realistic produceMany return shapes', async () => {
      // Simulate produceMany returning multi-partition results
      flush.setResolvedValue([
        { offsets: [0n, 1n], partition: 0 },
        { offsets: [0n], partition: 1 },
      ])

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 10,
        maxWaitMs: 50,
      })

      const p1 = coalescer.produce('events', { value: 'a', key: 'k1' })
      const p2 = coalescer.produce('events', { value: 'b', key: 'k1' })
      const p3 = coalescer.produce('events', { value: 'c', key: 'k2' })

      vi.advanceTimersByTime(50)

      const [r1, r2, r3] = await Promise.all([p1, p2, p3])

      // Results should map back to individual callers
      expect(r1).toEqual({ offset: 0n, partition: 0 })
      expect(r2).toEqual({ offset: 1n, partition: 0 })
      expect(r3).toEqual({ offset: 0n, partition: 1 })
    })

    it('should handle high-frequency burst of produces', async () => {
      let totalFlushed = 0
      flush.setImpl(async (_topic: string, messages: ProduceMessage<unknown>[]) => {
        const offsets = messages.map((_, i) => BigInt(totalFlushed + i))
        totalFlushed += messages.length
        return [{ offsets, partition: 0 }]
      })

      coalescer = new ProduceCoalescer(flush.fn, {
        maxBatchSize: 50,
        maxWaitMs: 10,
      })

      // Simulate a burst of 200 messages
      const promises = Array.from({ length: 200 }, (_, i) =>
        coalescer.produce('burst-topic', { value: i })
      )

      // Should have triggered multiple flushes at batch size boundaries
      // 200 / 50 = 4 flushes from threshold
      const results = await Promise.all(promises)

      expect(results).toHaveLength(200)
      expect(flush.callCount()).toBe(4)

      // All offsets should be unique
      const offsets = results.map(r => r.offset)
      const uniqueOffsets = new Set(offsets)
      expect(uniqueOffsets.size).toBe(200)
    })
  })
})
