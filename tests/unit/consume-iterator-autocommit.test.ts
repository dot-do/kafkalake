/**
 * Unit tests for consume-iterator auto-commit circuit breaker
 *
 * Tests for fixing silent auto-commit failures that can cause message loss.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { createConsumeIterator, type ConsumeOptions } from '../../src/client/consume-iterator.js'
import type { KafkaLakeMessage } from '../../src/types.js'
import { ConsumerError } from '../../src/errors.js'

// =============================================================================
// Fake Timer Implementation
// =============================================================================

let originalSetTimeout: typeof globalThis.setTimeout
let originalClearTimeout: typeof globalThis.clearTimeout
let timers: Array<{ id: number; callback: () => void; delay: number; scheduledAt: number }>
let currentTime: number
let nextTimerId: number

function setupFakeTimers() {
  originalSetTimeout = globalThis.setTimeout
  originalClearTimeout = globalThis.clearTimeout
  timers = []
  currentTime = 0
  nextTimerId = 1

  globalThis.setTimeout = ((callback: () => void, delay: number) => {
    const id = nextTimerId++
    timers.push({ id, callback, delay, scheduledAt: currentTime })
    return id as unknown as ReturnType<typeof setTimeout>
  }) as typeof globalThis.setTimeout

  globalThis.clearTimeout = ((id: number | ReturnType<typeof globalThis.clearTimeout>) => {
    const index = timers.findIndex(t => t.id === id)
    if (index !== -1) {
      timers.splice(index, 1)
    }
  }) as typeof globalThis.clearTimeout
}

function teardownFakeTimers() {
  globalThis.setTimeout = originalSetTimeout
  globalThis.clearTimeout = originalClearTimeout
}

async function advanceTimersByTimeAsync(ms: number): Promise<void> {
  currentTime += ms
  const toRun = timers.filter(t => t.scheduledAt + t.delay <= currentTime)
  for (const timer of toRun) {
    const index = timers.indexOf(timer)
    if (index !== -1) {
      timers.splice(index, 1)
      timer.callback()
    }
  }
  // Allow promises to settle
  await new Promise(resolve => originalSetTimeout(resolve, 0))
}

describe('Auto-commit Circuit Breaker', () => {
  beforeEach(() => {
    setupFakeTimers()
  })

  afterEach(() => {
    teardownFakeTimers()
  })

  // Helper to create a message
  const createMockMessage = (offset: bigint): KafkaLakeMessage<unknown> => ({
    _offset: offset,
    _ts: 0n,
    _partition: 0,
    _value: { data: `message-${offset}` },
  })

  describe('circuit breaker opens after N consecutive failures', () => {
    it('should throw ConsumerError after 3 consecutive auto-commit failures', async () => {
      // Track fetch calls to return messages only on first few calls
      let fetchCallCount = 0
      const fetchMessages = async () => {
        fetchCallCount++
        if (fetchCallCount <= 10) {
          return [createMockMessage(BigInt(fetchCallCount - 1))]
        }
        return []
      }

      const getHighWatermark = async () => 10n
      const loadConsumerGroup = async () => 0n

      let saveCallCount = 0
      const saveConsumerGroup = async () => {
        saveCallCount++
        throw new Error('Network timeout')
      }

      const options: ConsumeOptions = {
        groupId: 'test-group',
        autoCommit: true,
        autoCommitInterval: 100,
        autoCommitCircuitBreaker: {
          failureThreshold: 3,
          throwOnOpen: true,
        },
        maxWaitMs: 50,
      }

      const iterator = createConsumeIterator(
        'test-topic',
        options,
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup
      )

      const asyncIterator = iterator[Symbol.asyncIterator]()

      // Consume first message - this starts the auto-commit timer
      const msg1 = await asyncIterator.next()
      expect(msg1.done).toBe(false)

      // Advance timer to trigger first auto-commit (fails)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(saveCallCount).toBe(1)

      // Advance timer to trigger second auto-commit (fails)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(saveCallCount).toBe(2)

      // Advance timer to trigger third auto-commit (fails, circuit opens)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(saveCallCount).toBe(3)

      // Next iteration should throw because circuit breaker is open
      await expect(asyncIterator.next()).rejects.toThrow(ConsumerError)
    })

    it('should respect custom failure threshold', async () => {
      let fetchCallCount = 0
      const fetchMessages = async () => {
        fetchCallCount++
        if (fetchCallCount <= 10) {
          return [createMockMessage(BigInt(fetchCallCount - 1))]
        }
        return []
      }

      const getHighWatermark = async () => 10n
      const loadConsumerGroup = async () => 0n

      let saveCallCount = 0
      const saveConsumerGroup = async () => {
        saveCallCount++
        throw new Error('Network timeout')
      }

      const options: ConsumeOptions = {
        groupId: 'test-group',
        autoCommit: true,
        autoCommitInterval: 100,
        autoCommitCircuitBreaker: {
          failureThreshold: 5, // Custom threshold
          throwOnOpen: true,
        },
        maxWaitMs: 50,
      }

      const iterator = createConsumeIterator(
        'test-topic',
        options,
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup
      )

      const asyncIterator = iterator[Symbol.asyncIterator]()
      await asyncIterator.next()

      // 4 failures should not open circuit
      for (let i = 0; i < 4; i++) {
        await advanceTimersByTimeAsync(110)
        await advanceTimersByTimeAsync(10)
      }
      expect(saveCallCount).toBe(4)

      // Should still be able to get next message
      const msg2 = await asyncIterator.next()
      expect(msg2.done).toBe(false)

      // 5th failure should open circuit
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(saveCallCount).toBe(5)

      // Now should throw
      await expect(asyncIterator.next()).rejects.toThrow(ConsumerError)
    })
  })

  describe('circuit breaker can disable auto-commit instead of throwing', () => {
    it('should disable auto-commit when throwOnOpen is false', async () => {
      let fetchCallCount = 0
      const fetchMessages = async () => {
        fetchCallCount++
        if (fetchCallCount <= 10) {
          return [createMockMessage(BigInt(fetchCallCount - 1))]
        }
        return []
      }

      const getHighWatermark = async () => 10n
      const loadConsumerGroup = async () => 0n

      let saveCallCount = 0
      const saveConsumerGroup = async () => {
        saveCallCount++
        throw new Error('Network timeout')
      }

      const options: ConsumeOptions = {
        groupId: 'test-group',
        autoCommit: true,
        autoCommitInterval: 100,
        autoCommitCircuitBreaker: {
          failureThreshold: 3,
          throwOnOpen: false, // Disable auto-commit instead of throwing
        },
        maxWaitMs: 50,
      }

      const iterator = createConsumeIterator(
        'test-topic',
        options,
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup
      )

      const asyncIterator = iterator[Symbol.asyncIterator]()
      await asyncIterator.next()

      // Trigger 3 failures
      for (let i = 0; i < 3; i++) {
        await advanceTimersByTimeAsync(110)
        await advanceTimersByTimeAsync(10)
      }
      expect(saveCallCount).toBe(3)

      // Should still be able to consume messages (auto-commit disabled)
      const msg2 = await asyncIterator.next()
      expect(msg2.done).toBe(false)

      // More time passes but no more commit attempts
      await advanceTimersByTimeAsync(500)
      expect(saveCallCount).toBe(3) // No more attempts after circuit opened
    })
  })

  describe('circuit breaker recovery after successful commits', () => {
    it('should reset failure count after successful commit', async () => {
      let fetchCallCount = 0
      const fetchMessages = async () => {
        fetchCallCount++
        if (fetchCallCount <= 10) {
          return [createMockMessage(BigInt(fetchCallCount - 1))]
        }
        return []
      }

      const getHighWatermark = async () => 10n
      const loadConsumerGroup = async () => 0n

      let saveCallCount = 0
      let failCount = 0
      const savedOffsets: { groupId: string; offset: bigint }[] = []

      const saveConsumerGroup = async (groupId: string, offset: bigint) => {
        saveCallCount++
        failCount++
        // Fail first 2 times, then succeed
        if (failCount <= 2) {
          throw new Error('Network timeout')
        }
        savedOffsets.push({ groupId, offset })
        // Reset to start failing again after success
        failCount = 0
      }

      const options: ConsumeOptions = {
        groupId: 'test-group',
        autoCommit: true,
        autoCommitInterval: 100,
        autoCommitCircuitBreaker: {
          failureThreshold: 3,
          throwOnOpen: true,
        },
        maxWaitMs: 50,
      }

      const iterator = createConsumeIterator(
        'test-topic',
        options,
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup
      )

      const asyncIterator = iterator[Symbol.asyncIterator]()
      await asyncIterator.next()

      // Trigger 2 failures
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(saveCallCount).toBe(2)

      // Third attempt succeeds - should reset failure count
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(saveCallCount).toBe(3)
      expect(savedOffsets).toHaveLength(1)

      // Now fail again - should need 3 more failures to open circuit
      // (failCount was reset to 0 after success)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)

      // Should still be able to consume (only 2 failures since last success)
      const msg2 = await asyncIterator.next()
      expect(msg2.done).toBe(false)
    })
  })

  describe('onAutoCommitError callback for custom handling', () => {
    it('should call onAutoCommitError callback with error and failure count', async () => {
      let fetchCallCount = 0
      const fetchMessages = async () => {
        fetchCallCount++
        if (fetchCallCount <= 10) {
          return [createMockMessage(BigInt(fetchCallCount - 1))]
        }
        return []
      }

      const getHighWatermark = async () => 10n
      const loadConsumerGroup = async () => 0n
      const saveConsumerGroup = async () => {
        throw new Error('Commit failed')
      }

      const errorCallbackCalls: Array<{ error: Error; failureCount: number }> = []
      const errorCallback = (error: Error, failureCount: number) => {
        errorCallbackCalls.push({ error, failureCount })
      }

      const options: ConsumeOptions = {
        groupId: 'test-group',
        autoCommit: true,
        autoCommitInterval: 100,
        onAutoCommitError: errorCallback,
        maxWaitMs: 50,
      }

      const iterator = createConsumeIterator(
        'test-topic',
        options,
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup
      )

      const asyncIterator = iterator[Symbol.asyncIterator]()
      await asyncIterator.next()

      // Trigger first auto-commit failure
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)

      expect(errorCallbackCalls.length).toBe(1)
      expect(errorCallbackCalls[0].failureCount).toBe(1)
      expect(errorCallbackCalls[0].error.message).toBe('Commit failed')

      // Trigger second failure
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)

      expect(errorCallbackCalls.length).toBe(2)
      expect(errorCallbackCalls[1].failureCount).toBe(2)
    })

    it('should allow callback to throw to stop iteration', async () => {
      let fetchCallCount = 0
      const fetchMessages = async () => {
        fetchCallCount++
        if (fetchCallCount <= 10) {
          return [createMockMessage(BigInt(fetchCallCount - 1))]
        }
        return []
      }

      const getHighWatermark = async () => 10n
      const loadConsumerGroup = async () => 0n
      const saveConsumerGroup = async () => {
        throw new Error('Commit failed')
      }

      const errorCallback = (_error: Error, failureCount: number) => {
        if (failureCount >= 2) {
          throw new ConsumerError('Custom stop: too many failures')
        }
      }

      const options: ConsumeOptions = {
        groupId: 'test-group',
        autoCommit: true,
        autoCommitInterval: 100,
        onAutoCommitError: errorCallback,
        maxWaitMs: 50,
      }

      const iterator = createConsumeIterator(
        'test-topic',
        options,
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup
      )

      const asyncIterator = iterator[Symbol.asyncIterator]()
      await asyncIterator.next()

      // First failure - callback doesn't throw
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)

      // Second failure - callback throws
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)

      // Next iteration should throw the custom error
      await expect(asyncIterator.next()).rejects.toThrow('Custom stop: too many failures')
    })

    it('should still respect circuit breaker when callback is provided', async () => {
      let fetchCallCount = 0
      const fetchMessages = async () => {
        fetchCallCount++
        if (fetchCallCount <= 10) {
          return [createMockMessage(BigInt(fetchCallCount - 1))]
        }
        return []
      }

      const getHighWatermark = async () => 10n
      const loadConsumerGroup = async () => 0n
      const saveConsumerGroup = async () => {
        throw new Error('Commit failed')
      }

      const errorCallbackCalls: Array<{ failureCount: number }> = []
      const errorCallback = (_error: Error, failureCount: number) => {
        errorCallbackCalls.push({ failureCount })
      }

      const options: ConsumeOptions = {
        groupId: 'test-group',
        autoCommit: true,
        autoCommitInterval: 100,
        onAutoCommitError: errorCallback,
        autoCommitCircuitBreaker: {
          failureThreshold: 2,
          throwOnOpen: true,
        },
        maxWaitMs: 50,
      }

      const iterator = createConsumeIterator(
        'test-topic',
        options,
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup
      )

      const asyncIterator = iterator[Symbol.asyncIterator]()
      await asyncIterator.next()

      // First failure
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(errorCallbackCalls[0].failureCount).toBe(1)

      // Second failure - circuit opens
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(errorCallbackCalls[1].failureCount).toBe(2)

      // Should throw on next iteration
      await expect(asyncIterator.next()).rejects.toThrow(ConsumerError)
    })
  })

  describe('default behavior without circuit breaker config', () => {
    it('should throw by default after 3 failures when group is provided', async () => {
      let fetchCallCount = 0
      const fetchMessages = async () => {
        fetchCallCount++
        if (fetchCallCount <= 10) {
          return [createMockMessage(BigInt(fetchCallCount - 1))]
        }
        return []
      }

      const getHighWatermark = async () => 10n
      const loadConsumerGroup = async () => 0n

      let saveCallCount = 0
      const saveConsumerGroup = async () => {
        saveCallCount++
        throw new Error('Network timeout')
      }

      const options: ConsumeOptions = {
        groupId: 'test-group',
        autoCommit: true,
        autoCommitInterval: 100,
        maxWaitMs: 50,
      }

      const iterator = createConsumeIterator(
        'test-topic',
        options,
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup
      )

      const asyncIterator = iterator[Symbol.asyncIterator]()
      await asyncIterator.next()

      // Trigger 3 failures (default threshold)
      for (let i = 0; i < 3; i++) {
        await advanceTimersByTimeAsync(110)
        await advanceTimersByTimeAsync(10)
      }

      // Should throw on next iteration
      await expect(asyncIterator.next()).rejects.toThrow(ConsumerError)
    })
  })

  describe('interaction with manual commit', () => {
    it('should reset circuit breaker state after successful auto-commit', async () => {
      // This test verifies that a successful commit (either auto or via the
      // timer) resets the circuit breaker failure count
      let fetchCallCount = 0
      const fetchMessages = async () => {
        fetchCallCount++
        if (fetchCallCount <= 10) {
          return [createMockMessage(BigInt(fetchCallCount - 1))]
        }
        return []
      }

      const getHighWatermark = async () => 10n
      const loadConsumerGroup = async () => 0n

      let failureCount = 0
      let saveCallCount = 0
      const savedOffsets: { groupId: string; offset: bigint }[] = []

      // Fail 2 times, then succeed, then fail 2 more times, then succeed, etc.
      const saveConsumerGroup = async (groupId: string, offset: bigint) => {
        saveCallCount++
        failureCount++
        if (failureCount <= 2) {
          throw new Error('Network timeout')
        }
        // Success - reset for next cycle
        savedOffsets.push({ groupId, offset })
        failureCount = 0
      }

      const options: ConsumeOptions = {
        groupId: 'test-group',
        autoCommit: true,
        autoCommitInterval: 100,
        autoCommitCircuitBreaker: {
          failureThreshold: 3,
          throwOnOpen: true,
        },
        maxWaitMs: 50,
      }

      const iterator = createConsumeIterator(
        'test-topic',
        options,
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup
      )

      const asyncIterator = iterator[Symbol.asyncIterator]()
      await asyncIterator.next()

      // 2 failures then 1 success (3 calls total)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(saveCallCount).toBe(3)
      expect(savedOffsets).toHaveLength(1)

      // Now fail 2 more times (circuit breaker was reset by successful commit)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)

      // Should still be able to consume (only 2 failures since last success)
      const msg2 = await asyncIterator.next()
      expect(msg2.done).toBe(false)

      // The 3rd commit in the second cycle should succeed
      await advanceTimersByTimeAsync(110)
      await advanceTimersByTimeAsync(10)
      expect(savedOffsets).toHaveLength(2)
    })
  })
})
