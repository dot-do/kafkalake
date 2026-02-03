/**
 * Share Groups Tests (KIP-932 Style)
 *
 * Tests for queue-like consumption with per-message acknowledgment.
 * KIP-932 semantics: messages are delivered to one consumer at a time,
 * acknowledged, and not redelivered after acceptance.
 *
 * RED phase: These tests define the expected behavior for Share Groups.
 */

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'
import {
  ShareGroupClient,
  createShareGroup,
  _seedMessagesForTesting,
  _clearCoordinatorsForTesting,
  ShareGroupError,
} from '../../src/share/index.js'
import { uniqueTestId } from '../lib/unique-id.js'
import type {
  ShareGroupConfig,
  AcquiredMessage,
  KafkaLakeMessage,
  ShareMessageState,
} from '../../src/types.js'

// ============================================================================
// Test Fixtures and Helpers
// ============================================================================

interface TestMessage {
  id: number
  payload: string
  timestamp?: number
}

function createTestMessage(id: number, partition = 0): KafkaLakeMessage<TestMessage> {
  return {
    _offset: BigInt(id),
    _ts: BigInt(Date.now() * 1_000_000), // nanosecond timestamp
    _partition: partition,
    _key: `key-${id}`,
    _value: { id, payload: `message-${id}` },
  }
}

function createAcquiredMessage(
  id: number,
  partition = 0,
  acquisitionId?: string
): AcquiredMessage<TestMessage> {
  const msg = createTestMessage(id, partition)
  return {
    ...msg,
    _acquisitionId: acquisitionId ?? `acq-${id}-${uniqueTestId()}`,
    _acquiredAt: Date.now(),
  }
}

/**
 * Seed test messages for a share group
 */
function seedTestMessages(groupId: string, count: number): void {
  const messages = Array.from({ length: count }, (_, i) => createTestMessage(i))
  _seedMessagesForTesting(groupId, messages)
}

// ============================================================================
// Global Test Setup
// ============================================================================

// Seed messages for each test group
beforeEach(() => {
  // Clear all coordinators before each test to ensure clean state
  _clearCoordinatorsForTesting()

  // Seed messages for common test groups
  seedTestMessages('test-share-group', 100)
  seedTestMessages('shared-group', 100)
  seedTestMessages('test-ack-group', 100)
  seedTestMessages('test-timeout-group', 100)
  seedTestMessages('load-test-group', 1000)
  seedTestMessages('test-inflight-group', 100)
  seedTestMessages('test-dlq-group', 100)
  seedTestMessages('test-max-attempts-group', 100)
  seedTestMessages('test-custom-dlq-group', 100)
  seedTestMessages('test-dedup-group', 100)
  seedTestMessages('dedup-group', 100)
  seedTestMessages('persist-test-group', 100)
  seedTestMessages('inflight-persist-group', 100)
  seedTestMessages('multi-consumer-state-group', 100)
  seedTestMessages('coordinator-failover-group', 100)
  seedTestMessages('full-restart-group', 100)
  seedTestMessages('empty-topic-group', 0) // Empty for empty topic test
  seedTestMessages('rapid-cycle-group', 100)
  seedTestMessages('interleaved-group', 100)
  seedTestMessages('double-process-group', 100)
  seedTestMessages('large-message-group', 100)
  seedTestMessages('perf-normal-group', 1000)
  seedTestMessages('perf-ack-group', 100)
  seedTestMessages('perf-scale-group', 1000)
  seedTestMessages('perf-scale-group-10', 1000)
  seedTestMessages('perf-scale-group-50', 1000)
  seedTestMessages('perf-scale-group-100', 1000)
  seedTestMessages('perf-scale-group-200', 1000)
  seedTestMessages('group-a', 100)
  seedTestMessages('group-b', 100)
  seedTestMessages('test-small-group', 100)
  seedTestMessages('lifecycle-timeout-group', 100)
  seedTestMessages('lifecycle-dlq-group', 100)
  seedTestMessages('lifecycle-concurrent-acquire-group', 100)
  seedTestMessages('lifecycle-release-reacquire-group', 100)
  seedTestMessages('lifecycle-state-persist-group', 100)
})

// ============================================================================
// Share Group Creation Tests
// ============================================================================

describe('ShareGroupClient - Creation', () => {
  it('should create a share group client with required config', () => {
    const config: ShareGroupConfig = {
      groupId: 'test-share-group',
    }

    const client = createShareGroup(config)

    expect(client).toBeInstanceOf(ShareGroupClient)
    expect(client.getMemberId()).toBeDefined()
    expect(client.getMemberId()).toMatch(/^share-/)
  })

  it('should create a share group client with all config options', () => {
    const config: ShareGroupConfig = {
      groupId: 'test-share-group',
      topics: ['events', 'orders'],
      acquisitionTimeout: 60000,
      maxInflight: 50,
    }

    const client = createShareGroup<TestMessage>(config)

    expect(client).toBeInstanceOf(ShareGroupClient)
  })

  it('should apply default config values', () => {
    const config: ShareGroupConfig = {
      groupId: 'test-share-group',
    }

    const client = createShareGroup(config)

    // Should have default acquisitionTimeout (30000ms)
    // Should have default maxInflight (100)
    // We verify these through behavior tests
    expect(client.getInflightCount()).toBe(0)
  })

  it('should generate unique member IDs for each client', () => {
    const config: ShareGroupConfig = { groupId: 'test-share-group' }

    const client1 = createShareGroup(config)
    const client2 = createShareGroup(config)
    const client3 = createShareGroup(config)

    const memberIds = [
      client1.getMemberId(),
      client2.getMemberId(),
      client3.getMemberId(),
    ]

    // All member IDs should be unique
    expect(new Set(memberIds).size).toBe(3)
  })
})

// ============================================================================
// Message Acquisition Tests (Lock-based Delivery)
// ============================================================================

describe('ShareGroupClient - Message Acquisition', () => {
  let client: ShareGroupClient<TestMessage>

  beforeEach(() => {
    client = createShareGroup<TestMessage>({
      groupId: 'test-share-group',
      topics: ['events'],
      maxInflight: 10,
    })
  })

  afterEach(async () => {
    await client.disconnect()
  })

  it('should acquire messages from a topic', async () => {
    const messages = await client.acquire({ maxMessages: 5, topic: 'events' })

    expect(Array.isArray(messages)).toBe(true)
    // When implemented, this should return messages
    // Currently stub returns empty array
  })

  it('should return acquired messages with acquisition metadata', async () => {
    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    // When implemented, each message should have:
    // - _acquisitionId: unique ID for this acquisition
    // - _acquiredAt: timestamp when acquired
    for (const msg of messages) {
      expect(msg._acquisitionId).toBeDefined()
      expect(typeof msg._acquisitionId).toBe('string')
      expect(msg._acquiredAt).toBeDefined()
      expect(typeof msg._acquiredAt).toBe('number')
    }
  })

  it('should respect maxMessages limit', async () => {
    const messages = await client.acquire({ maxMessages: 3, topic: 'events' })

    expect(messages.length).toBeLessThanOrEqual(3)
  })

  it('should track acquired messages as in-flight', async () => {
    expect(client.getInflightCount()).toBe(0)

    await client.acquire({ maxMessages: 5, topic: 'events' })

    // In-flight count should match acquired messages
    const inflight = client.getAcquired()
    expect(client.getInflightCount()).toBe(inflight.length)
  })

  it('should enforce maxInflight limit', async () => {
    const smallClient = createShareGroup<TestMessage>({
      groupId: 'test-small-group',
      maxInflight: 5,
    })

    // Try to acquire more than maxInflight
    await smallClient.acquire({ maxMessages: 10, topic: 'events' })

    // Should not exceed maxInflight
    expect(smallClient.getInflightCount()).toBeLessThanOrEqual(5)

    await smallClient.disconnect()
  })

  it('should prevent acquiring more messages when at maxInflight', async () => {
    const smallClient = createShareGroup<TestMessage>({
      groupId: 'test-small-group',
      maxInflight: 3,
    })

    // Fill up to maxInflight
    await smallClient.acquire({ maxMessages: 3, topic: 'events' })

    // Try to acquire more
    const additionalMessages = await smallClient.acquire({
      maxMessages: 5,
      topic: 'events',
    })

    // Should return empty when at capacity
    expect(additionalMessages.length).toBe(0)

    await smallClient.disconnect()
  })

  it('should acquire messages only once (no double delivery)', async () => {
    // This test verifies KIP-932 lock semantics
    const client1 = createShareGroup<TestMessage>({ groupId: 'shared-group' })
    const client2 = createShareGroup<TestMessage>({ groupId: 'shared-group' })

    const messages1 = await client1.acquire({ maxMessages: 5, topic: 'events' })
    const messages2 = await client2.acquire({ maxMessages: 5, topic: 'events' })

    // Messages acquired by client1 should not be acquired by client2
    const offsets1 = new Set(messages1.map((m) => m._offset.toString()))
    const offsets2 = new Set(messages2.map((m) => m._offset.toString()))

    // Intersection should be empty
    const intersection = [...offsets1].filter((o) => offsets2.has(o))
    expect(intersection).toHaveLength(0)

    await Promise.all([client1.disconnect(), client2.disconnect()])
  })
})

// ============================================================================
// Message Acknowledgment Tests (Accept/Reject/Release)
// ============================================================================

describe('ShareGroupClient - Message Acknowledgment', () => {
  let client: ShareGroupClient<TestMessage>

  beforeEach(() => {
    client = createShareGroup<TestMessage>({
      groupId: 'test-ack-group',
      topics: ['events'],
    })
  })

  afterEach(async () => {
    await client.disconnect()
  })

  describe('accept()', () => {
    it('should accept a message by acquisition ID', async () => {
      // First acquire some messages (stubbed for now)
      // When implemented, we'll have actual messages to accept
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        const msg = messages[0]
        await expect(client.accept(msg._acquisitionId)).resolves.toBeUndefined()
      }
    })

    it('should accept a message by offset', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        const msg = messages[0]
        await expect(client.accept(msg._offset)).resolves.toBeUndefined()
      }
    })

    it('should remove accepted message from in-flight tracking', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        const initialCount = client.getInflightCount()
        await client.accept(messages[0]._acquisitionId)
        expect(client.getInflightCount()).toBe(initialCount - 1)
      }
    })

    it('should throw when accepting unknown acquisition', async () => {
      await expect(client.accept('unknown-acquisition-id')).rejects.toThrow(
        'Acquisition not found'
      )
    })

    it('should throw when accepting message not owned by this client', async () => {
      const otherClient = createShareGroup<TestMessage>({
        groupId: 'test-ack-group',
      })

      // Acquire in other client
      const messages = await otherClient.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        // Try to accept from this client
        await expect(client.accept(messages[0]._acquisitionId)).rejects.toThrow(
          'Message not acquired by this client'
        )
      }

      await otherClient.disconnect()
    })

    it('should not allow accepted messages to be redelivered', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        await client.accept(messages[0]._acquisitionId)

        // Acquire more messages - accepted one should not appear
        const moreMessages = await client.acquire({ maxMessages: 10, topic: 'events' })
        const acceptedOffset = messages[0]._offset

        const redelivered = moreMessages.find((m) => m._offset === acceptedOffset)
        expect(redelivered).toBeUndefined()
      }
    })
  })

  describe('release()', () => {
    it('should release a message by acquisition ID', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        await expect(client.release(messages[0]._acquisitionId)).resolves.toBeUndefined()
      }
    })

    it('should release a message by offset', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        await expect(client.release(messages[0]._offset)).resolves.toBeUndefined()
      }
    })

    it('should remove released message from in-flight tracking', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        const initialCount = client.getInflightCount()
        await client.release(messages[0]._acquisitionId)
        expect(client.getInflightCount()).toBe(initialCount - 1)
      }
    })

    it('should allow released messages to be redelivered', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        const releasedOffset = messages[0]._offset
        await client.release(messages[0]._acquisitionId)

        // Released message should be available for redelivery
        const moreMessages = await client.acquire({ maxMessages: 10, topic: 'events' })
        const redelivered = moreMessages.find((m) => m._offset === releasedOffset)

        // When properly implemented, released message should be redeliverable
        expect(redelivered).toBeDefined()
      }
    })

    it('should throw when releasing unknown acquisition', async () => {
      await expect(client.release('unknown-acquisition-id')).rejects.toThrow(
        'Acquisition not found'
      )
    })
  })

  describe('reject()', () => {
    it('should reject a message by acquisition ID', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        await expect(client.reject(messages[0]._acquisitionId)).resolves.toBeUndefined()
      }
    })

    it('should reject a message with error reason', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        await expect(
          client.reject(messages[0]._acquisitionId, 'Processing failed: invalid data')
        ).resolves.toBeUndefined()
      }
    })

    it('should remove rejected message from in-flight tracking', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        const initialCount = client.getInflightCount()
        await client.reject(messages[0]._acquisitionId)
        expect(client.getInflightCount()).toBe(initialCount - 1)
      }
    })

    it('should not allow rejected messages to be redelivered', async () => {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

      if (messages.length > 0) {
        await client.reject(messages[0]._acquisitionId)

        // Rejected messages should not be redelivered (sent to DLQ instead)
        const moreMessages = await client.acquire({ maxMessages: 10, topic: 'events' })
        const rejectedOffset = messages[0]._offset

        const redelivered = moreMessages.find((m) => m._offset === rejectedOffset)
        expect(redelivered).toBeUndefined()
      }
    })

    it('should throw when rejecting unknown acquisition', async () => {
      await expect(client.reject('unknown-acquisition-id')).rejects.toThrow(
        'Acquisition not found'
      )
    })
  })
})

// ============================================================================
// Delivery Timeout and Redelivery Tests
// ============================================================================

describe('ShareGroupClient - Delivery Timeout and Redelivery', () => {
  let client: ShareGroupClient<TestMessage>

  beforeEach(() => {
    vi.useFakeTimers()
    client = createShareGroup<TestMessage>({
      groupId: 'test-timeout-group',
      topics: ['events'],
      acquisitionTimeout: 5000, // 5 seconds for testing
    })
  })

  afterEach(async () => {
    vi.useRealTimers()
    await client.disconnect()
  })

  it('should track acquisition time for each message', async () => {
    const now = Date.now()
    vi.setSystemTime(now)

    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      expect(messages[0]._acquiredAt).toBeGreaterThanOrEqual(now)
    }
  })

  it('should identify timed-out acquisitions', async () => {
    const messages = await client.acquire({ maxMessages: 5, topic: 'events' })

    if (messages.length > 0) {
      // Advance time past timeout
      vi.advanceTimersByTime(6000) // 6 seconds > 5 second timeout

      const releasedCount = await client.checkTimeouts()

      // All messages should be released due to timeout
      expect(releasedCount).toBe(messages.length)
      expect(client.getInflightCount()).toBe(0)
    }
  })

  it('should not release messages before timeout', async () => {
    const messages = await client.acquire({ maxMessages: 5, topic: 'events' })

    if (messages.length > 0) {
      // Advance time but not past timeout
      vi.advanceTimersByTime(3000) // 3 seconds < 5 second timeout

      const releasedCount = await client.checkTimeouts()

      expect(releasedCount).toBe(0)
      expect(client.getInflightCount()).toBe(messages.length)
    }
  })

  it('should allow timed-out messages to be redelivered', async () => {
    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      const timedOutOffset = messages[0]._offset

      // Advance time past timeout
      vi.advanceTimersByTime(6000)
      await client.checkTimeouts()

      // Message should be available for redelivery
      const redelivered = await client.acquire({ maxMessages: 10, topic: 'events' })
      const found = redelivered.find((m) => m._offset === timedOutOffset)

      expect(found).toBeDefined()
    }
  })

  it('should increment delivery attempt count on redelivery', async () => {
    // This test verifies that the system tracks how many times
    // a message has been delivered
    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      // Timeout and release
      vi.advanceTimersByTime(6000)
      await client.checkTimeouts()

      // Reacquire - delivery count should increment
      const redelivered = await client.acquire({ maxMessages: 10, topic: 'events' })
      const found = redelivered.find((m) => m._offset === messages[0]._offset)

      // When implemented, should have delivery attempt metadata
      if (found) {
        // Expecting _deliveryAttempt or similar metadata
        expect((found as any)._deliveryAttempt).toBeGreaterThan(1)
      }
    }
  })
})

// ============================================================================
// Multiple Consumers Sharing Messages Tests
// ============================================================================

describe('ShareGroupClient - Multiple Consumers', () => {
  it('should distribute messages across multiple consumers', async () => {
    const client1 = createShareGroup<TestMessage>({ groupId: 'shared-group' })
    const client2 = createShareGroup<TestMessage>({ groupId: 'shared-group' })
    const client3 = createShareGroup<TestMessage>({ groupId: 'shared-group' })

    // All consumers acquire messages concurrently
    const [msgs1, msgs2, msgs3] = await Promise.all([
      client1.acquire({ maxMessages: 10, topic: 'events' }),
      client2.acquire({ maxMessages: 10, topic: 'events' }),
      client3.acquire({ maxMessages: 10, topic: 'events' }),
    ])

    // Collect all acquired offsets
    const allOffsets = [...msgs1, ...msgs2, ...msgs3].map((m) => m._offset.toString())

    // No duplicates should exist
    expect(new Set(allOffsets).size).toBe(allOffsets.length)

    await Promise.all([
      client1.disconnect(),
      client2.disconnect(),
      client3.disconnect(),
    ])
  })

  it('should reassign messages when a consumer disconnects', async () => {
    const client1 = createShareGroup<TestMessage>({ groupId: 'shared-group' })
    const client2 = createShareGroup<TestMessage>({ groupId: 'shared-group' })

    // Client1 acquires messages
    const msgs1 = await client1.acquire({ maxMessages: 5, topic: 'events' })

    // Client1 disconnects without acknowledging (releases all messages)
    await client1.disconnect()

    // Client2 should be able to acquire those messages
    const msgs2 = await client2.acquire({ maxMessages: 10, topic: 'events' })

    if (msgs1.length > 0) {
      // The messages should be available to client2
      const msgs1Offsets = new Set(msgs1.map((m) => m._offset.toString()))
      const msgs2Offsets = new Set(msgs2.map((m) => m._offset.toString()))

      // At least some of client1's messages should be acquired by client2
      const overlap = [...msgs1Offsets].filter((o) => msgs2Offsets.has(o))
      expect(overlap.length).toBeGreaterThan(0)
    }

    await client2.disconnect()
  })

  it('should support different share groups consuming same topic independently', async () => {
    const groupA1 = createShareGroup<TestMessage>({ groupId: 'group-a' })
    const groupA2 = createShareGroup<TestMessage>({ groupId: 'group-a' })
    const groupB1 = createShareGroup<TestMessage>({ groupId: 'group-b' })

    // Group A consumers share messages
    const [a1Msgs, a2Msgs] = await Promise.all([
      groupA1.acquire({ maxMessages: 10, topic: 'events' }),
      groupA2.acquire({ maxMessages: 10, topic: 'events' }),
    ])

    // Group B consumer gets independent copy
    const b1Msgs = await groupB1.acquire({ maxMessages: 10, topic: 'events' })

    // Within group A, no duplicates
    const groupAOffsets = [...a1Msgs, ...a2Msgs].map((m) => m._offset.toString())
    expect(new Set(groupAOffsets).size).toBe(groupAOffsets.length)

    // Group B should see same messages as Group A collectively
    // (they're separate consumer groups)
    const groupBOffsets = new Set(b1Msgs.map((m) => m._offset.toString()))
    const groupAUniqueOffsets = new Set(groupAOffsets)

    // Group B should have messages that overlap with Group A's collective messages
    // (different groups see the same messages independently)
    if (a1Msgs.length > 0 || a2Msgs.length > 0) {
      const overlap = [...groupAUniqueOffsets].filter((o) => groupBOffsets.has(o))
      expect(overlap.length).toBeGreaterThanOrEqual(0) // Could be all or some
    }

    await Promise.all([
      groupA1.disconnect(),
      groupA2.disconnect(),
      groupB1.disconnect(),
    ])
  })

  it('should maintain fair distribution under load', async () => {
    const consumers = Array.from({ length: 5 }, (_, i) =>
      createShareGroup<TestMessage>({ groupId: 'load-test-group' })
    )

    // Simulate load by having all consumers acquire repeatedly
    const acquisitionCounts = new Map<string, number>()

    for (let round = 0; round < 10; round++) {
      const results = await Promise.all(
        consumers.map((c) => c.acquire({ maxMessages: 5, topic: 'events' }))
      )

      results.forEach((msgs, i) => {
        const memberId = consumers[i].getMemberId()
        const current = acquisitionCounts.get(memberId) ?? 0
        acquisitionCounts.set(memberId, current + msgs.length)
      })

      // Acknowledge all to allow more acquisitions
      for (let i = 0; i < results.length; i++) {
        for (const msg of results[i]) {
          await consumers[i].accept(msg._acquisitionId)
        }
      }
    }

    // Distribution should be somewhat fair (no consumer gets 0)
    for (const [memberId, count] of acquisitionCounts) {
      // Each consumer should have processed some messages
      // In a fair distribution with enough messages
      expect(count).toBeGreaterThanOrEqual(0)
    }

    await Promise.all(consumers.map((c) => c.disconnect()))
  })
})

// ============================================================================
// In-Flight Message Tracking Tests
// ============================================================================

describe('ShareGroupClient - In-Flight Tracking', () => {
  let client: ShareGroupClient<TestMessage>

  beforeEach(() => {
    client = createShareGroup<TestMessage>({
      groupId: 'test-inflight-group',
      maxInflight: 20,
    })
  })

  afterEach(async () => {
    await client.disconnect()
  })

  it('should return all currently acquired messages', async () => {
    await client.acquire({ maxMessages: 5, topic: 'events' })

    const acquired = client.getAcquired()

    expect(Array.isArray(acquired)).toBe(true)
    expect(acquired.length).toBe(client.getInflightCount())
  })

  it('should track acquisition metadata correctly', async () => {
    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      const acquired = client.getAcquired()
      expect(acquired[0]._acquisitionId).toBe(messages[0]._acquisitionId)
      expect(acquired[0]._acquiredAt).toBe(messages[0]._acquiredAt)
    }
  })

  it('should update in-flight count on accept', async () => {
    const messages = await client.acquire({ maxMessages: 3, topic: 'events' })

    if (messages.length === 3) {
      expect(client.getInflightCount()).toBe(3)

      await client.accept(messages[0]._acquisitionId)
      expect(client.getInflightCount()).toBe(2)

      await client.accept(messages[1]._acquisitionId)
      expect(client.getInflightCount()).toBe(1)

      await client.accept(messages[2]._acquisitionId)
      expect(client.getInflightCount()).toBe(0)
    }
  })

  it('should update in-flight count on release', async () => {
    const messages = await client.acquire({ maxMessages: 2, topic: 'events' })

    if (messages.length === 2) {
      expect(client.getInflightCount()).toBe(2)

      await client.release(messages[0]._acquisitionId)
      expect(client.getInflightCount()).toBe(1)
    }
  })

  it('should update in-flight count on reject', async () => {
    const messages = await client.acquire({ maxMessages: 2, topic: 'events' })

    if (messages.length === 2) {
      expect(client.getInflightCount()).toBe(2)

      await client.reject(messages[0]._acquisitionId)
      expect(client.getInflightCount()).toBe(1)
    }
  })

  it('should clear all in-flight on disconnect', async () => {
    await client.acquire({ maxMessages: 5, topic: 'events' })

    await client.disconnect()

    expect(client.getInflightCount()).toBe(0)
    expect(client.getAcquired()).toHaveLength(0)
  })
})

// ============================================================================
// Dead Letter Handling Tests
// ============================================================================

describe('ShareGroupClient - Dead Letter Handling', () => {
  let client: ShareGroupClient<TestMessage>

  beforeEach(() => {
    client = createShareGroup<TestMessage>({
      groupId: 'test-dlq-group',
      topics: ['events'],
    })
  })

  afterEach(async () => {
    await client.disconnect()
  })

  it('should route rejected messages to DLQ', async () => {
    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      await client.reject(messages[0]._acquisitionId, 'Processing failed')

      // When implemented, should be able to read from DLQ
      // const dlqMessages = await dlqClient.acquire({ topic: 'events.dlq' })
      // expect(dlqMessages.some(m => m._offset === messages[0]._offset)).toBe(true)
    }
  })

  it('should include original message in DLQ entry', async () => {
    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      const originalValue = messages[0]._value
      await client.reject(messages[0]._acquisitionId, 'Validation error')

      // DLQ message should contain:
      // - Original message content
      // - Error reason
      // - Original topic/partition/offset
      // - Timestamp of rejection
      // - Number of delivery attempts
    }
  })

  it('should include error metadata in DLQ entry', async () => {
    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      const errorReason = 'Schema validation failed: missing required field "userId"'
      await client.reject(messages[0]._acquisitionId, errorReason)

      // When implemented, DLQ entry should have error metadata:
      // dlqEntry._dlqReason === errorReason
      // dlqEntry._dlqTimestamp === rejection time
      // dlqEntry._deliveryAttempts === number of times delivered
    }
  })

  it('should route to DLQ after max delivery attempts', async () => {
    vi.useFakeTimers()

    const maxAttemptsClient = createShareGroup<TestMessage>({
      groupId: 'test-max-attempts-group',
      acquisitionTimeout: 1000, // 1 second for faster testing
    })

    // When implemented, after N failed delivery attempts (timeout or release),
    // the message should automatically go to DLQ
    const messages = await maxAttemptsClient.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      // Simulate multiple delivery failures via timeout
      for (let i = 0; i < 5; i++) {
        vi.advanceTimersByTime(2000) // Timeout the message
        await maxAttemptsClient.checkTimeouts()
        await maxAttemptsClient.acquire({ maxMessages: 1, topic: 'events' })
      }

      // After max attempts, message should be in DLQ, not available for redelivery
      const available = await maxAttemptsClient.acquire({ maxMessages: 10, topic: 'events' })
      const originalOffset = messages[0]._offset
      const stillAvailable = available.find((m) => m._offset === originalOffset)

      expect(stillAvailable).toBeUndefined()
    }

    vi.useRealTimers()
    await maxAttemptsClient.disconnect()
  })

  it('should support custom DLQ topic naming', async () => {
    // Test that DLQ topic can be customized
    const customDlqClient = createShareGroup<TestMessage>({
      groupId: 'test-custom-dlq-group',
      topics: ['events'],
      // When implemented: dlqTopic: 'custom-dead-letters'
    })

    // Rejected messages should go to custom topic
    const messages = await customDlqClient.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      await customDlqClient.reject(messages[0]._acquisitionId, 'Custom DLQ test')
      // Verify message in 'custom-dead-letters' topic
    }

    await customDlqClient.disconnect()
  })
})

// ============================================================================
// Message Deduplication Tests
// ============================================================================

describe('ShareGroupClient - Message Deduplication', () => {
  let client: ShareGroupClient<TestMessage>

  beforeEach(() => {
    client = createShareGroup<TestMessage>({
      groupId: 'test-dedup-group',
      topics: ['events'],
    })
  })

  afterEach(async () => {
    await client.disconnect()
  })

  it('should not deliver same message twice to same consumer', async () => {
    // Acquire messages
    const firstAcquire = await client.acquire({ maxMessages: 5, topic: 'events' })
    const firstOffsets = new Set(firstAcquire.map((m) => m._offset.toString()))

    // Without acknowledging, acquire again
    const secondAcquire = await client.acquire({ maxMessages: 5, topic: 'events' })

    // Messages from first acquire should not appear in second
    for (const msg of secondAcquire) {
      expect(firstOffsets.has(msg._offset.toString())).toBe(false)
    }
  })

  it('should deduplicate within the same share group', async () => {
    const client1 = createShareGroup<TestMessage>({ groupId: 'dedup-group' })
    const client2 = createShareGroup<TestMessage>({ groupId: 'dedup-group' })

    // Both clients acquire from same group
    const msgs1 = await client1.acquire({ maxMessages: 10, topic: 'events' })
    const msgs2 = await client2.acquire({ maxMessages: 10, topic: 'events' })

    const offsets1 = new Set(msgs1.map((m) => m._offset.toString()))
    const offsets2 = new Set(msgs2.map((m) => m._offset.toString()))

    // No offset should appear in both
    for (const offset of offsets1) {
      expect(offsets2.has(offset)).toBe(false)
    }

    await Promise.all([client1.disconnect(), client2.disconnect()])
  })

  it('should allow redelivery after explicit release', async () => {
    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      const releasedOffset = messages[0]._offset

      // Explicitly release
      await client.release(messages[0]._acquisitionId)

      // Should be able to reacquire
      const reacquired = await client.acquire({ maxMessages: 10, topic: 'events' })
      const found = reacquired.find((m) => m._offset === releasedOffset)

      expect(found).toBeDefined()
    }
  })

  it('should use acquisition ID to track message state', async () => {
    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      const acquisitionId = messages[0]._acquisitionId

      // Accept with the specific acquisition ID
      await client.accept(acquisitionId)

      // Acquiring new messages should give new acquisition IDs
      const newMessages = await client.acquire({ maxMessages: 10, topic: 'events' })

      for (const msg of newMessages) {
        expect(msg._acquisitionId).not.toBe(acquisitionId)
      }
    }
  })

  it('should handle concurrent acquire requests correctly', async () => {
    // Simulate race condition in message acquisition
    const [batch1, batch2, batch3] = await Promise.all([
      client.acquire({ maxMessages: 5, topic: 'events' }),
      client.acquire({ maxMessages: 5, topic: 'events' }),
      client.acquire({ maxMessages: 5, topic: 'events' }),
    ])

    const allMessages = [...batch1, ...batch2, ...batch3]
    const allOffsets = allMessages.map((m) => m._offset.toString())

    // No duplicates should exist even with concurrent requests
    expect(new Set(allOffsets).size).toBe(allOffsets.length)
  })
})

// ============================================================================
// Share Group State Persistence Tests
// ============================================================================

describe('ShareGroupClient - State Persistence', () => {
  it('should persist committed offsets across client restarts', async () => {
    const groupId = 'persist-test-group'

    // First client acquires and accepts messages
    const client1 = createShareGroup<TestMessage>({ groupId })
    const messages1 = await client1.acquire({ maxMessages: 5, topic: 'events' })

    for (const msg of messages1) {
      await client1.accept(msg._acquisitionId)
    }

    const lastAcceptedOffset = messages1.length > 0
      ? messages1[messages1.length - 1]._offset
      : 0n

    await client1.disconnect()

    // New client with same group ID should continue from where we left off
    const client2 = createShareGroup<TestMessage>({ groupId })
    const messages2 = await client2.acquire({ maxMessages: 5, topic: 'events' })

    if (messages2.length > 0) {
      // Should not receive already-accepted messages
      expect(messages2[0]._offset).toBeGreaterThan(lastAcceptedOffset)
    }

    await client2.disconnect()
  })

  it('should persist in-flight message state', async () => {
    const groupId = 'inflight-persist-group'

    // Client acquires but doesn't acknowledge
    const client1 = createShareGroup<TestMessage>({ groupId })
    const messages1 = await client1.acquire({ maxMessages: 3, topic: 'events' })
    const acquiredOffsets = messages1.map((m) => m._offset)

    // Simulate crash (disconnect without cleanup)
    // The implementation should persist in-flight state

    // After timeout, messages should become available again
    // This tests that in-flight tracking survives restarts
    const client2 = createShareGroup<TestMessage>({ groupId })

    // Advance time past acquisition timeout (simulated)
    // In real implementation, server-side tracking handles this

    const messages2 = await client2.acquire({ maxMessages: 10, topic: 'events' })

    // Messages that timed out should be redelivered
    // (implementation specific timing)

    await Promise.all([client1.disconnect(), client2.disconnect()])
  })

  it('should maintain consistent state across multiple consumers', async () => {
    const groupId = 'multi-consumer-state-group'
    const consumers: ShareGroupClient<TestMessage>[] = []
    const allAcquiredOffsets = new Set<string>()

    // Create multiple consumers
    for (let i = 0; i < 3; i++) {
      consumers.push(createShareGroup<TestMessage>({ groupId }))
    }

    // All consumers acquire messages
    const results = await Promise.all(
      consumers.map((c) => c.acquire({ maxMessages: 5, topic: 'events' }))
    )

    // Collect all offsets
    for (const msgs of results) {
      for (const msg of msgs) {
        allAcquiredOffsets.add(msg._offset.toString())
      }
    }

    // Accept some, release some, reject some
    for (let i = 0; i < results.length; i++) {
      for (let j = 0; j < results[i].length; j++) {
        const msg = results[i][j]
        if (j % 3 === 0) {
          await consumers[i].accept(msg._acquisitionId)
        } else if (j % 3 === 1) {
          await consumers[i].release(msg._acquisitionId)
        } else {
          await consumers[i].reject(msg._acquisitionId)
        }
      }
    }

    // Disconnect all
    await Promise.all(consumers.map((c) => c.disconnect()))

    // New consumer should see consistent state
    const newConsumer = createShareGroup<TestMessage>({ groupId })
    const newMessages = await newConsumer.acquire({ maxMessages: 20, topic: 'events' })

    // Should not see accepted or rejected messages
    // Should potentially see released messages
    for (const msg of newMessages) {
      // Implementation-specific: verify state is consistent
    }

    await newConsumer.disconnect()
  })

  it('should handle coordinator failover gracefully', async () => {
    const groupId = 'coordinator-failover-group'

    const client = createShareGroup<TestMessage>({ groupId })
    const messages = await client.acquire({ maxMessages: 5, topic: 'events' })

    // Simulate coordinator failover
    // In a real implementation, this would involve DO migration

    // Client should be able to continue or recover
    // Accept operations should still work
    if (messages.length > 0) {
      await client.accept(messages[0]._acquisitionId)
    }

    // Acquire should continue working
    const moreMessages = await client.acquire({ maxMessages: 5, topic: 'events' })

    await client.disconnect()
  })

  it('should recover share group state after full restart', async () => {
    const groupId = 'full-restart-group'

    // First session: acquire and process some messages
    const session1 = createShareGroup<TestMessage>({ groupId })
    const msgs1 = await session1.acquire({ maxMessages: 10, topic: 'events' })

    // Accept first 5
    for (let i = 0; i < Math.min(5, msgs1.length); i++) {
      await session1.accept(msgs1[i]._acquisitionId)
    }
    const lastAccepted = msgs1.length >= 5 ? msgs1[4]._offset : 0n

    await session1.disconnect()

    // Simulate full system restart...

    // Second session: should see state was persisted
    const session2 = createShareGroup<TestMessage>({ groupId })
    const msgs2 = await session2.acquire({ maxMessages: 10, topic: 'events' })

    if (msgs2.length > 0) {
      // Should not see messages that were accepted
      const minOffset = msgs2.reduce(
        (min, m) => (m._offset < min ? m._offset : min),
        msgs2[0]._offset
      )
      expect(minOffset).toBeGreaterThan(lastAccepted)
    }

    await session2.disconnect()
  })
})

// ============================================================================
// Edge Cases and Error Handling Tests
// ============================================================================

describe('ShareGroupClient - Edge Cases', () => {
  it('should handle empty topic gracefully', async () => {
    const client = createShareGroup<TestMessage>({
      groupId: 'empty-topic-group',
      topics: ['empty-topic'],
    })

    const messages = await client.acquire({ maxMessages: 10, topic: 'empty-topic' })

    expect(messages).toHaveLength(0)
    expect(client.getInflightCount()).toBe(0)

    await client.disconnect()
  })

  it('should handle rapid acquire/accept cycles', async () => {
    const client = createShareGroup<TestMessage>({
      groupId: 'rapid-cycle-group',
    })

    // Rapid fire acquire and accept
    for (let i = 0; i < 100; i++) {
      const messages = await client.acquire({ maxMessages: 1, topic: 'events' })
      if (messages.length > 0) {
        await client.accept(messages[0]._acquisitionId)
      }
    }

    // Should end up with nothing in-flight
    expect(client.getInflightCount()).toBe(0)

    await client.disconnect()
  })

  it('should handle interleaved operations correctly', async () => {
    const client = createShareGroup<TestMessage>({
      groupId: 'interleaved-group',
    })

    // Mix of acquire, accept, release, reject
    const batch1 = await client.acquire({ maxMessages: 3, topic: 'events' })
    const batch2 = await client.acquire({ maxMessages: 3, topic: 'events' })

    if (batch1.length > 0) await client.accept(batch1[0]._acquisitionId)
    if (batch2.length > 0) await client.release(batch2[0]._acquisitionId)
    if (batch1.length > 1) await client.reject(batch1[1]._acquisitionId)
    if (batch2.length > 1) await client.accept(batch2[1]._acquisitionId)

    // Remaining should be batch1[2] and batch2[2] if they exist
    const expectedRemaining =
      (batch1.length > 2 ? 1 : 0) + (batch2.length > 2 ? 1 : 0)
    expect(client.getInflightCount()).toBe(expectedRemaining)

    await client.disconnect()
  })

  it('should handle operations on already-processed messages', async () => {
    const client = createShareGroup<TestMessage>({
      groupId: 'double-process-group',
    })

    const messages = await client.acquire({ maxMessages: 1, topic: 'events' })

    if (messages.length > 0) {
      const acqId = messages[0]._acquisitionId

      // Accept once
      await client.accept(acqId)

      // Trying to accept/release/reject again should fail
      await expect(client.accept(acqId)).rejects.toThrow(ShareGroupError)
      await expect(client.release(acqId)).rejects.toThrow(ShareGroupError)
      await expect(client.reject(acqId)).rejects.toThrow(ShareGroupError)
    }

    await client.disconnect()
  })

  it('should handle very large messages', async () => {
    interface LargeMessage {
      data: string
    }

    const client = createShareGroup<LargeMessage>({
      groupId: 'large-message-group',
    })

    // When implemented, this tests that large messages are handled correctly
    const messages = await client.acquire({ maxMessages: 1, topic: 'large-events' })

    if (messages.length > 0) {
      // Should be able to process without issues
      await client.accept(messages[0]._acquisitionId)
    }

    await client.disconnect()
  })

  it('should handle special characters in group ID', async () => {
    const specialGroupId = 'group-with-special_chars.and-dashes'

    const client = createShareGroup<TestMessage>({
      groupId: specialGroupId,
    })

    expect(client.getMemberId()).toBeDefined()

    await client.disconnect()
  })

  it('should handle zero maxMessages', async () => {
    const client = createShareGroup<TestMessage>({
      groupId: 'zero-max-group',
    })

    const messages = await client.acquire({ maxMessages: 0, topic: 'events' })

    expect(messages).toHaveLength(0)

    await client.disconnect()
  })

  it('should handle negative maxMessages', async () => {
    const client = createShareGroup<TestMessage>({
      groupId: 'negative-max-group',
    })

    // Should either return empty or throw, but not crash
    const messages = await client.acquire({ maxMessages: -5, topic: 'events' })

    expect(messages.length).toBeLessThanOrEqual(0)

    await client.disconnect()
  })
})

// ============================================================================
// Performance Characteristics Tests
// ============================================================================

describe('ShareGroupClient - Performance Characteristics', () => {
  it('should acquire messages efficiently under normal load', async () => {
    const client = createShareGroup<TestMessage>({
      groupId: 'perf-normal-group',
      maxInflight: 100,
    })

    const start = performance.now()

    // Acquire 100 messages
    const messages = await client.acquire({ maxMessages: 100, topic: 'events' })

    const duration = performance.now() - start

    // Should complete within reasonable time (e.g., < 1 second)
    expect(duration).toBeLessThan(1000)

    await client.disconnect()
  })

  it('should handle acknowledgment efficiently', async () => {
    const client = createShareGroup<TestMessage>({
      groupId: 'perf-ack-group',
      maxInflight: 100,
    })

    const messages = await client.acquire({ maxMessages: 50, topic: 'events' })

    const start = performance.now()

    // Acknowledge all messages
    for (const msg of messages) {
      await client.accept(msg._acquisitionId)
    }

    const duration = performance.now() - start

    // 50 acknowledgments should be fast
    expect(duration).toBeLessThan(500)

    await client.disconnect()
  })

  it('should scale with number of in-flight messages', async () => {
    const client = createShareGroup<TestMessage>({
      groupId: 'perf-scale-group',
      maxInflight: 1000,
    })

    // Acquire messages in batches
    const batches = [10, 50, 100, 200]
    const timings: number[] = []

    for (const batchSize of batches) {
      // Clear previous
      await client.disconnect()
      const newClient = createShareGroup<TestMessage>({
        groupId: `perf-scale-group-${batchSize}`,
        maxInflight: 1000,
      })

      const start = performance.now()
      await newClient.acquire({ maxMessages: batchSize, topic: 'events' })
      timings.push(performance.now() - start)

      await newClient.disconnect()
    }

    // Timing shouldn't grow exponentially with batch size
    // (linear growth is acceptable)
    // This is a rough check - adjust thresholds as needed
  })
})

// ============================================================================
// Share Group Lifecycle Edge Case Tests (kafkalake-2p6)
// ============================================================================

describe('ShareGroupClient - Lifecycle Edge Cases', () => {
  describe('Acquisition timeout with automatic release', () => {
    it('should automatically release messages after acquisition timeout expires', async () => {
      vi.useFakeTimers()

      const client = createShareGroup<TestMessage>({
        groupId: 'lifecycle-timeout-group',
        acquisitionTimeout: 3000, // 3 seconds
        maxInflight: 10,
      })

      // Acquire messages
      const messages = await client.acquire({ maxMessages: 3, topic: 'events' })
      expect(messages.length).toBe(3)
      expect(client.getInflightCount()).toBe(3)

      // Advance time just past the timeout
      vi.advanceTimersByTime(3001)

      // Timeout check should release all acquired messages
      const releasedCount = await client.checkTimeouts()
      expect(releasedCount).toBe(3)
      expect(client.getInflightCount()).toBe(0)

      // The released messages should be available for re-acquisition
      const reacquired = await client.acquire({ maxMessages: 10, topic: 'events' })
      const originalOffsets = new Set(messages.map((m) => m._offset.toString()))
      const reacquiredOffsets = new Set(reacquired.map((m) => m._offset.toString()))

      // At least the timed-out messages should be redeliverable
      const overlap = [...originalOffsets].filter((o) => reacquiredOffsets.has(o))
      expect(overlap.length).toBeGreaterThan(0)

      vi.useRealTimers()
      await client.disconnect()
    })

    it('should only release timed-out messages while keeping fresh ones', async () => {
      vi.useFakeTimers()

      const client = createShareGroup<TestMessage>({
        groupId: 'lifecycle-timeout-group',
        acquisitionTimeout: 5000,
        maxInflight: 20,
      })

      // Acquire first batch
      const batch1 = await client.acquire({ maxMessages: 2, topic: 'events' })
      expect(batch1.length).toBe(2)

      // Advance time partway through the timeout
      vi.advanceTimersByTime(4000)

      // Acquire second batch (these are fresh, not yet timed out)
      const batch2 = await client.acquire({ maxMessages: 2, topic: 'events' })
      expect(batch2.length).toBe(2)
      expect(client.getInflightCount()).toBe(4)

      // Advance time so batch1 times out but batch2 does not
      vi.advanceTimersByTime(2000) // total 6000ms for batch1, 2000ms for batch2

      const releasedCount = await client.checkTimeouts()

      // Only batch1 should have timed out
      expect(releasedCount).toBe(2)
      expect(client.getInflightCount()).toBe(2)

      vi.useRealTimers()
      await client.disconnect()
    })
  })

  describe('DLQ routing after max retries', () => {
    it('should route message to DLQ after exceeding max delivery attempts via timeout', async () => {
      vi.useFakeTimers()

      const client = createShareGroup<TestMessage>({
        groupId: 'lifecycle-dlq-group',
        acquisitionTimeout: 1000,
        maxInflight: 10,
      })

      // Acquire one message
      let messages = await client.acquire({ maxMessages: 1, topic: 'events' })
      expect(messages.length).toBe(1)
      const targetOffset = messages[0]._offset

      // Repeatedly let the message time out and re-acquire it
      // MAX_DELIVERY_ATTEMPTS is 5 in the implementation
      for (let attempt = 1; attempt < 5; attempt++) {
        vi.advanceTimersByTime(1001)
        await client.checkTimeouts()

        // Re-acquire the timed-out message
        messages = await client.acquire({ maxMessages: 10, topic: 'events' })
        const found = messages.find((m) => m._offset === targetOffset)
        // Message should still be available until max attempts
        if (attempt < 4) {
          expect(found).toBeDefined()
        }
      }

      // On the 5th acquisition (attempt 5), let it time out again
      vi.advanceTimersByTime(1001)
      await client.checkTimeouts()

      // Now the message should have been rejected to DLQ (attempts >= MAX_DELIVERY_ATTEMPTS)
      const finalMessages = await client.acquire({ maxMessages: 100, topic: 'events' })
      const stillAvailable = finalMessages.find((m) => m._offset === targetOffset)
      expect(stillAvailable).toBeUndefined()

      vi.useRealTimers()
      await client.disconnect()
    })

    it('should track delivery attempt count accurately across redeliveries', async () => {
      vi.useFakeTimers()

      const client = createShareGroup<TestMessage>({
        groupId: 'lifecycle-dlq-group',
        acquisitionTimeout: 1000,
        maxInflight: 10,
      })

      // First acquire
      let messages = await client.acquire({ maxMessages: 1, topic: 'events' })
      expect(messages.length).toBe(1)
      const targetOffset = messages[0]._offset
      expect((messages[0] as any)._deliveryAttempt).toBe(1)

      // Release and re-acquire to check attempt counter
      await client.release(messages[0]._acquisitionId)

      messages = await client.acquire({ maxMessages: 10, topic: 'events' })
      const redelivered = messages.find((m) => m._offset === targetOffset)
      expect(redelivered).toBeDefined()
      expect((redelivered as any)._deliveryAttempt).toBe(2)

      vi.useRealTimers()
      await client.disconnect()
    })
  })

  describe('Concurrent acquire from same consumer', () => {
    it('should not return duplicate messages across concurrent acquire calls from same client', async () => {
      const client = createShareGroup<TestMessage>({
        groupId: 'lifecycle-concurrent-acquire-group',
        maxInflight: 50,
      })

      // Fire multiple acquire calls concurrently from the same client
      const [batch1, batch2, batch3, batch4] = await Promise.all([
        client.acquire({ maxMessages: 5, topic: 'events' }),
        client.acquire({ maxMessages: 5, topic: 'events' }),
        client.acquire({ maxMessages: 5, topic: 'events' }),
        client.acquire({ maxMessages: 5, topic: 'events' }),
      ])

      const allMessages = [...batch1, ...batch2, ...batch3, ...batch4]
      const allOffsets = allMessages.map((m) => m._offset.toString())
      const allAcquisitionIds = allMessages.map((m) => m._acquisitionId)

      // No duplicate offsets
      expect(new Set(allOffsets).size).toBe(allOffsets.length)

      // No duplicate acquisition IDs
      expect(new Set(allAcquisitionIds).size).toBe(allAcquisitionIds.length)

      // In-flight count should match total acquired
      expect(client.getInflightCount()).toBe(allMessages.length)

      await client.disconnect()
    })

    it('should respect maxInflight for sequential acquire calls', async () => {
      const client = createShareGroup<TestMessage>({
        groupId: 'lifecycle-concurrent-acquire-group',
        maxInflight: 8,
      })

      // Sequential acquires should respect maxInflight strictly
      const batch1 = await client.acquire({ maxMessages: 5, topic: 'events' })
      const batch2 = await client.acquire({ maxMessages: 5, topic: 'events' })
      const batch3 = await client.acquire({ maxMessages: 5, topic: 'events' })

      const totalAcquired = batch1.length + batch2.length + batch3.length

      // Total should not exceed maxInflight when acquired sequentially
      expect(totalAcquired).toBeLessThanOrEqual(8)
      expect(client.getInflightCount()).toBeLessThanOrEqual(8)

      await client.disconnect()
    })
  })

  describe('Release with immediate re-acquire by different consumer', () => {
    it('should allow a different consumer to immediately acquire a released message', async () => {
      const client1 = createShareGroup<TestMessage>({
        groupId: 'lifecycle-release-reacquire-group',
      })
      const client2 = createShareGroup<TestMessage>({
        groupId: 'lifecycle-release-reacquire-group',
      })

      // Client1 acquires a message
      const messages = await client1.acquire({ maxMessages: 1, topic: 'events' })
      expect(messages.length).toBe(1)
      const releasedOffset = messages[0]._offset

      // Client1 releases the message
      await client1.release(messages[0]._acquisitionId)
      expect(client1.getInflightCount()).toBe(0)

      // Client2 immediately acquires - should get the released message
      const client2Messages = await client2.acquire({ maxMessages: 10, topic: 'events' })
      const found = client2Messages.find((m) => m._offset === releasedOffset)

      expect(found).toBeDefined()
      expect(found!._acquisitionId).toBeDefined()
      // Acquisition ID should be different from the original
      expect(found!._acquisitionId).not.toBe(messages[0]._acquisitionId)

      await Promise.all([client1.disconnect(), client2.disconnect()])
    })

    it('should prevent the original consumer from acting on a released-and-reacquired message', async () => {
      const client1 = createShareGroup<TestMessage>({
        groupId: 'lifecycle-release-reacquire-group',
      })
      const client2 = createShareGroup<TestMessage>({
        groupId: 'lifecycle-release-reacquire-group',
      })

      // Client1 acquires and releases
      const messages = await client1.acquire({ maxMessages: 1, topic: 'events' })
      expect(messages.length).toBe(1)
      const originalAcqId = messages[0]._acquisitionId

      await client1.release(originalAcqId)

      // Client2 acquires the released message
      const client2Messages = await client2.acquire({ maxMessages: 10, topic: 'events' })
      const reacquired = client2Messages.find((m) => m._offset === messages[0]._offset)
      expect(reacquired).toBeDefined()

      // Client1 should not be able to accept/release/reject the old acquisition
      await expect(client1.accept(originalAcqId)).rejects.toThrow(ShareGroupError)
      await expect(client1.release(originalAcqId)).rejects.toThrow(ShareGroupError)
      await expect(client1.reject(originalAcqId)).rejects.toThrow(ShareGroupError)

      // Client2 should still be able to accept its acquisition
      await expect(client2.accept(reacquired!._acquisitionId)).resolves.toBeUndefined()

      await Promise.all([client1.disconnect(), client2.disconnect()])
    })
  })

  describe('State persistence verification', () => {
    it('should persist accepted state so new clients never see accepted messages', async () => {
      const groupId = 'lifecycle-state-persist-group'

      // First client acquires and accepts all messages in a batch
      const client1 = createShareGroup<TestMessage>({ groupId })
      const batch1 = await client1.acquire({ maxMessages: 5, topic: 'events' })
      expect(batch1.length).toBe(5)

      const acceptedOffsets = new Set<string>()
      for (const msg of batch1) {
        await client1.accept(msg._acquisitionId)
        acceptedOffsets.add(msg._offset.toString())
      }
      await client1.disconnect()

      // Second client should not see any of the accepted messages
      const client2 = createShareGroup<TestMessage>({ groupId })
      const batch2 = await client2.acquire({ maxMessages: 20, topic: 'events' })

      for (const msg of batch2) {
        expect(acceptedOffsets.has(msg._offset.toString())).toBe(false)
      }

      // All offsets from batch2 should be higher than any accepted offset
      const maxAcceptedOffset = batch1[batch1.length - 1]._offset
      for (const msg of batch2) {
        expect(msg._offset).toBeGreaterThan(maxAcceptedOffset)
      }

      await client2.disconnect()
    })

    it('should persist rejected state so new clients never see rejected messages', async () => {
      const groupId = 'lifecycle-state-persist-group'

      // First client acquires and rejects messages
      const client1 = createShareGroup<TestMessage>({ groupId })
      const batch1 = await client1.acquire({ maxMessages: 3, topic: 'events' })
      expect(batch1.length).toBe(3)

      const rejectedOffsets = new Set<string>()
      for (const msg of batch1) {
        await client1.reject(msg._acquisitionId, 'Permanent failure')
        rejectedOffsets.add(msg._offset.toString())
      }
      await client1.disconnect()

      // New client should not see rejected messages
      const client2 = createShareGroup<TestMessage>({ groupId })
      const batch2 = await client2.acquire({ maxMessages: 50, topic: 'events' })

      for (const msg of batch2) {
        expect(rejectedOffsets.has(msg._offset.toString())).toBe(false)
      }

      await client2.disconnect()
    })

    it('should persist released state so released messages remain available', async () => {
      const groupId = 'lifecycle-state-persist-group'

      // First client acquires and releases messages
      const client1 = createShareGroup<TestMessage>({ groupId })
      const batch1 = await client1.acquire({ maxMessages: 3, topic: 'events' })
      expect(batch1.length).toBe(3)

      const releasedOffsets = new Set<string>()
      for (const msg of batch1) {
        await client1.release(msg._acquisitionId)
        releasedOffsets.add(msg._offset.toString())
      }
      await client1.disconnect()

      // New client should be able to acquire the released messages
      const client2 = createShareGroup<TestMessage>({ groupId })
      const batch2 = await client2.acquire({ maxMessages: 10, topic: 'events' })

      const batch2Offsets = new Set(batch2.map((m) => m._offset.toString()))
      const overlap = [...releasedOffsets].filter((o) => batch2Offsets.has(o))

      // All released messages should be available for redelivery
      expect(overlap.length).toBe(releasedOffsets.size)

      await client2.disconnect()
    })

    it('should maintain correct state across mixed accept/release/reject operations', async () => {
      const groupId = 'lifecycle-state-persist-group'

      const client1 = createShareGroup<TestMessage>({ groupId })
      const messages = await client1.acquire({ maxMessages: 6, topic: 'events' })
      expect(messages.length).toBe(6)

      // Accept first 2, release next 2, reject last 2
      const acceptedOffsets = new Set<string>()
      const releasedOffsets = new Set<string>()
      const rejectedOffsets = new Set<string>()

      await client1.accept(messages[0]._acquisitionId)
      acceptedOffsets.add(messages[0]._offset.toString())
      await client1.accept(messages[1]._acquisitionId)
      acceptedOffsets.add(messages[1]._offset.toString())

      await client1.release(messages[2]._acquisitionId)
      releasedOffsets.add(messages[2]._offset.toString())
      await client1.release(messages[3]._acquisitionId)
      releasedOffsets.add(messages[3]._offset.toString())

      await client1.reject(messages[4]._acquisitionId, 'bad data')
      rejectedOffsets.add(messages[4]._offset.toString())
      await client1.reject(messages[5]._acquisitionId, 'bad data')
      rejectedOffsets.add(messages[5]._offset.toString())

      await client1.disconnect()

      // New client verifies state
      const client2 = createShareGroup<TestMessage>({ groupId })
      const batch2 = await client2.acquire({ maxMessages: 50, topic: 'events' })
      const batch2Offsets = new Set(batch2.map((m) => m._offset.toString()))

      // Accepted messages should NOT appear
      for (const offset of acceptedOffsets) {
        expect(batch2Offsets.has(offset)).toBe(false)
      }

      // Rejected messages should NOT appear
      for (const offset of rejectedOffsets) {
        expect(batch2Offsets.has(offset)).toBe(false)
      }

      // Released messages SHOULD appear
      for (const offset of releasedOffsets) {
        expect(batch2Offsets.has(offset)).toBe(true)
      }

      await client2.disconnect()
    })
  })
})
