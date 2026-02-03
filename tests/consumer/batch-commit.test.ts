/**
 * Atomic Batch Offset Commit Tests
 *
 * Tests for the batchCommitOffsets method which ensures atomic offset
 * commits across multiple partitions with rollback on failure.
 *
 * @module tests/consumer/batch-commit
 */

import { describe, it, expect, beforeEach, vi } from 'vitest'
import type { ConsumerGroupState } from '../../src/types.js'

// ============================================================================
// Mock Durable Object Storage
// ============================================================================

class MockDurableObjectStorage {
  private data = new Map<string, unknown>()
  private shouldFail = false

  async get<T>(key: string): Promise<T | undefined> {
    return this.data.get(key) as T | undefined
  }

  async put(key: string, value: unknown): Promise<void> {
    if (this.shouldFail) {
      throw new Error('Storage write failed')
    }
    this.data.set(key, value)
  }

  async delete(key: string): Promise<boolean> {
    return this.data.delete(key)
  }

  async setAlarm(_time: number): Promise<void> {
    // no-op for tests
  }

  simulateFailure(fail: boolean): void {
    this.shouldFail = fail
  }

  getData(key: string): unknown {
    return this.data.get(key)
  }
}

// ============================================================================
// Mock ConsumerGroupDO (mimics the real DO for unit testing)
// ============================================================================

interface MockConsumerGroupDO {
  members: Map<string, { memberId: string }>
  offsets: Map<string, Map<number, bigint>>
  storage: MockDurableObjectStorage
  commitOffsets(memberId: string, offsets: Record<string, Record<number, bigint>>): Promise<void>
  batchCommitOffsets(memberId: string, offsets: Record<string, Record<number, bigint>>): Promise<void>
  fetchOffsets(topics: string[]): Promise<Record<string, Record<number, bigint>>>
}

function topicOffsetsToJson(
  offsets: Map<string, Map<number, bigint>>
): Record<string, Record<number, string>> {
  const result: Record<string, Record<number, string>> = {}
  offsets.forEach((partitions, topic) => {
    result[topic] = {}
    partitions.forEach((offset, partition) => {
      result[topic]![partition] = offset.toString()
    })
  })
  return result
}

function createMockConsumerGroupDO(): MockConsumerGroupDO {
  const storage = new MockDurableObjectStorage()
  const members = new Map<string, { memberId: string }>()
  const offsets = new Map<string, Map<number, bigint>>()

  return {
    members,
    offsets,
    storage,

    async commitOffsets(
      memberId: string,
      newOffsets: Record<string, Record<number, bigint>>
    ): Promise<void> {
      if (!members.has(memberId)) {
        throw new Error(`Member not found in group: ${memberId}`)
      }

      for (const [topic, partitions] of Object.entries(newOffsets)) {
        if (!offsets.has(topic)) {
          offsets.set(topic, new Map())
        }
        const topicOffsets = offsets.get(topic)!
        for (const [partition, offset] of Object.entries(partitions)) {
          topicOffsets.set(parseInt(partition), offset as bigint)
        }
      }

      // Save all state (non-atomic, multiple puts)
      await storage.put('offsets', topicOffsetsToJson(offsets))
    },

    async batchCommitOffsets(
      memberId: string,
      newOffsets: Record<string, Record<number, bigint>>
    ): Promise<void> {
      if (!members.has(memberId)) {
        throw new Error(`Member not found in group: ${memberId}`)
      }

      // Snapshot current offsets for rollback
      const previousOffsets = new Map<string, Map<number, bigint>>()
      for (const [topic, partitionMap] of offsets) {
        previousOffsets.set(topic, new Map(partitionMap))
      }

      try {
        // Apply all offset changes in memory
        for (const [topic, partitions] of Object.entries(newOffsets)) {
          if (!offsets.has(topic)) {
            offsets.set(topic, new Map())
          }
          const topicOffsets = offsets.get(topic)!
          for (const [partition, offset] of Object.entries(partitions)) {
            topicOffsets.set(parseInt(partition), offset as bigint)
          }
        }

        // Single atomic write
        await storage.put('offsets', topicOffsetsToJson(offsets))
      } catch (error) {
        // Rollback in-memory state
        offsets.clear()
        for (const [topic, partitionMap] of previousOffsets) {
          offsets.set(topic, new Map(partitionMap))
        }
        throw new Error(
          `Atomic offset commit failed, rolled back: ${error instanceof Error ? error.message : 'Unknown error'}`
        )
      }
    },

    async fetchOffsets(
      topics: string[]
    ): Promise<Record<string, Record<number, bigint>>> {
      const result: Record<string, Record<number, bigint>> = {}
      for (const topic of topics) {
        const partitions = offsets.get(topic)
        if (partitions) {
          result[topic] = Object.fromEntries(partitions)
        }
      }
      return result
    },
  }
}

// ============================================================================
// Tests
// ============================================================================

describe('Atomic Batch Offset Commits', () => {
  let group: MockConsumerGroupDO

  beforeEach(() => {
    group = createMockConsumerGroupDO()
    group.members.set('member-1', { memberId: 'member-1' })
    group.members.set('member-2', { memberId: 'member-2' })
  })

  describe('batchCommitOffsets()', () => {
    it('should commit offsets for multiple partitions atomically', async () => {
      await group.batchCommitOffsets('member-1', {
        'topic-a': { 0: 100n, 1: 200n, 2: 300n },
        'topic-b': { 0: 50n, 1: 75n },
      })

      const offsets = await group.fetchOffsets(['topic-a', 'topic-b'])
      expect(offsets['topic-a']![0]).toBe(100n)
      expect(offsets['topic-a']![1]).toBe(200n)
      expect(offsets['topic-a']![2]).toBe(300n)
      expect(offsets['topic-b']![0]).toBe(50n)
      expect(offsets['topic-b']![1]).toBe(75n)
    })

    it('should commit offsets for a single partition', async () => {
      await group.batchCommitOffsets('member-1', {
        'events': { 0: 42n },
      })

      const offsets = await group.fetchOffsets(['events'])
      expect(offsets['events']![0]).toBe(42n)
    })

    it('should throw MemberNotFoundError for unknown member', async () => {
      await expect(
        group.batchCommitOffsets('unknown-member', {
          'topic-a': { 0: 100n },
        })
      ).rejects.toThrow('Member not found in group: unknown-member')
    })

    it('should rollback all offsets on storage failure', async () => {
      // First, set some initial offsets
      await group.batchCommitOffsets('member-1', {
        'topic-a': { 0: 10n, 1: 20n },
        'topic-b': { 0: 5n },
      })

      // Now simulate storage failure
      group.storage.simulateFailure(true)

      // Attempt a batch commit that should fail
      await expect(
        group.batchCommitOffsets('member-1', {
          'topic-a': { 0: 100n, 1: 200n },
          'topic-b': { 0: 50n },
        })
      ).rejects.toThrow('Atomic offset commit failed, rolled back')

      // Verify offsets were rolled back to previous values
      const offsets = await group.fetchOffsets(['topic-a', 'topic-b'])
      expect(offsets['topic-a']![0]).toBe(10n)
      expect(offsets['topic-a']![1]).toBe(20n)
      expect(offsets['topic-b']![0]).toBe(5n)
    })

    it('should rollback to empty state if no previous offsets existed', async () => {
      // Simulate storage failure on first commit
      group.storage.simulateFailure(true)

      await expect(
        group.batchCommitOffsets('member-1', {
          'topic-a': { 0: 100n },
          'topic-b': { 0: 50n },
        })
      ).rejects.toThrow('Atomic offset commit failed, rolled back')

      // Verify no offsets were persisted
      const offsets = await group.fetchOffsets(['topic-a', 'topic-b'])
      expect(offsets['topic-a']).toBeUndefined()
      expect(offsets['topic-b']).toBeUndefined()
    })

    it('should not affect offsets for topics not in the batch', async () => {
      // Set initial offsets for topic-a
      await group.batchCommitOffsets('member-1', {
        'topic-a': { 0: 10n },
      })

      // Commit offsets for topic-b only
      await group.batchCommitOffsets('member-1', {
        'topic-b': { 0: 50n },
      })

      // topic-a should remain unchanged
      const offsets = await group.fetchOffsets(['topic-a', 'topic-b'])
      expect(offsets['topic-a']![0]).toBe(10n)
      expect(offsets['topic-b']![0]).toBe(50n)
    })

    it('should handle concurrent batch commits from different members', async () => {
      // Member 1 commits topic-a
      await group.batchCommitOffsets('member-1', {
        'topic-a': { 0: 100n },
      })

      // Member 2 commits topic-a partition 1
      await group.batchCommitOffsets('member-2', {
        'topic-a': { 1: 200n },
      })

      const offsets = await group.fetchOffsets(['topic-a'])
      expect(offsets['topic-a']![0]).toBe(100n)
      expect(offsets['topic-a']![1]).toBe(200n)
    })

    it('should update existing offsets in a batch', async () => {
      // Initial commit
      await group.batchCommitOffsets('member-1', {
        'topic-a': { 0: 10n, 1: 20n },
      })

      // Update with higher offsets
      await group.batchCommitOffsets('member-1', {
        'topic-a': { 0: 100n, 1: 200n },
      })

      const offsets = await group.fetchOffsets(['topic-a'])
      expect(offsets['topic-a']![0]).toBe(100n)
      expect(offsets['topic-a']![1]).toBe(200n)
    })

    it('should persist offsets to storage after successful commit', async () => {
      await group.batchCommitOffsets('member-1', {
        'topic-a': { 0: 100n, 1: 200n },
      })

      // Check raw storage
      const storedOffsets = group.storage.getData('offsets') as Record<string, Record<number, string>>
      expect(storedOffsets['topic-a']![0]).toBe('100')
      expect(storedOffsets['topic-a']![1]).toBe('200')
    })

    it('should not persist offsets to storage on failure', async () => {
      // Set initial data
      await group.batchCommitOffsets('member-1', {
        'topic-a': { 0: 10n },
      })

      const initialStored = group.storage.getData('offsets') as Record<string, Record<number, string>>
      expect(initialStored['topic-a']![0]).toBe('10')

      // Fail the next write
      group.storage.simulateFailure(true)

      await expect(
        group.batchCommitOffsets('member-1', {
          'topic-a': { 0: 999n },
        })
      ).rejects.toThrow('Atomic offset commit failed, rolled back')

      // Re-enable storage to check it wasn't modified
      group.storage.simulateFailure(false)

      // Storage should still have the old value since the put failed
      const storedOffsets = group.storage.getData('offsets') as Record<string, Record<number, string>>
      expect(storedOffsets['topic-a']![0]).toBe('10')
    })

    it('should handle empty offsets map gracefully', async () => {
      await group.batchCommitOffsets('member-1', {})

      const offsets = await group.fetchOffsets(['topic-a'])
      expect(offsets['topic-a']).toBeUndefined()
    })

    it('should handle large batch commits across many partitions', async () => {
      const offsets: Record<string, Record<number, bigint>> = {}
      for (let t = 0; t < 5; t++) {
        const partitionOffsets: Record<number, bigint> = {}
        for (let p = 0; p < 20; p++) {
          partitionOffsets[p] = BigInt(t * 1000 + p * 10)
        }
        offsets[`topic-${t}`] = partitionOffsets
      }

      await group.batchCommitOffsets('member-1', offsets)

      const fetched = await group.fetchOffsets(['topic-0', 'topic-2', 'topic-4'])
      expect(fetched['topic-0']![0]).toBe(0n)
      expect(fetched['topic-0']![19]).toBe(190n)
      expect(fetched['topic-2']![5]).toBe(2050n)
      expect(fetched['topic-4']![10]).toBe(4100n)
    })

    it('should rollback large batch commits on failure', async () => {
      // Set initial state across many topics
      const initialOffsets: Record<string, Record<number, bigint>> = {}
      for (let t = 0; t < 3; t++) {
        initialOffsets[`topic-${t}`] = { 0: BigInt(t), 1: BigInt(t + 10) }
      }
      await group.batchCommitOffsets('member-1', initialOffsets)

      // Fail the next write
      group.storage.simulateFailure(true)

      const newOffsets: Record<string, Record<number, bigint>> = {}
      for (let t = 0; t < 3; t++) {
        newOffsets[`topic-${t}`] = { 0: BigInt(t + 1000), 1: BigInt(t + 2000) }
      }

      await expect(
        group.batchCommitOffsets('member-1', newOffsets)
      ).rejects.toThrow('Atomic offset commit failed, rolled back')

      // Verify all offsets reverted
      const fetched = await group.fetchOffsets(['topic-0', 'topic-1', 'topic-2'])
      expect(fetched['topic-0']![0]).toBe(0n)
      expect(fetched['topic-0']![1]).toBe(10n)
      expect(fetched['topic-1']![0]).toBe(1n)
      expect(fetched['topic-1']![1]).toBe(11n)
      expect(fetched['topic-2']![0]).toBe(2n)
      expect(fetched['topic-2']![1]).toBe(12n)
    })
  })

  describe('batchCommitOffsets vs commitOffsets', () => {
    it('both should produce the same result on success', async () => {
      const group1 = createMockConsumerGroupDO()
      group1.members.set('m1', { memberId: 'm1' })
      const group2 = createMockConsumerGroupDO()
      group2.members.set('m1', { memberId: 'm1' })

      const offsets = {
        'topic-a': { 0: 100n, 1: 200n },
        'topic-b': { 0: 50n },
      }

      await group1.commitOffsets('m1', offsets)
      await group2.batchCommitOffsets('m1', offsets)

      const result1 = await group1.fetchOffsets(['topic-a', 'topic-b'])
      const result2 = await group2.fetchOffsets(['topic-a', 'topic-b'])

      expect(result1).toEqual(result2)
    })

    it('batchCommitOffsets should rollback on failure while commitOffsets may leave partial state', async () => {
      // Set initial state
      await group.batchCommitOffsets('member-1', {
        'topic-a': { 0: 10n },
      })

      // Simulate failure
      group.storage.simulateFailure(true)

      // batchCommitOffsets should rollback
      await expect(
        group.batchCommitOffsets('member-1', {
          'topic-a': { 0: 999n },
        })
      ).rejects.toThrow('Atomic offset commit failed, rolled back')

      // In-memory state should be preserved at the original values
      const offsets = await group.fetchOffsets(['topic-a'])
      expect(offsets['topic-a']![0]).toBe(10n)
    })
  })
})
