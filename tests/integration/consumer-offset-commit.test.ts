/**
 * Integration tests for Consumer Offset Commit Edge Cases
 *
 * Tests edge cases in offset commit behavior including:
 * - Offset commit after rebalance (stale generation)
 * - Commit for unassigned partition (should succeed - Kafka semantics)
 * - Multiple partition commit atomicity
 * - Offset rollback on partial commit failure
 * - Offset persistence across member rejoin
 * - Concurrent commits from different members
 */

import { describe, it, expect } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'

// Helper to get a consumer group DO stub
function getConsumerGroupStub(groupName: string) {
  const id = env.CONSUMER_GROUP.idFromName(groupName)
  return env.CONSUMER_GROUP.get(id)
}

// Helper to join a group
async function joinGroup(
  stub: DurableObjectStub,
  groupId: string,
  memberId: string,
  topics: string[]
) {
  const response = await stub.fetch(
    new Request('http://consumer-group/join', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId, memberId, topics }),
    })
  )
  return response.json() as Promise<{
    generation: number
    memberId: string
    leaderId: string
    members: string[]
  }>
}

// Helper to leave a group
async function leaveGroup(stub: DurableObjectStub, memberId: string) {
  const response = await stub.fetch(
    new Request('http://consumer-group/leave', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId }),
    })
  )
  return response.json() as Promise<{ success: boolean }>
}

// Helper to commit offsets (returns raw response for status checking)
async function commitOffsetsRaw(
  stub: DurableObjectStub,
  memberId: string,
  offsets: Record<string, Record<number, string>>
) {
  return stub.fetch(
    new Request('http://consumer-group/commit', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId, offsets }),
    })
  )
}

// Helper to commit offsets
async function commitOffsets(
  stub: DurableObjectStub,
  memberId: string,
  offsets: Record<string, Record<number, string>>
) {
  const response = await commitOffsetsRaw(stub, memberId, offsets)
  return {
    ok: response.ok,
    status: response.status,
    body: (await response.json()) as { success?: boolean; error?: string },
  }
}

// Helper to fetch offsets
async function fetchOffsets(
  stub: DurableObjectStub,
  topics: string[]
) {
  const response = await stub.fetch(
    new Request(`http://consumer-group/offsets?topics=${topics.join(',')}`)
  )
  return {
    ok: response.ok,
    body: (await response.json()) as Record<string, Record<string, string>>,
  }
}

// Helper to set partition count for a topic
async function setTopicPartitionCount(
  stub: DurableObjectStub,
  topic: string,
  partitionCount: number
) {
  const response = await stub.fetch(
    new Request('http://consumer-group/set-partition-count', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ topic, partitionCount }),
    })
  )
  return response.json() as Promise<{ success: boolean }>
}

// Helper to send heartbeat
async function heartbeat(stub: DurableObjectStub, memberId: string) {
  const response = await stub.fetch(
    new Request('http://consumer-group/heartbeat', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId }),
    })
  )
  if (!response.ok) {
    const error = (await response.json()) as { error: string }
    throw new Error(error.error)
  }
  return response.json() as Promise<{ generation: number }>
}

describe('Consumer Offset Commit Edge Cases', () => {
  describe('Offset Commit After Rebalance', () => {
    it('should allow offset commit from member that survived rebalance', async () => {
      const groupName = `offset-rebal-survive-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // member-1 commits offsets before rebalance
      const preRebalCommit = await commitOffsets(group, 'member-1', {
        [topic]: { 0: '50', 1: '75' },
      })
      expect(preRebalCommit.ok).toBe(true)

      // member-2 leaves, triggering rebalance
      await leaveGroup(group, 'member-2')

      // member-1 should still be able to commit after rebalance
      const postRebalCommit = await commitOffsets(group, 'member-1', {
        [topic]: { 0: '100', 1: '150' },
      })
      expect(postRebalCommit.ok).toBe(true)

      // Verify offsets were persisted
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.ok).toBe(true)
      expect(offsets.body[topic]!['0']).toBe('100')
      expect(offsets.body[topic]!['1']).toBe('150')
    })

    it('should reject offset commit from member that left during rebalance', async () => {
      const groupName = `offset-rebal-left-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // member-2 leaves
      await leaveGroup(group, 'member-2')

      // member-2 tries to commit after leaving - should fail
      const result = await commitOffsets(group, 'member-2', {
        [topic]: { 2: '100' },
      })
      expect(result.ok).toBe(false)
    })

    it('should preserve committed offsets across rebalances', async () => {
      const groupName = `offset-rebal-preserve-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // member-1 joins and commits
      await joinGroup(group, groupName, 'member-1', [topic])
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '100', 1: '200', 2: '300', 3: '400' },
      })

      // member-2 joins, triggering rebalance
      await joinGroup(group, groupName, 'member-2', [topic])

      // Offsets from before rebalance should still be there
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.ok).toBe(true)
      expect(offsets.body[topic]!['0']).toBe('100')
      expect(offsets.body[topic]!['1']).toBe('200')
      expect(offsets.body[topic]!['2']).toBe('300')
      expect(offsets.body[topic]!['3']).toBe('400')
    })

    it('should allow new member to commit offsets for partitions gained after rebalance', async () => {
      const groupName = `offset-rebal-new-member-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // member-1 joins alone and commits all partitions
      await joinGroup(group, groupName, 'member-1', [topic])
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '10', 1: '20', 2: '30', 3: '40' },
      })

      // member-2 joins, gets some partitions via rebalance
      await joinGroup(group, groupName, 'member-2', [topic])

      // member-2 should be able to commit offsets
      const result = await commitOffsets(group, 'member-2', {
        [topic]: { 2: '50', 3: '60' },
      })
      expect(result.ok).toBe(true)

      // Verify updated offsets
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.ok).toBe(true)
      expect(offsets.body[topic]!['2']).toBe('50')
      expect(offsets.body[topic]!['3']).toBe('60')
    })
  })

  describe('Commit for Unassigned Partition', () => {
    it('should reject commit from a non-member', async () => {
      const groupName = `offset-unassigned-nonmember-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Non-member tries to commit
      const result = await commitOffsets(group, 'ghost-member', {
        [topic]: { 0: '100' },
      })
      expect(result.ok).toBe(false)
    })

    it('should handle commit for partition that does not exist yet', async () => {
      const groupName = `offset-unassigned-nopart-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up 2 partitions
      await setTopicPartitionCount(group, topic, 2)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Commit for partition 5 which is beyond partition count
      // The DO stores offsets without validating partition bounds
      const result = await commitOffsets(group, 'member-1', {
        [topic]: { 5: '100' },
      })

      // Should succeed since commitOffsets only checks membership
      expect(result.ok).toBe(true)

      // Offset should be stored
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.body[topic]!['5']).toBe('100')
    })

    it('should handle commit for topic not subscribed to', async () => {
      const groupName = `offset-unassigned-topic-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const otherTopic = `other-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Member joins for topic only
      await joinGroup(group, groupName, 'member-1', [topic])

      // Commit for a different topic (not subscribed)
      // commitOffsets only validates membership, not topic subscription
      const result = await commitOffsets(group, 'member-1', {
        [otherTopic]: { 0: '100' },
      })

      expect(result.ok).toBe(true)

      // Verify offset is stored
      const offsets = await fetchOffsets(group, [otherTopic])
      expect(offsets.body[otherTopic]!['0']).toBe('100')
    })
  })

  describe('Multiple Partition Commit Atomicity', () => {
    it('should commit offsets for multiple partitions in a single call', async () => {
      const groupName = `offset-multi-part-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Commit multiple partition offsets at once
      const result = await commitOffsets(group, 'member-1', {
        [topic]: { 0: '100', 1: '200', 2: '300', 3: '400' },
      })
      expect(result.ok).toBe(true)

      // All offsets should be committed
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.body[topic]!['0']).toBe('100')
      expect(offsets.body[topic]!['1']).toBe('200')
      expect(offsets.body[topic]!['2']).toBe('300')
      expect(offsets.body[topic]!['3']).toBe('400')
    })

    it('should commit offsets for multiple topics in a single call', async () => {
      const groupName = `offset-multi-topic-${uniqueTestId()}`
      const topic1 = `topic1-${uniqueTestId()}`
      const topic2 = `topic2-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic1, 2)
      await setTopicPartitionCount(group, topic2, 2)
      await joinGroup(group, groupName, 'member-1', [topic1, topic2])

      // Commit offsets for both topics at once
      const result = await commitOffsets(group, 'member-1', {
        [topic1]: { 0: '50', 1: '60' },
        [topic2]: { 0: '70', 1: '80' },
      })
      expect(result.ok).toBe(true)

      // All offsets should be committed
      const offsets = await fetchOffsets(group, [topic1, topic2])
      expect(offsets.body[topic1]!['0']).toBe('50')
      expect(offsets.body[topic1]!['1']).toBe('60')
      expect(offsets.body[topic2]!['0']).toBe('70')
      expect(offsets.body[topic2]!['1']).toBe('80')
    })

    it('should allow overwriting previously committed offsets', async () => {
      const groupName = `offset-overwrite-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 2)
      await joinGroup(group, groupName, 'member-1', [topic])

      // First commit
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '100', 1: '200' },
      })

      // Second commit with higher offsets
      const result = await commitOffsets(group, 'member-1', {
        [topic]: { 0: '500', 1: '600' },
      })
      expect(result.ok).toBe(true)

      // Should have the latest offsets
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.body[topic]!['0']).toBe('500')
      expect(offsets.body[topic]!['1']).toBe('600')
    })

    it('should allow committing lower offsets (offset rollback)', async () => {
      const groupName = `offset-rollback-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 2)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Commit high offsets
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '1000', 1: '2000' },
      })

      // Commit lower offsets (rollback scenario, e.g., seek-to-beginning)
      const result = await commitOffsets(group, 'member-1', {
        [topic]: { 0: '0', 1: '0' },
      })
      expect(result.ok).toBe(true)

      // Should have the rolled-back offsets
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.body[topic]!['0']).toBe('0')
      expect(offsets.body[topic]!['1']).toBe('0')
    })
  })

  describe('Offset Rollback on Partial Commit Failure', () => {
    it('should handle partial offset update when member leaves mid-commit', async () => {
      const groupName = `offset-partial-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // member-1 commits offsets
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '50', 1: '75' },
      })

      // member-1 leaves
      await leaveGroup(group, 'member-1')

      // member-1 tries to commit again after leaving - should fail
      const result = await commitOffsets(group, 'member-1', {
        [topic]: { 0: '100', 1: '150' },
      })
      expect(result.ok).toBe(false)

      // Original offsets should still be intact
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.body[topic]!['0']).toBe('50')
      expect(offsets.body[topic]!['1']).toBe('75')
    })

    it('should not corrupt state when concurrent commits happen from different members', async () => {
      const groupName = `offset-concurrent-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // Both members commit offsets for different partitions concurrently
      const [result1, result2] = await Promise.all([
        commitOffsets(group, 'member-1', {
          [topic]: { 0: '100', 1: '200' },
        }),
        commitOffsets(group, 'member-2', {
          [topic]: { 2: '300', 3: '400' },
        }),
      ])

      expect(result1.ok).toBe(true)
      expect(result2.ok).toBe(true)

      // All offsets should be present
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.body[topic]!['0']).toBe('100')
      expect(offsets.body[topic]!['1']).toBe('200')
      expect(offsets.body[topic]!['2']).toBe('300')
      expect(offsets.body[topic]!['3']).toBe('400')
    })

    it('should handle concurrent commits to the same partition from different members', async () => {
      const groupName = `offset-race-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 2)

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // Both commit to partition 0 concurrently (last write wins)
      const [result1, result2] = await Promise.all([
        commitOffsets(group, 'member-1', {
          [topic]: { 0: '100' },
        }),
        commitOffsets(group, 'member-2', {
          [topic]: { 0: '200' },
        }),
      ])

      expect(result1.ok).toBe(true)
      expect(result2.ok).toBe(true)

      // One of the two values should be stored (last write wins in DO)
      const offsets = await fetchOffsets(group, [topic])
      const storedOffset = offsets.body[topic]!['0']
      expect(['100', '200']).toContain(storedOffset)
    })
  })

  describe('Offset Persistence Across Rejoin', () => {
    it('should retain committed offsets when member rejoins', async () => {
      const groupName = `offset-rejoin-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 2)

      // member-1 joins and commits
      await joinGroup(group, groupName, 'member-1', [topic])
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '500', 1: '600' },
      })

      // member-1 leaves
      await leaveGroup(group, 'member-1')

      // member-1 rejoins
      await joinGroup(group, groupName, 'member-1', [topic])

      // Offsets should be retained (they belong to the group, not the member)
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.body[topic]!['0']).toBe('500')
      expect(offsets.body[topic]!['1']).toBe('600')
    })

    it('should retain committed offsets when all members leave and a new one joins', async () => {
      const groupName = `offset-empty-rejoin-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 2)

      // member-1 joins and commits
      await joinGroup(group, groupName, 'member-1', [topic])
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '1000', 1: '2000' },
      })

      // member-1 leaves (group is now empty)
      await leaveGroup(group, 'member-1')

      // New member joins the same group
      await joinGroup(group, groupName, 'member-2', [topic])

      // Offsets should still be there (group offsets persist)
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.body[topic]!['0']).toBe('1000')
      expect(offsets.body[topic]!['1']).toBe('2000')
    })
  })

  describe('Empty and Edge Cases', () => {
    it('should handle fetching offsets for topics with no commits', async () => {
      const groupName = `offset-no-commits-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])

      // Fetch offsets for topic with no commits
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.ok).toBe(true)
      // Topic should not appear or be empty
      expect(offsets.body[topic]).toBeUndefined()
    })

    it('should handle fetching offsets for non-existent topics', async () => {
      const groupName = `offset-no-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', ['some-topic'])

      // Fetch offsets for a topic that was never committed to
      const offsets = await fetchOffsets(group, ['nonexistent-topic'])
      expect(offsets.ok).toBe(true)
      expect(offsets.body['nonexistent-topic']).toBeUndefined()
    })

    it('should handle commit with empty offsets map', async () => {
      const groupName = `offset-empty-commit-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])

      // Commit with no offsets (empty map)
      const result = await commitOffsets(group, 'member-1', {})
      expect(result.ok).toBe(true)
    })

    it('should handle large offset values', async () => {
      const groupName = `offset-large-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])

      // Commit a very large offset (bigint territory)
      const largeOffset = '9007199254740992' // > Number.MAX_SAFE_INTEGER
      const result = await commitOffsets(group, 'member-1', {
        [topic]: { 0: largeOffset },
      })
      expect(result.ok).toBe(true)

      const offsets = await fetchOffsets(group, [topic])
      expect(offsets.body[topic]!['0']).toBe(largeOffset)
    })
  })
})
