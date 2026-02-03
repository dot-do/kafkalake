/**
 * Consumer Groups Integration Tests
 *
 * Tests for Consumer Group functionality using real ConsumerGroupDO via miniflare.
 * Tests cover:
 * - Consumer group creation and join
 * - Partition assignment to consumers
 * - Offset tracking per consumer group
 * - Rebalancing on consumer join/leave
 * - Heartbeat and session timeout
 * - Consumer lag calculation
 * - Commit offsets (auto and manual)
 * - Consumer group metadata storage
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'
import {
  getConsumerGroupStub,
  getPartitionStub,
  produceViaHttp,
} from '../lib/do-helpers.js'

// ============================================================================
// HTTP Helper Functions for ConsumerGroupDO
// ============================================================================

/**
 * Join a consumer group
 */
async function joinGroup(
  stub: DurableObjectStub,
  groupId: string,
  memberId: string,
  topics: string[],
  clientId?: string
): Promise<{
  generation: number
  memberId: string
  leaderId: string
  members: string[]
}> {
  const response = await stub.fetch(
    new Request('http://consumer-group/join', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId, memberId, clientId, topics }),
    })
  )
  if (!response.ok) {
    const error = (await response.json()) as { error: string }
    throw new Error(error.error)
  }
  return response.json() as Promise<{
    generation: number
    memberId: string
    leaderId: string
    members: string[]
  }>
}

/**
 * Leave a consumer group
 */
async function leaveGroup(stub: DurableObjectStub, memberId: string): Promise<{ success: boolean }> {
  const response = await stub.fetch(
    new Request('http://consumer-group/leave', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId }),
    })
  )
  if (!response.ok) {
    const error = (await response.json()) as { error: string }
    throw new Error(error.error)
  }
  return response.json() as Promise<{ success: boolean }>
}

/**
 * Send heartbeat
 */
async function heartbeat(stub: DurableObjectStub, memberId: string): Promise<{ generation: number }> {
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

/**
 * Commit offsets
 */
async function commitOffsets(
  stub: DurableObjectStub,
  memberId: string,
  offsets: Record<string, Record<number, string>>
): Promise<{ success: boolean }> {
  const response = await stub.fetch(
    new Request('http://consumer-group/commit', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId, offsets }),
    })
  )
  if (!response.ok) {
    const error = (await response.json()) as { error: string }
    throw new Error(error.error)
  }
  return response.json() as Promise<{ success: boolean }>
}

/**
 * Fetch committed offsets
 */
async function fetchOffsets(
  stub: DurableObjectStub,
  topics: string[]
): Promise<Record<string, Record<string, string>>> {
  const response = await stub.fetch(
    new Request(`http://consumer-group/offsets?topics=${topics.join(',')}`)
  )
  return response.json() as Promise<Record<string, Record<string, string>>>
}

/**
 * Get assignments for a member
 */
async function getAssignments(
  stub: DurableObjectStub,
  memberId: string
): Promise<{ assignments: Record<string, number[]> }> {
  const response = await stub.fetch(
    new Request(`http://consumer-group/assignments?memberId=${encodeURIComponent(memberId)}`)
  )
  if (!response.ok) {
    const error = (await response.json()) as { error: string }
    throw new Error(error.error)
  }
  return response.json() as Promise<{ assignments: Record<string, number[]> }>
}

/**
 * Set partition count for a topic
 */
async function setTopicPartitionCount(
  stub: DurableObjectStub,
  topic: string,
  partitionCount: number
): Promise<{ success: boolean }> {
  const response = await stub.fetch(
    new Request('http://consumer-group/set-partition-count', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ topic, partitionCount }),
    })
  )
  return response.json() as Promise<{ success: boolean }>
}

/**
 * Set heartbeat timeout
 */
async function setHeartbeatTimeout(
  stub: DurableObjectStub,
  timeout: number
): Promise<{ success: boolean }> {
  const response = await stub.fetch(
    new Request('http://consumer-group/set-heartbeat-timeout', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ timeout }),
    })
  )
  return response.json() as Promise<{ success: boolean }>
}

/**
 * Check heartbeat timeouts
 */
async function checkHeartbeatTimeouts(
  stub: DurableObjectStub
): Promise<{ removedMembers: string[]; generation: number }> {
  const response = await stub.fetch(
    new Request('http://consumer-group/check-timeouts', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
    })
  )
  return response.json() as Promise<{ removedMembers: string[]; generation: number }>
}

/**
 * Get group state
 */
async function getGroupState(stub: DurableObjectStub): Promise<{
  generation: number
  members: string[]
  assignments: Record<string, Record<string, number[]>>
} | null> {
  const response = await stub.fetch(new Request('http://consumer-group/state'))
  if (!response.ok) return null
  return response.json() as Promise<{
    generation: number
    members: string[]
    assignments: Record<string, Record<string, number[]>>
  }>
}

/**
 * Acquire messages (share group)
 */
async function acquireMessages(
  stub: DurableObjectStub,
  memberId: string,
  topic: string,
  partition: number,
  maxMessages: number
): Promise<{ messages: Array<{ _offset: number; _acquisitionId: string; _acquiredAt: number; _value: unknown }> }> {
  const response = await stub.fetch(
    new Request('http://consumer-group/acquire', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId, topic, partition, maxMessages }),
    })
  )
  return response.json() as Promise<{ messages: Array<{ _offset: number; _acquisitionId: string; _acquiredAt: number; _value: unknown }> }>
}

/**
 * Accept a message (share group)
 */
async function acceptMessage(stub: DurableObjectStub, acquisitionId: string): Promise<{ success: boolean }> {
  const response = await stub.fetch(
    new Request('http://consumer-group/accept', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ acquisitionId }),
    })
  )
  if (!response.ok) {
    const error = (await response.json()) as { error: string }
    throw new Error(error.error)
  }
  return response.json() as Promise<{ success: boolean }>
}

/**
 * Release a message (share group)
 */
async function releaseMessage(stub: DurableObjectStub, acquisitionId: string): Promise<{ success: boolean }> {
  const response = await stub.fetch(
    new Request('http://consumer-group/release', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ acquisitionId }),
    })
  )
  if (!response.ok) {
    const error = (await response.json()) as { error: string }
    throw new Error(error.error)
  }
  return response.json() as Promise<{ success: boolean }>
}

/**
 * Get share group state
 */
async function getShareGroupState(stub: DurableObjectStub): Promise<{
  inFlight: number
  trackedMessages: number
  acquisitionTimeout: number
}> {
  const response = await stub.fetch(new Request('http://consumer-group/share/state'))
  return response.json() as Promise<{
    inFlight: number
    trackedMessages: number
    acquisitionTimeout: number
  }>
}

/**
 * Set acquisition timeout
 */
async function setAcquisitionTimeout(stub: DurableObjectStub, timeout: number): Promise<{ success: boolean }> {
  const response = await stub.fetch(
    new Request('http://consumer-group/share/set-timeout', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ timeout }),
    })
  )
  return response.json() as Promise<{ success: boolean }>
}

// ============================================================================
// Consumer Group Creation and Join Tests
// ============================================================================

describe('Consumer Group Creation and Join', () => {
  describe('joinGroup()', () => {
    it('should allow first consumer to join and become leader', async () => {
      const groupName = `join-first-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const joinResult = await joinGroup(group, groupName, 'member-1', [topic], 'client-1')

      expect(joinResult.memberId).toBe('member-1')
      expect(joinResult.generation).toBe(1)
      expect(joinResult.leaderId).toBe('member-1')
      expect(joinResult.members).toContain('member-1')
    })

    it('should increment generation when new member joins', async () => {
      const groupName = `join-gen-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const join1 = await joinGroup(group, groupName, 'member-1', [topic])
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])

      expect(join2.generation).toBe(join1.generation + 1)
    })

    it('should include all member IDs in join response', async () => {
      const groupName = `join-members-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])

      expect(join2.members).toHaveLength(2)
      expect(join2.members).toContain('member-1')
      expect(join2.members).toContain('member-2')
    })

    it('should handle rejoin with same member ID', async () => {
      const groupName = `rejoin-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const firstJoin = await joinGroup(group, groupName, 'member-1', [topic], 'client-1')
      const rejoin = await joinGroup(group, groupName, 'member-1', [topic], 'client-1')

      expect(rejoin.memberId).toBe(firstJoin.memberId)
      expect(rejoin.members).toHaveLength(1)
    })
  })

  describe('leaveGroup()', () => {
    it('should remove member from group', async () => {
      const groupName = `leave-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      await leaveGroup(group, 'member-1')

      const state = await getGroupState(group)
      expect(state?.members).not.toContain('member-1')
      expect(state?.members).toContain('member-2')
    })

    it('should increment generation when member leaves', async () => {
      const groupName = `leave-gen-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])

      await leaveGroup(group, 'member-2')

      const heartbeatResult = await heartbeat(group, 'member-1')
      expect(heartbeatResult.generation).toBe(join2.generation + 1)
    })

    it('should elect new leader when leader leaves', async () => {
      const groupName = `leave-leader-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      const leader = await joinGroup(group, groupName, 'leader', [topic])
      await joinGroup(group, groupName, 'follower', [topic])

      expect(leader.leaderId).toBe('leader')

      await leaveGroup(group, 'leader')

      // Follower should still be able to get assignments
      const { assignments } = await getAssignments(group, 'follower')
      expect(assignments[topic]).toBeDefined()
    })
  })
})

// ============================================================================
// Partition Assignment Tests
// ============================================================================

describe('Partition Assignment', () => {
  describe('Range-based Assignment', () => {
    it('should assign partitions evenly across consumers', async () => {
      const groupName = `assign-even-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 6)

      await joinGroup(group, groupName, 'c1', [topic])
      await joinGroup(group, groupName, 'c2', [topic])
      await joinGroup(group, groupName, 'c3', [topic])

      const { assignments: a1 } = await getAssignments(group, 'c1')
      const { assignments: a2 } = await getAssignments(group, 'c2')
      const { assignments: a3 } = await getAssignments(group, 'c3')

      expect(a1[topic]).toHaveLength(2)
      expect(a2[topic]).toHaveLength(2)
      expect(a3[topic]).toHaveLength(2)

      const allPartitions = [...a1[topic], ...a2[topic], ...a3[topic]].sort((a, b) => a - b)
      expect(allPartitions).toEqual([0, 1, 2, 3, 4, 5])
    })

    it('should handle uneven partition distribution', async () => {
      const groupName = `assign-uneven-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 5)

      await joinGroup(group, groupName, 'c1', [topic])
      await joinGroup(group, groupName, 'c2', [topic])

      const { assignments: a1 } = await getAssignments(group, 'c1')
      const { assignments: a2 } = await getAssignments(group, 'c2')

      // One gets 3, one gets 2
      const counts = [a1[topic].length, a2[topic].length].sort()
      expect(counts).toEqual([2, 3])

      const allPartitions = [...a1[topic], ...a2[topic]].sort((a, b) => a - b)
      expect(allPartitions).toEqual([0, 1, 2, 3, 4])
    })

    it('should handle more consumers than partitions', async () => {
      const groupName = `assign-excess-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 2)

      await joinGroup(group, groupName, 'c1', [topic])
      await joinGroup(group, groupName, 'c2', [topic])
      await joinGroup(group, groupName, 'c3', [topic])
      await joinGroup(group, groupName, 'c4', [topic])

      const { assignments: a1 } = await getAssignments(group, 'c1')
      const { assignments: a2 } = await getAssignments(group, 'c2')
      const { assignments: a3 } = await getAssignments(group, 'c3')
      const { assignments: a4 } = await getAssignments(group, 'c4')

      // Collect all assigned partitions
      const allPartitions = [
        ...(a1[topic] ?? []),
        ...(a2[topic] ?? []),
        ...(a3[topic] ?? []),
        ...(a4[topic] ?? []),
      ]

      // All 2 partitions should be assigned
      expect(allPartitions.sort()).toEqual([0, 1])
    })

    it('should handle single consumer', async () => {
      const groupName = `assign-single-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      await joinGroup(group, groupName, 'solo', [topic])

      const { assignments } = await getAssignments(group, 'solo')
      expect(assignments[topic].sort()).toEqual([0, 1, 2, 3])
    })
  })
})

// ============================================================================
// Offset Tracking Tests
// ============================================================================

describe('Offset Tracking', () => {
  describe('commitOffsets()', () => {
    it('should commit offsets for multiple topic-partitions', async () => {
      const groupName = `commit-multi-${uniqueTestId()}`
      const topicA = `topic-a-${uniqueTestId()}`
      const topicB = `topic-b-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topicA, topicB])

      await commitOffsets(group, 'member-1', {
        [topicA]: { 0: '100' },
        [topicB]: { 0: '50', 1: '75' },
      })

      const committed = await fetchOffsets(group, [topicA, topicB])

      expect(committed[topicA]['0']).toBe('100')
      expect(committed[topicB]['0']).toBe('50')
      expect(committed[topicB]['1']).toBe('75')
    })

    it('should reject commit from unknown member', async () => {
      const groupName = `commit-unknown-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])

      await expect(
        commitOffsets(group, 'unknown-member', {
          [topic]: { 0: '100' },
        })
      ).rejects.toThrow()
    })

    it('should allow committing offset 0 (beginning)', async () => {
      const groupName = `commit-zero-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])

      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '0' },
      })

      const committed = await fetchOffsets(group, [topic])
      expect(committed[topic]['0']).toBe('0')
    })
  })

  describe('fetchOffsets()', () => {
    it('should fetch offsets for specified topics only', async () => {
      const groupName = `fetch-specific-${uniqueTestId()}`
      const topicA = `topic-a-${uniqueTestId()}`
      const topicB = `topic-b-${uniqueTestId()}`
      const topicC = `topic-c-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topicA, topicB, topicC])

      await commitOffsets(group, 'member-1', {
        [topicA]: { 0: '10' },
        [topicB]: { 0: '20' },
        [topicC]: { 0: '30' },
      })

      const committed = await fetchOffsets(group, [topicA, topicC])

      expect(committed[topicA]).toBeDefined()
      expect(committed[topicB]).toBeUndefined()
      expect(committed[topicC]).toBeDefined()
    })
  })
})

// ============================================================================
// Rebalancing Tests
// ============================================================================

describe('Rebalancing', () => {
  describe('on consumer join', () => {
    it('should redistribute partitions on new member join', async () => {
      const groupName = `rebal-join-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // First consumer gets all 4 partitions
      await joinGroup(group, groupName, 'c1', [topic])
      const { assignments: assign1Before } = await getAssignments(group, 'c1')
      expect(assign1Before[topic]).toHaveLength(4)

      // Second consumer joins - should get 2 partitions
      await joinGroup(group, groupName, 'c2', [topic])

      const { assignments: assign1After } = await getAssignments(group, 'c1')
      const { assignments: assign2After } = await getAssignments(group, 'c2')

      expect(assign1After[topic]).toHaveLength(2)
      expect(assign2After[topic]).toHaveLength(2)
    })
  })

  describe('on consumer leave', () => {
    it('should reassign partitions from departed consumer', async () => {
      const groupName = `rebal-leave-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      await joinGroup(group, groupName, 'c1', [topic])
      await joinGroup(group, groupName, 'c2', [topic])

      // Both have 2 partitions each
      const { assignments: assignBefore } = await getAssignments(group, 'c2')
      expect(assignBefore[topic]).toHaveLength(2)

      // c1 leaves
      await leaveGroup(group, 'c1')

      // c2 should now have all 4 partitions
      const { assignments: assignAfter } = await getAssignments(group, 'c2')
      expect(assignAfter[topic]).toHaveLength(4)
    })
  })
})

// ============================================================================
// Heartbeat and Session Timeout Tests
// ============================================================================

describe('Heartbeat and Session Timeout', () => {
  describe('heartbeat()', () => {
    it('should return current generation', async () => {
      const groupName = `hb-gen-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const joinResult = await joinGroup(group, groupName, 'member-1', [topic])
      const heartbeatResult = await heartbeat(group, 'member-1')

      expect(heartbeatResult.generation).toBe(joinResult.generation)
    })

    it('should reject heartbeat from unknown member', async () => {
      const groupName = `hb-unknown-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])

      await expect(heartbeat(group, 'unknown')).rejects.toThrow()
    })
  })

  describe('session timeout', () => {
    it('should remove member after session timeout without heartbeat', async () => {
      const groupName = `timeout-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set very short timeout for testing
      await setHeartbeatTimeout(group, 1)

      await joinGroup(group, groupName, 'member-1', [topic])

      // Wait for timeout
      await new Promise((resolve) => setTimeout(resolve, 10))

      const result = await checkHeartbeatTimeouts(group)
      expect(result.removedMembers).toContain('member-1')
    })

    it('should not remove member if heartbeat sent within timeout', async () => {
      const groupName = `timeout-keep-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setHeartbeatTimeout(group, 100)

      await joinGroup(group, groupName, 'member-1', [topic])

      // Send heartbeat before timeout
      await heartbeat(group, 'member-1')

      const result = await checkHeartbeatTimeouts(group)
      expect(result.removedMembers).not.toContain('member-1')
    })
  })
})

// ============================================================================
// Consumer Lag Tests
// ============================================================================

describe('Consumer Lag Calculation', () => {
  describe('offset tracking for lag', () => {
    it('should track committed offsets for lag calculation', async () => {
      const groupName = `lag-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])

      // Commit at offset 50
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '50' },
      })

      // Verify committed offset
      const committed = await fetchOffsets(group, [topic])
      expect(committed[topic]['0']).toBe('50')

      // Commit at offset 100
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '100' },
      })

      const committed2 = await fetchOffsets(group, [topic])
      expect(committed2[topic]['0']).toBe('100')
    })

    it('should track multiple partition offsets', async () => {
      const groupName = `lag-multi-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 3)

      await joinGroup(group, groupName, 'member-1', [topic])

      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '50', 1: '75', 2: '90' },
      })

      const committed = await fetchOffsets(group, [topic])
      expect(committed[topic]['0']).toBe('50')
      expect(committed[topic]['1']).toBe('75')
      expect(committed[topic]['2']).toBe('90')
    })
  })
})

// ============================================================================
// Consumer Group Metadata Storage Tests
// ============================================================================

describe('Consumer Group Metadata Storage', () => {
  describe('offset persistence', () => {
    it('should persist offsets across joins', async () => {
      const groupName = `persist-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])

      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '100' },
      })

      // Leave and rejoin
      await leaveGroup(group, 'member-1')
      await joinGroup(group, groupName, 'member-1', [topic])

      // Offsets should still be there
      const committed = await fetchOffsets(group, [topic])
      expect(committed[topic]['0']).toBe('100')
    })
  })

  describe('concurrent access', () => {
    it('should handle concurrent offset commits correctly', async () => {
      const groupName = `concurrent-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 2)

      await joinGroup(group, groupName, 'c1', [topic])
      await joinGroup(group, groupName, 'c2', [topic])

      // Concurrent commits from different members
      await Promise.all([
        commitOffsets(group, 'c1', { [topic]: { 0: '100' } }),
        commitOffsets(group, 'c2', { [topic]: { 1: '200' } }),
      ])

      const committed = await fetchOffsets(group, [topic])
      expect(committed[topic]['0']).toBe('100')
      expect(committed[topic]['1']).toBe('200')
    })
  })
})

// ============================================================================
// Share Group Tests
// ============================================================================

describe('Share Group Operations', () => {
  describe('Message Acquisition', () => {
    it('should acquire messages from partition', async () => {
      const groupName = `share-acquire-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Produce messages to partition
      const partitionStub = getPartitionStub(topic, 0)
      const messages = Array.from({ length: 10 }, (_, i) => ({
        value: { index: i, data: `message-${i}` },
      }))
      await produceViaHttp(partitionStub, topic, 0, messages)

      // Join group
      await joinGroup(group, groupName, 'share-member-1', [topic])

      // Acquire messages
      const result = await acquireMessages(group, 'share-member-1', topic, 0, 5)

      expect(result.messages).toHaveLength(5)
      expect(result.messages[0]._acquisitionId).toBeDefined()
      expect(result.messages[0]._acquiredAt).toBeDefined()
    })

    it('should track in-flight messages', async () => {
      const groupName = `share-track-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const partitionStub = getPartitionStub(topic, 0)
      await produceViaHttp(partitionStub, topic, 0, [
        { value: { data: 'test1' } },
        { value: { data: 'test2' } },
        { value: { data: 'test3' } },
      ])

      await joinGroup(group, groupName, 'share-member-1', [topic])
      await acquireMessages(group, 'share-member-1', topic, 0, 3)

      const state = await getShareGroupState(group)
      expect(state.inFlight).toBe(3)
    })
  })

  describe('Message Accept', () => {
    it('should accept acquired messages', async () => {
      const groupName = `share-accept-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const partitionStub = getPartitionStub(topic, 0)
      await produceViaHttp(partitionStub, topic, 0, [{ value: { data: 'test' } }])

      await joinGroup(group, groupName, 'share-member-1', [topic])
      const result = await acquireMessages(group, 'share-member-1', topic, 0, 1)
      const acquisitionId = result.messages[0]._acquisitionId

      await acceptMessage(group, acquisitionId)

      const state = await getShareGroupState(group)
      expect(state.inFlight).toBe(0)
    })
  })

  describe('Message Release', () => {
    it('should release messages for retry', async () => {
      const groupName = `share-release-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const partitionStub = getPartitionStub(topic, 0)
      await produceViaHttp(partitionStub, topic, 0, [{ value: { data: 'test' } }])

      await joinGroup(group, groupName, 'share-member-1', [topic])
      const result = await acquireMessages(group, 'share-member-1', topic, 0, 1)
      const acquisitionId = result.messages[0]._acquisitionId

      await releaseMessage(group, acquisitionId)

      const state = await getShareGroupState(group)
      expect(state.inFlight).toBe(0)
    })
  })

  describe('Acquisition Timeout', () => {
    it('should set acquisition timeout', async () => {
      const groupName = `share-timeout-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', ['test'])
      await setAcquisitionTimeout(group, 5000)

      const state = await getShareGroupState(group)
      expect(state.acquisitionTimeout).toBe(5000)
    })
  })
})
