/**
 * Integration tests for Consumer Group Rebalancing
 *
 * Tests the consumer group protocol including:
 * - Member join triggers rebalancing
 * - Member leave/timeout triggers rebalancing
 * - Generation numbers increment on rebalance
 * - Partitions are reassigned evenly (round-robin)
 * - Sticky assignment keeps partitions when possible
 */

import { describe, it, expect, beforeEach } from 'vitest'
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

// Helper to get assignments for a member
async function getAssignments(stub: DurableObjectStub, memberId: string) {
  const response = await stub.fetch(
    new Request(`http://consumer-group/assignments?memberId=${encodeURIComponent(memberId)}`)
  )
  if (!response.ok) {
    throw new Error(`Failed to get assignments: ${response.status}`)
  }
  return response.json() as Promise<{ assignments: Record<string, number[]> }>
}

// Helper to set partition count for a topic
async function setTopicPartitionCount(stub: DurableObjectStub, topic: string, partitionCount: number) {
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
    const error = await response.json() as { error: string }
    throw new Error(error.error)
  }
  return response.json() as Promise<{ generation: number }>
}

// Helper to claim partitions with optimistic concurrency control
async function claimPartitions(
  stub: DurableObjectStub,
  memberId: string,
  generation: number,
  topic: string,
  partitions: number[]
) {
  const response = await stub.fetch(
    new Request('http://consumer-group/claim-partitions', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId, generation, topic, partitions }),
    })
  )
  if (!response.ok) {
    const error = await response.json() as { error: string; code?: string; currentGeneration?: number }
    return { ok: false, status: response.status, error: error.error, code: error.code, currentGeneration: error.currentGeneration }
  }
  const result = await response.json() as { claimed: number[]; generation: number }
  return { ok: true, status: response.status, ...result }
}

// Helper to sync assignments with generation check
async function syncAssignments(
  stub: DurableObjectStub,
  memberId: string,
  generation: number
) {
  const response = await stub.fetch(
    new Request('http://consumer-group/sync-assignments', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId, generation }),
    })
  )
  if (!response.ok) {
    const error = await response.json() as { error: string; code?: string; currentGeneration?: number }
    return { ok: false, status: response.status, error: error.error, code: error.code, currentGeneration: error.currentGeneration }
  }
  const result = await response.json() as { assignments: Record<string, number[]>; generation: number }
  return { ok: true, status: response.status, ...result }
}

// Helper to get group state
async function getGroupState(stub: DurableObjectStub) {
  const response = await stub.fetch(
    new Request('http://consumer-group/state')
  )
  if (!response.ok) {
    return null
  }
  return response.json() as Promise<{
    generation: number
    members: string[]
    assignments: Record<string, Record<string, number[]>>
  }>
}

// Helper to check heartbeat timeout
async function checkHeartbeatTimeouts(stub: DurableObjectStub) {
  const response = await stub.fetch(
    new Request('http://consumer-group/check-timeouts', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
    })
  )
  return response.json() as Promise<{ removedMembers: string[]; generation: number }>
}

// Helper to set heartbeat timeout
async function setHeartbeatTimeout(stub: DurableObjectStub, timeout: number) {
  const response = await stub.fetch(
    new Request('http://consumer-group/set-heartbeat-timeout', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ timeout }),
    })
  )
  return response.json() as Promise<{ success: boolean }>
}

describe('Consumer Group Rebalancing', () => {
  describe('New Member Join Triggers Rebalancing', () => {
    it('should trigger rebalance when first member joins', async () => {
      const groupName = `rebal-first-join-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up topic with 4 partitions
      await setTopicPartitionCount(group, topic, 4)

      // First member joins
      const result = await joinGroup(group, groupName, 'member-1', [topic])

      expect(result.generation).toBe(1)
      expect(result.members).toContain('member-1')

      // Member should be assigned all partitions since it's the only one
      const { assignments } = await getAssignments(group, 'member-1')
      expect(assignments[topic]).toBeDefined()
      expect(assignments[topic].sort()).toEqual([0, 1, 2, 3])
    })

    it('should trigger rebalance when second member joins', async () => {
      const groupName = `rebal-second-join-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up topic with 4 partitions
      await setTopicPartitionCount(group, topic, 4)

      // First member joins
      await joinGroup(group, groupName, 'member-1', [topic])

      // Second member joins
      const result2 = await joinGroup(group, groupName, 'member-2', [topic])

      // Generation should increment
      expect(result2.generation).toBe(2)
      expect(result2.members).toHaveLength(2)

      // Both members should have partitions now (2 each)
      const { assignments: assign1 } = await getAssignments(group, 'member-1')
      const { assignments: assign2 } = await getAssignments(group, 'member-2')

      // Each member should have 2 partitions
      expect(assign1[topic]).toHaveLength(2)
      expect(assign2[topic]).toHaveLength(2)

      // All partitions should be assigned across both members
      const allPartitions = [...assign1[topic], ...assign2[topic]].sort()
      expect(allPartitions).toEqual([0, 1, 2, 3])
    })

    it('should trigger rebalance when third member joins', async () => {
      const groupName = `rebal-third-join-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up topic with 6 partitions
      await setTopicPartitionCount(group, topic, 6)

      // Three members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      const result3 = await joinGroup(group, groupName, 'member-3', [topic])

      // Generation should increment with each join
      expect(result3.generation).toBe(3)
      expect(result3.members).toHaveLength(3)

      // Each member should have 2 partitions (6 / 3 = 2)
      const { assignments: assign1 } = await getAssignments(group, 'member-1')
      const { assignments: assign2 } = await getAssignments(group, 'member-2')
      const { assignments: assign3 } = await getAssignments(group, 'member-3')

      expect(assign1[topic]).toHaveLength(2)
      expect(assign2[topic]).toHaveLength(2)
      expect(assign3[topic]).toHaveLength(2)

      // All partitions should be assigned
      const allPartitions = [...assign1[topic], ...assign2[topic], ...assign3[topic]].sort()
      expect(allPartitions).toEqual([0, 1, 2, 3, 4, 5])
    })
  })

  describe('Member Leave Triggers Rebalancing', () => {
    it('should trigger rebalance when member leaves', async () => {
      const groupName = `rebal-leave-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up topic with 4 partitions
      await setTopicPartitionCount(group, topic, 4)

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // Member 2 leaves
      await leaveGroup(group, 'member-2')

      // Member 1 should now have all partitions
      const { assignments } = await getAssignments(group, 'member-1')
      expect(assignments[topic].sort()).toEqual([0, 1, 2, 3])
    })

    it('should increment generation when member leaves', async () => {
      const groupName = `rebal-leave-gen-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up topic with 4 partitions
      await setTopicPartitionCount(group, topic, 4)

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // Generation should be 2 after two joins

      // Member 2 leaves
      await leaveGroup(group, 'member-2')

      // Check generation via heartbeat from remaining member
      const heartbeatResult = await heartbeat(group, 'member-1')
      expect(heartbeatResult.generation).toBe(3) // 2 joins + 1 leave = 3
    })

    it('should redistribute partitions when leader leaves', async () => {
      const groupName = `rebal-leader-leave-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up topic with 6 partitions
      await setTopicPartitionCount(group, topic, 6)

      // Three members join
      const join1 = await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await joinGroup(group, groupName, 'member-3', [topic])

      // First member should be the leader
      expect(join1.leaderId).toBe('member-1')

      // Leader (member-1) leaves
      await leaveGroup(group, 'member-1')

      // Remaining members should have partitions redistributed
      const { assignments: assign2 } = await getAssignments(group, 'member-2')
      const { assignments: assign3 } = await getAssignments(group, 'member-3')

      // 6 partitions / 2 members = 3 each
      expect(assign2[topic]).toHaveLength(3)
      expect(assign3[topic]).toHaveLength(3)

      // All partitions still assigned
      const allPartitions = [...assign2[topic], ...assign3[topic]].sort()
      expect(allPartitions).toEqual([0, 1, 2, 3, 4, 5])
    })
  })

  describe('Heartbeat Timeout Triggers Rebalancing', () => {
    it('should remove member on heartbeat timeout', async () => {
      const groupName = `rebal-timeout-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up topic with 4 partitions
      await setTopicPartitionCount(group, topic, 4)

      // Set very short heartbeat timeout for testing
      await setHeartbeatTimeout(group, 1) // 1ms timeout

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // Wait for timeout
      await new Promise(resolve => setTimeout(resolve, 10))

      // Check timeouts - should remove both members
      const result = await checkHeartbeatTimeouts(group)
      expect(result.removedMembers.length).toBeGreaterThan(0)
    })

    it('should trigger rebalance after timeout removal', async () => {
      const groupName = `rebal-timeout-rebal-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up topic with 4 partitions
      await setTopicPartitionCount(group, topic, 4)

      // Set heartbeat timeout
      await setHeartbeatTimeout(group, 50) // 50ms timeout

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // Member 1 sends heartbeat to stay alive
      await heartbeat(group, 'member-1')

      // Wait for member-2 to timeout
      await new Promise(resolve => setTimeout(resolve, 100))

      // Refresh member-1's heartbeat
      await heartbeat(group, 'member-1')

      // Check timeouts
      const result = await checkHeartbeatTimeouts(group)

      // member-2 should be removed (timed out)
      expect(result.removedMembers).toContain('member-2')

      // member-1 should now have all partitions
      const { assignments } = await getAssignments(group, 'member-1')
      expect(assignments[topic].sort()).toEqual([0, 1, 2, 3])
    })
  })

  describe('Generation Numbers Increment on Rebalance', () => {
    it('should start with generation 1', async () => {
      const groupName = `rebal-gen-start-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const result = await joinGroup(group, groupName, 'member-1', [topic])
      expect(result.generation).toBe(1)
    })

    it('should increment generation monotonically on each rebalance', async () => {
      const groupName = `rebal-gen-mono-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Join 1
      const join1 = await joinGroup(group, groupName, 'member-1', [topic])
      expect(join1.generation).toBe(1)

      // Join 2
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])
      expect(join2.generation).toBe(2)

      // Leave
      await leaveGroup(group, 'member-2')

      // Check generation via heartbeat
      const hb1 = await heartbeat(group, 'member-1')
      expect(hb1.generation).toBe(3)

      // Join 3
      const join3 = await joinGroup(group, groupName, 'member-3', [topic])
      expect(join3.generation).toBe(4)
    })

    it('should never reuse generation numbers', async () => {
      const groupName = `rebal-gen-unique-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 2)

      const generations: number[] = []

      // Multiple join/leave cycles
      for (let i = 0; i < 5; i++) {
        const join = await joinGroup(group, groupName, `member-${i}`, [topic])
        generations.push(join.generation)
        await leaveGroup(group, `member-${i}`)
      }

      // All generations should be unique and increasing
      for (let i = 1; i < generations.length; i++) {
        expect(generations[i]).toBeGreaterThan(generations[i - 1])
      }
    })
  })

  describe('Round-Robin Partition Assignment', () => {
    it('should distribute partitions evenly among members', async () => {
      const groupName = `rebal-rr-even-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // 8 partitions, 4 members = 2 partitions each
      await setTopicPartitionCount(group, topic, 8)

      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await joinGroup(group, groupName, 'member-3', [topic])
      await joinGroup(group, groupName, 'member-4', [topic])

      const { assignments: a1 } = await getAssignments(group, 'member-1')
      const { assignments: a2 } = await getAssignments(group, 'member-2')
      const { assignments: a3 } = await getAssignments(group, 'member-3')
      const { assignments: a4 } = await getAssignments(group, 'member-4')

      // Each member should have exactly 2 partitions
      expect(a1[topic]).toHaveLength(2)
      expect(a2[topic]).toHaveLength(2)
      expect(a3[topic]).toHaveLength(2)
      expect(a4[topic]).toHaveLength(2)

      // All partitions should be assigned
      const allPartitions = [
        ...a1[topic], ...a2[topic], ...a3[topic], ...a4[topic]
      ].sort((a, b) => a - b)
      expect(allPartitions).toEqual([0, 1, 2, 3, 4, 5, 6, 7])
    })

    it('should handle uneven partition distribution', async () => {
      const groupName = `rebal-rr-uneven-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // 7 partitions, 3 members = 2+2+3 or 3+2+2 distribution
      await setTopicPartitionCount(group, topic, 7)

      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await joinGroup(group, groupName, 'member-3', [topic])

      const { assignments: a1 } = await getAssignments(group, 'member-1')
      const { assignments: a2 } = await getAssignments(group, 'member-2')
      const { assignments: a3 } = await getAssignments(group, 'member-3')

      // Check that distribution is as even as possible
      const counts = [a1[topic].length, a2[topic].length, a3[topic].length].sort()

      // Should be [2, 2, 3] - one member gets the extra partition
      expect(counts).toEqual([2, 2, 3])

      // All partitions should still be assigned
      const allPartitions = [
        ...a1[topic], ...a2[topic], ...a3[topic]
      ].sort((a, b) => a - b)
      expect(allPartitions).toEqual([0, 1, 2, 3, 4, 5, 6])
    })

    it('should handle more members than partitions', async () => {
      const groupName = `rebal-rr-excess-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // 3 partitions, 5 members = some members get 0 partitions
      await setTopicPartitionCount(group, topic, 3)

      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await joinGroup(group, groupName, 'member-3', [topic])
      await joinGroup(group, groupName, 'member-4', [topic])
      await joinGroup(group, groupName, 'member-5', [topic])

      const { assignments: a1 } = await getAssignments(group, 'member-1')
      const { assignments: a2 } = await getAssignments(group, 'member-2')
      const { assignments: a3 } = await getAssignments(group, 'member-3')
      const { assignments: a4 } = await getAssignments(group, 'member-4')
      const { assignments: a5 } = await getAssignments(group, 'member-5')

      // Collect all partitions (some may be empty arrays)
      const allAssigned = [
        ...(a1[topic] || []),
        ...(a2[topic] || []),
        ...(a3[topic] || []),
        ...(a4[topic] || []),
        ...(a5[topic] || []),
      ]

      // All 3 partitions should be assigned to exactly 3 members
      expect(allAssigned.sort()).toEqual([0, 1, 2])

      // Exactly 3 members should have 1 partition each
      const partitionCounts = [
        (a1[topic] || []).length,
        (a2[topic] || []).length,
        (a3[topic] || []).length,
        (a4[topic] || []).length,
        (a5[topic] || []).length,
      ]

      // Should have three 1s and two 0s
      const countOf1 = partitionCounts.filter(c => c === 1).length
      const countOf0 = partitionCounts.filter(c => c === 0).length
      expect(countOf1).toBe(3)
      expect(countOf0).toBe(2)
    })

    it('should assign partitions evenly with range-based distribution', async () => {
      const groupName = `rebal-rr-order-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // 6 partitions, 3 members
      await setTopicPartitionCount(group, topic, 6)

      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await joinGroup(group, groupName, 'member-3', [topic])

      const { assignments: a1 } = await getAssignments(group, 'member-1')
      const { assignments: a2 } = await getAssignments(group, 'member-2')
      const { assignments: a3 } = await getAssignments(group, 'member-3')

      // Each member should get exactly 2 partitions
      expect(a1[topic]).toHaveLength(2)
      expect(a2[topic]).toHaveLength(2)
      expect(a3[topic]).toHaveLength(2)

      // All 6 partitions should be assigned exactly once
      const allPartitions = [...a1[topic], ...a2[topic], ...a3[topic]].sort((a, b) => a - b)
      expect(allPartitions).toEqual([0, 1, 2, 3, 4, 5])

      // Each partition should appear only once (no duplicates)
      const uniquePartitions = new Set(allPartitions)
      expect(uniquePartitions.size).toBe(6)
    })
  })

  describe('Sticky Assignment Optimization', () => {
    it('should preserve existing assignments when possible on new member join', async () => {
      const groupName = `rebal-sticky-join-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // 4 partitions, start with 2 members
      await setTopicPartitionCount(group, topic, 4)

      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // Get initial assignments
      const { assignments: initial1 } = await getAssignments(group, 'member-1')
      const { assignments: initial2 } = await getAssignments(group, 'member-2')

      // Add third member
      await joinGroup(group, groupName, 'member-3', [topic])

      // Get new assignments
      const { assignments: after1 } = await getAssignments(group, 'member-1')
      const { assignments: after2 } = await getAssignments(group, 'member-2')
      const { assignments: after3 } = await getAssignments(group, 'member-3')

      // Calculate how many partitions each original member kept
      const member1Kept = after1[topic].filter(p => initial1[topic].includes(p)).length
      const member2Kept = after2[topic].filter(p => initial2[topic].includes(p)).length

      // With sticky assignment, original members should keep at least 1 partition each
      // Since we go from 2 partitions each to ~1.33, they should keep at least 1
      expect(member1Kept).toBeGreaterThanOrEqual(1)
      expect(member2Kept).toBeGreaterThanOrEqual(1)

      // New member should get exactly 1 partition (4/3 = 1 with extra going to earlier members)
      expect(after3[topic].length).toBeGreaterThanOrEqual(1)
    })

    it('should minimize partition movement on member leave', async () => {
      const groupName = `rebal-sticky-leave-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // 6 partitions, 3 members
      await setTopicPartitionCount(group, topic, 6)

      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await joinGroup(group, groupName, 'member-3', [topic])

      // Get initial assignments
      const { assignments: initial1 } = await getAssignments(group, 'member-1')
      const { assignments: initial2 } = await getAssignments(group, 'member-2')
      const { assignments: initial3 } = await getAssignments(group, 'member-3')

      // Member 3 leaves
      await leaveGroup(group, 'member-3')

      // Get new assignments
      const { assignments: after1 } = await getAssignments(group, 'member-1')
      const { assignments: after2 } = await getAssignments(group, 'member-2')

      // Member 1 and 2 should keep their original partitions
      const member1Kept = after1[topic].filter(p => initial1[topic].includes(p)).length
      const member2Kept = after2[topic].filter(p => initial2[topic].includes(p)).length

      // Both should keep all their original partitions
      expect(member1Kept).toBe(initial1[topic].length)
      expect(member2Kept).toBe(initial2[topic].length)

      // Member 3's partitions should be redistributed to members 1 and 2
      const member3PartitionsInAfter1 = after1[topic].filter(p => initial3[topic].includes(p)).length
      const member3PartitionsInAfter2 = after2[topic].filter(p => initial3[topic].includes(p)).length

      // All of member 3's partitions should be reassigned
      expect(member3PartitionsInAfter1 + member3PartitionsInAfter2).toBe(initial3[topic].length)
    })
  })

  describe('Multiple Topics', () => {
    it('should handle multiple topics in rebalancing', async () => {
      const groupName = `rebal-multi-topic-${uniqueTestId()}`
      const topic1 = `topic1-${uniqueTestId()}`
      const topic2 = `topic2-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up different partition counts
      await setTopicPartitionCount(group, topic1, 4)
      await setTopicPartitionCount(group, topic2, 6)

      await joinGroup(group, groupName, 'member-1', [topic1, topic2])
      await joinGroup(group, groupName, 'member-2', [topic1, topic2])

      const { assignments: a1 } = await getAssignments(group, 'member-1')
      const { assignments: a2 } = await getAssignments(group, 'member-2')

      // Topic1: 4 partitions / 2 members = 2 each
      expect(a1[topic1]).toHaveLength(2)
      expect(a2[topic1]).toHaveLength(2)

      // Topic2: 6 partitions / 2 members = 3 each
      expect(a1[topic2]).toHaveLength(3)
      expect(a2[topic2]).toHaveLength(3)

      // All partitions assigned
      expect([...a1[topic1], ...a2[topic1]].sort()).toEqual([0, 1, 2, 3])
      expect([...a1[topic2], ...a2[topic2]].sort()).toEqual([0, 1, 2, 3, 4, 5])
    })
  })

  describe('Concurrent Rebalance Race Condition Prevention', () => {
    it('should reject partition claims with stale generation', async () => {
      const groupName = `rebal-stale-gen-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Member 1 joins (generation 1)
      const join1 = await joinGroup(group, groupName, 'member-1', [topic])
      expect(join1.generation).toBe(1)

      // Member 2 joins (generation 2)
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])
      expect(join2.generation).toBe(2)

      // Member 1 tries to claim partitions with stale generation (1)
      const staleResult = await claimPartitions(group, 'member-1', 1, topic, [0, 1, 2, 3])
      expect(staleResult.ok).toBe(false)
      expect(staleResult.status).toBe(409)
      expect(staleResult.code).toBe('GENERATION_MISMATCH')
    })

    it('should allow claims at current generation', async () => {
      const groupName = `rebal-current-gen-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Member 1 joins
      await joinGroup(group, groupName, 'member-1', [topic])

      // Member 2 joins (generation 2)
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])

      // Get member-2's assignments
      const { assignments } = await getAssignments(group, 'member-2')
      const member2Partitions = assignments[topic]

      // Claim with correct generation should succeed
      const claimResult = await claimPartitions(group, 'member-2', join2.generation, topic, member2Partitions)
      expect(claimResult.ok).toBe(true)
      if (claimResult.ok) {
        expect(claimResult.claimed.sort()).toEqual(member2Partitions.sort())
      }
    })

    it('should prevent two consumers from claiming the same partition', async () => {
      const groupName = `rebal-double-claim-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])
      const currentGen = join2.generation

      // Get each member's assignments
      const { assignments: a1 } = await getAssignments(group, 'member-1')
      const { assignments: a2 } = await getAssignments(group, 'member-2')

      // Member 1 claims its assigned partitions
      const claim1 = await claimPartitions(group, 'member-1', currentGen, topic, a1[topic])
      expect(claim1.ok).toBe(true)

      // Member 2 claims its assigned partitions
      const claim2 = await claimPartitions(group, 'member-2', currentGen, topic, a2[topic])
      expect(claim2.ok).toBe(true)

      // Member 1 tries to claim member 2's partitions - should get nothing
      const claim1Extra = await claimPartitions(group, 'member-1', currentGen, topic, a2[topic])
      expect(claim1Extra.ok).toBe(true)
      if (claim1Extra.ok) {
        // Should not be able to claim partitions not assigned to member-1
        expect(claim1Extra.claimed).toEqual([])
      }
    })

    it('should ensure each partition is assigned to exactly one consumer after concurrent joins', async () => {
      const groupName = `rebal-unique-assign-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 8)

      // Rapidly join 4 members
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await joinGroup(group, groupName, 'member-3', [topic])
      const join4 = await joinGroup(group, groupName, 'member-4', [topic])

      // All members claim their partitions at the final generation
      const allClaimed: number[] = []
      for (let i = 1; i <= 4; i++) {
        const memberId = `member-${i}`
        const { assignments } = await getAssignments(group, memberId)
        const topicPartitions = assignments[topic] ?? []

        const result = await claimPartitions(group, memberId, join4.generation, topic, topicPartitions)
        if (result.ok && 'claimed' in result) {
          allClaimed.push(...result.claimed)
        }
      }

      // Every partition should be claimed exactly once
      const uniqueClaimed = new Set(allClaimed)
      expect(uniqueClaimed.size).toBe(allClaimed.length)
      expect(allClaimed.sort((a, b) => a - b)).toEqual([0, 1, 2, 3, 4, 5, 6, 7])
    })

    it('should reject claims from non-existent members', async () => {
      const groupName = `rebal-no-member-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      const join1 = await joinGroup(group, groupName, 'member-1', [topic])

      // Try to claim from a non-existent member
      const result = await claimPartitions(group, 'ghost-member', join1.generation, topic, [0, 1])
      expect(result.ok).toBe(false)
      expect(result.status).toBe(404)
      expect(result.code).toBe('MEMBER_NOT_FOUND')
    })

    it('should reject sync with stale generation', async () => {
      const groupName = `rebal-sync-stale-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Member 1 joins at generation 1
      await joinGroup(group, groupName, 'member-1', [topic])

      // Member 2 joins - bumps to generation 2
      await joinGroup(group, groupName, 'member-2', [topic])

      // Member 1 tries to sync with stale generation
      const syncResult = await syncAssignments(group, 'member-1', 1)
      expect(syncResult.ok).toBe(false)
      expect(syncResult.status).toBe(409)
      expect(syncResult.code).toBe('GENERATION_MISMATCH')
    })

    it('should return valid assignments on sync with current generation', async () => {
      const groupName = `rebal-sync-valid-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      await joinGroup(group, groupName, 'member-1', [topic])
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])

      // Sync with current generation should succeed
      const syncResult = await syncAssignments(group, 'member-1', join2.generation)
      expect(syncResult.ok).toBe(true)
      if (syncResult.ok && 'assignments' in syncResult) {
        expect(syncResult.assignments[topic]).toBeDefined()
        expect(syncResult.assignments[topic].length).toBeGreaterThan(0)
      }
    })

    it('should invalidate claims when a new rebalance occurs', async () => {
      const groupName = `rebal-invalidate-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Member 1 joins at generation 1
      const join1 = await joinGroup(group, groupName, 'member-1', [topic])
      const gen1 = join1.generation

      // Member 1 claims all partitions at gen 1
      const claim1 = await claimPartitions(group, 'member-1', gen1, topic, [0, 1, 2, 3])
      expect(claim1.ok).toBe(true)

      // Member 2 joins, triggering rebalance (generation 2)
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])
      const gen2 = join2.generation
      expect(gen2).toBeGreaterThan(gen1)

      // Member 1 tries to claim with old generation - should fail
      const staleClaim = await claimPartitions(group, 'member-1', gen1, topic, [0, 1, 2, 3])
      expect(staleClaim.ok).toBe(false)
      expect(staleClaim.status).toBe(409)

      // After rebalance, each member should get 2 partitions
      const { assignments: a1 } = await getAssignments(group, 'member-1')
      const { assignments: a2 } = await getAssignments(group, 'member-2')
      expect(a1[topic]).toHaveLength(2)
      expect(a2[topic]).toHaveLength(2)

      // No overlap in assignments
      const overlap = a1[topic].filter(p => a2[topic].includes(p))
      expect(overlap).toHaveLength(0)
    })

    it('should handle rapid join-leave-join cycles without partition duplication', async () => {
      const groupName = `rebal-rapid-cycle-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 6)

      // Rapid cycle: join, join, leave, join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await leaveGroup(group, 'member-2')
      const join3 = await joinGroup(group, groupName, 'member-3', [topic])

      // Get state and verify no partition duplication
      const state = await getGroupState(group)
      expect(state).not.toBeNull()
      if (state) {
        const allPartitions: number[] = []
        for (const memberAssignments of Object.values(state.assignments)) {
          const topicPartitions = memberAssignments[topic] ?? []
          allPartitions.push(...topicPartitions)
        }

        // All 6 partitions assigned exactly once
        expect(allPartitions.sort((a, b) => a - b)).toEqual([0, 1, 2, 3, 4, 5])
        const unique = new Set(allPartitions)
        expect(unique.size).toBe(6)
      }
    })
  })
})
