/**
 * Integration tests for ConsumerGroupDO
 *
 * Tests consumer group join/leave, offset management, and share group operations
 * using the actual Durable Object implementations via miniflare.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'

// Helper to get a consumer group DO stub
function getConsumerGroupStub(groupName: string) {
  const id = env.CONSUMER_GROUP.idFromName(groupName)
  return env.CONSUMER_GROUP.get(id)
}

// Helper to get a partition DO stub
function getPartitionStub(topic: string, partition: number) {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

// Helper to produce messages to a partition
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
  return response.json() as Promise<{ offsets: bigint[] }>
}

describe('ConsumerGroupDO', () => {
  describe('Join Operations', () => {
    it('should join consumer group', async () => {
      const groupName = `test-join-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const response = await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['test-topic'],
          }),
        })
      )

      expect(response.ok).toBe(true)
      const result = (await response.json()) as {
        generation: number
        memberId: string
        leaderId: string
        members: string[]
      }

      expect(result.generation).toBe(1)
      expect(result.memberId).toBe('member-1')
      expect(result.leaderId).toBe('member-1') // First member is leader
      expect(result.members).toContain('member-1')
    })

    it('should increment generation when second member joins', async () => {
      const groupName = `test-join-multi-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // First member joins
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['test-topic'],
          }),
        })
      )

      // Second member joins
      const response = await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-2',
            topics: ['test-topic'],
          }),
        })
      )

      expect(response.ok).toBe(true)
      const result = (await response.json()) as {
        generation: number
        members: string[]
      }

      expect(result.generation).toBe(2)
      expect(result.members).toHaveLength(2)
      expect(result.members).toContain('member-1')
      expect(result.members).toContain('member-2')
    })

    it('should handle rejoin with same member ID', async () => {
      const groupName = `test-rejoin-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Initial join
      const firstResponse = await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['topic-a'],
          }),
        })
      )
      const firstResult = (await firstResponse.json()) as { generation: number }

      // Rejoin with same member ID
      const secondResponse = await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['topic-a', 'topic-b'],
          }),
        })
      )

      expect(secondResponse.ok).toBe(true)
      const result = (await secondResponse.json()) as {
        generation: number
        memberId: string
        members: string[]
      }

      // Generation should increment even on rejoin
      expect(result.generation).toBe(firstResult.generation + 1)
      expect(result.memberId).toBe('member-1')
      // Should still only have 1 member
      expect(result.members).toHaveLength(1)
    })
  })

  describe('Offset Commit Operations', () => {
    it('should commit offsets', async () => {
      const groupName = `test-commit-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // First join the group
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['test-topic'],
          }),
        })
      )

      // Commit offsets
      const commitResponse = await group.fetch(
        new Request('http://consumer-group/commit', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
            offsets: {
              'test-topic': { 0: '100' },
            },
          }),
        })
      )

      expect(commitResponse.ok).toBe(true)
      const commitResult = (await commitResponse.json()) as { success: boolean }
      expect(commitResult.success).toBe(true)
    })

    it('should fetch committed offsets', async () => {
      const groupName = `test-fetch-offsets-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Join and commit offsets
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['topic-a', 'topic-b'],
          }),
        })
      )

      await group.fetch(
        new Request('http://consumer-group/commit', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
            offsets: {
              'topic-a': { 0: '50', 1: '75' },
              'topic-b': { 0: '200' },
            },
          }),
        })
      )

      // Fetch offsets
      const fetchResponse = await group.fetch(
        new Request('http://consumer-group/offsets?topics=topic-a,topic-b')
      )

      expect(fetchResponse.ok).toBe(true)
      const offsets = (await fetchResponse.json()) as Record<string, Record<string, string>>

      expect(offsets['topic-a']['0']).toBe('50')
      expect(offsets['topic-a']['1']).toBe('75')
      expect(offsets['topic-b']['0']).toBe('200')
    })

    it('should reject commit from non-member', async () => {
      const groupName = `test-commit-nonmember-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Join as member-1
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['test-topic'],
          }),
        })
      )

      // Try to commit as non-member
      const commitResponse = await group.fetch(
        new Request('http://consumer-group/commit', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-2-not-joined',
            offsets: { 'test-topic': { 0: '100' } },
          }),
        })
      )

      expect(commitResponse.ok).toBe(false)
      expect(commitResponse.status).toBe(500)
    })
  })

  describe('Member Leave and Rebalance', () => {
    it('should handle member leave', async () => {
      const groupName = `test-leave-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Join with two members
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['test-topic'],
          }),
        })
      )

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-2',
            topics: ['test-topic'],
          }),
        })
      )

      // Member-1 leaves
      const leaveResponse = await group.fetch(
        new Request('http://consumer-group/leave', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
          }),
        })
      )

      expect(leaveResponse.ok).toBe(true)
      const leaveResult = (await leaveResponse.json()) as { success: boolean }
      expect(leaveResult.success).toBe(true)
    })

    it('should trigger rebalance when member leaves', async () => {
      const groupName = `test-rebalance-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Join with two members
      const join1Response = await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['test-topic'],
          }),
        })
      )

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-2',
            topics: ['test-topic'],
          }),
        })
      )

      // Get current generation (should be 2 after both joined)
      const beforeLeaveGeneration = 2

      // Member-2 leaves
      await group.fetch(
        new Request('http://consumer-group/leave', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-2',
          }),
        })
      )

      // Member-1 sends heartbeat to check generation
      const heartbeatResponse = await group.fetch(
        new Request('http://consumer-group/heartbeat', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
          }),
        })
      )

      expect(heartbeatResponse.ok).toBe(true)
      const heartbeatResult = (await heartbeatResponse.json()) as { generation: number }

      // Generation should have incremented after leave
      expect(heartbeatResult.generation).toBe(beforeLeaveGeneration + 1)
    })

    it('should respond to heartbeat', async () => {
      const groupName = `test-heartbeat-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Join first
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['test-topic'],
          }),
        })
      )

      // Send heartbeat
      const heartbeatResponse = await group.fetch(
        new Request('http://consumer-group/heartbeat', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
          }),
        })
      )

      expect(heartbeatResponse.ok).toBe(true)
      const result = (await heartbeatResponse.json()) as { generation: number }
      expect(result.generation).toBe(1)
    })

    it('should reject heartbeat from non-member', async () => {
      const groupName = `test-heartbeat-nonmember-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Join as member-1
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['test-topic'],
          }),
        })
      )

      // Heartbeat from unknown member
      const heartbeatResponse = await group.fetch(
        new Request('http://consumer-group/heartbeat', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'unknown-member',
          }),
        })
      )

      expect(heartbeatResponse.ok).toBe(false)
      expect(heartbeatResponse.status).toBe(500)
    })
  })
})

describe('Share Groups', () => {
  // Helper to set up a partition with messages for share group testing
  async function setupPartitionWithMessages(
    topic: string,
    partition: number,
    messageCount: number
  ) {
    const partitionStub = getPartitionStub(topic, partition)
    const messages = Array.from({ length: messageCount }, (_, i) => ({
      value: { index: i, data: `message-${i}` },
    }))

    await produceMessages(partitionStub, topic, partition, messages)
    return partitionStub
  }

  describe('Message Acquisition', () => {
    it('should acquire messages', async () => {
      const groupName = `share-acquire-${uniqueTestId()}`
      const topic = `share-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up partition with messages
      await setupPartitionWithMessages(topic, 0, 10)

      // Join the group first
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'share-member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire messages
      const acquireResponse = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'share-member-1',
            topic: topic,
            partition: 0,
            maxMessages: 5,
          }),
        })
      )

      expect(acquireResponse.ok).toBe(true)
      const result = (await acquireResponse.json()) as {
        messages: Array<{
          _offset: number
          _acquisitionId: string
          _acquiredAt: number
          _value: { index: number }
        }>
      }

      expect(result.messages).toHaveLength(5)
      expect(result.messages[0]._acquisitionId).toBeDefined()
      expect(result.messages[0]._acquiredAt).toBeDefined()
      expect(result.messages[0]._value.index).toBe(0)
    })

    it('should track acquired messages in in-flight state', async () => {
      const groupName = `share-track-${uniqueTestId()}`
      const topic = `share-topic-track-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'share-member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire some messages
      const acquireResponse = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'share-member-1',
            topic: topic,
            partition: 0,
            maxMessages: 3,
          }),
        })
      )

      const result = (await acquireResponse.json()) as {
        messages: Array<{ _offset: number; _acquisitionId: string }>
      }

      // Should have received messages
      expect(result.messages).toHaveLength(3)

      // Each message should have a unique acquisition ID
      const acquisitionIds = result.messages.map((m) => m._acquisitionId)
      expect(new Set(acquisitionIds).size).toBe(3)

      // Each acquisition ID should contain the member ID
      for (const acqId of acquisitionIds) {
        expect(acqId).toContain('share-member-1')
      }
    })
  })

  describe('Message Accept', () => {
    it('should accept messages', async () => {
      const groupName = `share-accept-${uniqueTestId()}`
      const topic = `share-topic-accept-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'share-member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire a message
      const acquireResponse = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'share-member-1',
            topic: topic,
            partition: 0,
            maxMessages: 1,
          }),
        })
      )

      const acquireResult = (await acquireResponse.json()) as {
        messages: Array<{ _acquisitionId: string }>
      }
      const acquisitionId = acquireResult.messages[0]._acquisitionId

      // Accept the message
      const acceptResponse = await group.fetch(
        new Request('http://consumer-group/accept', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquisitionId,
          }),
        })
      )

      expect(acceptResponse.ok).toBe(true)
      const acceptResult = (await acceptResponse.json()) as { success: boolean }
      expect(acceptResult.success).toBe(true)
    })

    it('should reject accept for unknown acquisition', async () => {
      const groupName = `share-accept-unknown-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Try to accept non-existent acquisition
      const acceptResponse = await group.fetch(
        new Request('http://consumer-group/accept', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: 'non-existent-acquisition-id',
          }),
        })
      )

      expect(acceptResponse.ok).toBe(false)
      expect(acceptResponse.status).toBe(500)
    })
  })

  describe('Message Release', () => {
    it('should release messages for retry', async () => {
      const groupName = `share-release-${uniqueTestId()}`
      const topic = `share-topic-release-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'share-member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire a message
      const acquireResponse = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'share-member-1',
            topic: topic,
            partition: 0,
            maxMessages: 1,
          }),
        })
      )

      const acquireResult = (await acquireResponse.json()) as {
        messages: Array<{ _acquisitionId: string }>
      }
      const acquisitionId = acquireResult.messages[0]._acquisitionId

      // Release the message
      const releaseResponse = await group.fetch(
        new Request('http://consumer-group/release', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquisitionId,
          }),
        })
      )

      expect(releaseResponse.ok).toBe(true)
      const releaseResult = (await releaseResponse.json()) as { success: boolean }
      expect(releaseResult.success).toBe(true)
    })

    it('should reject release for unknown acquisition', async () => {
      const groupName = `share-release-unknown-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const releaseResponse = await group.fetch(
        new Request('http://consumer-group/release', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: 'non-existent-acquisition-id',
          }),
        })
      )

      expect(releaseResponse.ok).toBe(false)
      expect(releaseResponse.status).toBe(500)
    })
  })

  describe('Message Reject to DLQ', () => {
    it('should reject messages to DLQ', async () => {
      const groupName = `share-reject-${uniqueTestId()}`
      const topic = `share-topic-reject-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'share-member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire a message
      const acquireResponse = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'share-member-1',
            topic: topic,
            partition: 0,
            maxMessages: 1,
          }),
        })
      )

      const acquireResult = (await acquireResponse.json()) as {
        messages: Array<{ _acquisitionId: string }>
      }
      const acquisitionId = acquireResult.messages[0]._acquisitionId

      // Reject the message
      const rejectResponse = await group.fetch(
        new Request('http://consumer-group/reject', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquisitionId,
          }),
        })
      )

      expect(rejectResponse.ok).toBe(true)
      const rejectResult = (await rejectResponse.json()) as { success: boolean }
      expect(rejectResult.success).toBe(true)
    })

    it('should reject unknown acquisition', async () => {
      const groupName = `share-reject-unknown-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      const rejectResponse = await group.fetch(
        new Request('http://consumer-group/reject', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: 'non-existent-acquisition-id',
          }),
        })
      )

      expect(rejectResponse.ok).toBe(false)
      expect(rejectResponse.status).toBe(500)
    })
  })

  describe('Multi-DO Coordination', () => {
    it('should coordinate between consumer group and partition DOs', async () => {
      const groupName = `share-coord-${uniqueTestId()}`
      const topic = `share-topic-coord-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Create partition with messages
      await setupPartitionWithMessages(topic, 0, 20)

      // Join group
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'coord-member',
            topics: [topic],
          }),
        })
      )

      // Acquire and process messages
      const acquireResponse = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'coord-member',
            topic: topic,
            partition: 0,
            maxMessages: 5,
          }),
        })
      )

      const result = (await acquireResponse.json()) as {
        messages: Array<{
          _offset: number
          _acquisitionId: string
          _value: { index: number }
        }>
      }

      expect(result.messages).toHaveLength(5)

      // Accept all messages
      for (const msg of result.messages) {
        await group.fetch(
          new Request('http://consumer-group/accept', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              acquisitionId: msg._acquisitionId,
            }),
          })
        )
      }

      // Next acquire should get next batch
      const acquireResponse2 = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'coord-member',
            topic: topic,
            partition: 0,
            maxMessages: 5,
          }),
        })
      )

      const result2 = (await acquireResponse2.json()) as {
        messages: Array<{ _offset: number; _value: { index: number } }>
      }

      expect(result2.messages).toHaveLength(5)
      // Should be the next batch (indices 5-9)
      expect(result2.messages[0]._value.index).toBe(5)
    })
  })

  describe('Share Group Extended Operations', () => {
    it('should accept with member validation', async () => {
      const groupName = `share-member-val-${uniqueTestId()}`
      const topic = `share-topic-member-val-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire a message
      const acquireResponse = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
            topic: topic,
            partition: 0,
            maxMessages: 1,
          }),
        })
      )

      const acquireResult = (await acquireResponse.json()) as {
        messages: Array<{ _acquisitionId: string }>
      }
      const acquisitionId = acquireResult.messages[0]._acquisitionId

      // Accept with correct member should succeed
      const acceptResponse = await group.fetch(
        new Request('http://consumer-group/share/accept', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquisitionId,
            memberId: 'member-1',
          }),
        })
      )

      expect(acceptResponse.ok).toBe(true)
    })

    it('should reject accept from wrong member', async () => {
      const groupName = `share-wrong-member-${uniqueTestId()}`
      const topic = `share-topic-wrong-member-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire a message as member-1
      const acquireResponse = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
            topic: topic,
            partition: 0,
            maxMessages: 1,
          }),
        })
      )

      const acquireResult = (await acquireResponse.json()) as {
        messages: Array<{ _acquisitionId: string }>
      }
      const acquisitionId = acquireResult.messages[0]._acquisitionId

      // Accept with wrong member should fail
      const acceptResponse = await group.fetch(
        new Request('http://consumer-group/share/accept', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquisitionId,
            memberId: 'member-2',
          }),
        })
      )

      expect(acceptResponse.ok).toBe(false)
      expect(acceptResponse.status).toBe(500)
      const errorResult = (await acceptResponse.json()) as { error: string }
      expect(errorResult.error).toBe('Message not acquired by this client')
    })

    it('should release all messages for a member', async () => {
      const groupName = `share-release-all-${uniqueTestId()}`
      const topic = `share-topic-release-all-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire multiple messages
      await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
            topic: topic,
            partition: 0,
            maxMessages: 5,
          }),
        })
      )

      // Release all for member
      const releaseAllResponse = await group.fetch(
        new Request('http://consumer-group/share/release-all', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
          }),
        })
      )

      expect(releaseAllResponse.ok).toBe(true)
      const result = (await releaseAllResponse.json()) as { success: boolean }
      expect(result.success).toBe(true)
    })

    it('should get share group state', async () => {
      const groupName = `share-state-${uniqueTestId()}`
      const topic = `share-topic-state-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire some messages
      await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
            topic: topic,
            partition: 0,
            maxMessages: 3,
          }),
        })
      )

      // Get state
      const stateResponse = await group.fetch(
        new Request('http://consumer-group/share/state')
      )

      expect(stateResponse.ok).toBe(true)
      const state = (await stateResponse.json()) as {
        inFlight: number
        trackedMessages: number
        acquisitionTimeout: number
      }

      expect(state.inFlight).toBe(3)
      expect(state.acquisitionTimeout).toBe(30000) // Default timeout
    })

    it('should set acquisition timeout', async () => {
      const groupName = `share-timeout-set-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Initialize group
      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: ['test'],
          }),
        })
      )

      // Set timeout
      const setTimeoutResponse = await group.fetch(
        new Request('http://consumer-group/share/set-timeout', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            timeout: 5000,
          }),
        })
      )

      expect(setTimeoutResponse.ok).toBe(true)

      // Verify timeout was set
      const stateResponse = await group.fetch(
        new Request('http://consumer-group/share/state')
      )
      const state = (await stateResponse.json()) as { acquisitionTimeout: number }
      expect(state.acquisitionTimeout).toBe(5000)
    })

    it('should reject with error reason', async () => {
      const groupName = `share-reject-error-${uniqueTestId()}`
      const topic = `share-topic-reject-error-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)

      await group.fetch(
        new Request('http://consumer-group/join', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            groupId: groupName,
            memberId: 'member-1',
            topics: [topic],
          }),
        })
      )

      // Acquire a message
      const acquireResponse = await group.fetch(
        new Request('http://consumer-group/acquire', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            memberId: 'member-1',
            topic: topic,
            partition: 0,
            maxMessages: 1,
          }),
        })
      )

      const acquireResult = (await acquireResponse.json()) as {
        messages: Array<{ _acquisitionId: string }>
      }
      const acquisitionId = acquireResult.messages[0]._acquisitionId

      // Reject with error reason
      const rejectResponse = await group.fetch(
        new Request('http://consumer-group/share/reject', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquisitionId,
            memberId: 'member-1',
            error: 'Processing failed: invalid data format',
          }),
        })
      )

      expect(rejectResponse.ok).toBe(true)
      const result = (await rejectResponse.json()) as { success: boolean }
      expect(result.success).toBe(true)
    })
  })
})
