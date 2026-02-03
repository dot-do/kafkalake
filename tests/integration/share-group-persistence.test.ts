/**
 * Share Group Persistence Integration Tests
 *
 * Tests for share group state persistence via DO storage.
 * These tests verify that share group state survives DO restarts and migrations.
 *
 * TDD RED phase: These tests define the expected behavior for persistent share groups.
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

// Helper to set up a partition with messages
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

// Helper to join a consumer group
async function joinGroup(
  group: DurableObjectStub,
  groupName: string,
  memberId: string,
  topics: string[]
) {
  const response = await group.fetch(
    new Request('http://consumer-group/join', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: groupName, memberId, topics }),
    })
  )
  return response.json() as Promise<{
    generation: number
    memberId: string
    leaderId: string
    members: string[]
  }>
}

// Helper to acquire messages
async function acquireMessages(
  group: DurableObjectStub,
  memberId: string,
  topic: string,
  partition: number,
  maxMessages: number
) {
  const response = await group.fetch(
    new Request('http://consumer-group/acquire', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId, topic, partition, maxMessages }),
    })
  )
  return response.json() as Promise<{
    messages: Array<{
      _offset: number
      _acquisitionId: string
      _acquiredAt: number
      _value: unknown
    }>
  }>
}

// Helper to accept a message
async function acceptMessage(group: DurableObjectStub, acquisitionId: string) {
  const response = await group.fetch(
    new Request('http://consumer-group/accept', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ acquisitionId }),
    })
  )
  return response.json() as Promise<{ success: boolean }>
}

// Helper to get share group state
async function getShareGroupState(group: DurableObjectStub) {
  const response = await group.fetch(
    new Request('http://consumer-group/share/state')
  )
  return response.json() as Promise<{
    inFlight: number
    trackedMessages: number
    acquisitionTimeout: number
    releasedMessages: number
  }>
}

// Helper to set acquisition timeout
async function setAcquisitionTimeout(
  group: DurableObjectStub,
  timeout: number
) {
  const response = await group.fetch(
    new Request('http://consumer-group/share/set-timeout', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ timeout }),
    })
  )
  return response.json() as Promise<{ success: boolean }>
}

// Helper to check timeouts
async function checkTimeouts(group: DurableObjectStub) {
  const response = await group.fetch(
    new Request('http://consumer-group/share/check-timeouts', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
    })
  )
  return response.json() as Promise<{ released: number }>
}

// Helper to fetch committed offsets
async function fetchOffsets(group: DurableObjectStub, topics: string[]) {
  const response = await group.fetch(
    new Request(`http://consumer-group/offsets?topics=${topics.join(',')}`)
  )
  return response.json() as Promise<Record<string, Record<string, string>>>
}

describe('Share Group Persistence', () => {
  describe('State Persistence Across DO Restarts', () => {
    it('should persist share group state in DO storage', async () => {
      const groupName = `persist-state-${uniqueTestId()}`
      const topic = `persist-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire and accept some messages
      const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 5)
      expect(acquireResult.messages).toHaveLength(5)

      // Accept first 3 messages
      for (let i = 0; i < 3; i++) {
        await acceptMessage(group, acquireResult.messages[i]._acquisitionId)
      }

      // Get state before "restart"
      const stateBefore = await getShareGroupState(group)
      expect(stateBefore.inFlight).toBe(2) // 2 messages still in-flight

      // Simulate DO restart by getting a new stub
      // In the DO model, getting a new stub to the same ID simulates a restart
      // because the DO's memory is cleared but storage persists
      const groupAfterRestart = getConsumerGroupStub(groupName)

      // State should be restored from storage
      const stateAfter = await getShareGroupState(groupAfterRestart)
      expect(stateAfter.inFlight).toBe(2) // Should still have 2 in-flight
      expect(stateAfter.acquisitionTimeout).toBe(stateBefore.acquisitionTimeout)
    })

    it('should restore in-flight messages after DO restart', async () => {
      const groupName = `persist-inflight-${uniqueTestId()}`
      const topic = `persist-inflight-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire messages but don't acknowledge them
      const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 5)
      expect(acquireResult.messages).toHaveLength(5)

      // Store acquisition IDs for verification
      const acquisitionIds = acquireResult.messages.map((m) => m._acquisitionId)

      // Simulate DO restart
      const groupAfterRestart = getConsumerGroupStub(groupName)

      // Verify in-flight count is restored
      const stateAfter = await getShareGroupState(groupAfterRestart)
      expect(stateAfter.inFlight).toBe(5)

      // Should be able to accept the acquired messages using the same acquisition IDs
      const acceptResponse = await groupAfterRestart.fetch(
        new Request('http://consumer-group/accept', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ acquisitionId: acquisitionIds[0] }),
        })
      )

      expect(acceptResponse.ok).toBe(true)
      const acceptResult = (await acceptResponse.json()) as { success: boolean }
      expect(acceptResult.success).toBe(true)
    })

    it('should restore committed offsets after DO restart', async () => {
      const groupName = `persist-offsets-${uniqueTestId()}`
      const topic = `persist-offsets-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 20)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire and accept messages to advance the offset
      const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 10)
      for (const msg of acquireResult.messages) {
        await acceptMessage(group, msg._acquisitionId)
      }

      // Check committed offset before restart
      const offsetsBefore = await fetchOffsets(group, [topic])
      expect(parseInt(offsetsBefore[topic]['0'])).toBe(10)

      // Simulate DO restart
      const groupAfterRestart = getConsumerGroupStub(groupName)

      // Offsets should be restored
      const offsetsAfter = await fetchOffsets(groupAfterRestart, [topic])
      expect(parseInt(offsetsAfter[topic]['0'])).toBe(10)

      // Acquiring more messages should start from offset 10
      await joinGroup(groupAfterRestart, groupName, 'member-1', [topic])
      const nextAcquire = await acquireMessages(
        groupAfterRestart,
        'member-1',
        topic,
        0,
        5
      )

      // Should get messages starting from offset 10
      expect(nextAcquire.messages).toHaveLength(5)
      expect(nextAcquire.messages[0]._offset).toBe(10)
    })

    it('should maintain message state correctly after restart', async () => {
      const groupName = `persist-msg-state-${uniqueTestId()}`
      const topic = `persist-msg-state-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire messages
      const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 5)

      // Mix of operations: accept some, leave others in-flight
      await acceptMessage(group, acquireResult.messages[0]._acquisitionId)
      await acceptMessage(group, acquireResult.messages[1]._acquisitionId)
      // Leave messages 2, 3, 4 in-flight

      // Simulate restart
      const groupAfterRestart = getConsumerGroupStub(groupName)

      // Verify state
      const stateAfter = await getShareGroupState(groupAfterRestart)
      expect(stateAfter.inFlight).toBe(3) // 3 messages still in-flight

      // Should be able to accept remaining messages
      const acceptResponse = await groupAfterRestart.fetch(
        new Request('http://consumer-group/accept', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquireResult.messages[2]._acquisitionId,
          }),
        })
      )
      expect(acceptResponse.ok).toBe(true)

      // In-flight should now be 2
      const finalState = await getShareGroupState(groupAfterRestart)
      expect(finalState.inFlight).toBe(2)
    })
  })

  describe('In-Flight Messages Survival During DO Migration', () => {
    it('should preserve in-flight messages during simulated migration', async () => {
      const groupName = `migrate-inflight-${uniqueTestId()}`
      const topic = `migrate-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 20)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire messages
      const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 10)

      // Accept half
      for (let i = 0; i < 5; i++) {
        await acceptMessage(group, acquireResult.messages[i]._acquisitionId)
      }

      // Get state before migration
      const stateBefore = await getShareGroupState(group)
      expect(stateBefore.inFlight).toBe(5)

      // Simulate DO migration by getting a new stub (forces state reload)
      const migratedGroup = getConsumerGroupStub(groupName)

      // In-flight messages should be preserved
      const stateAfter = await getShareGroupState(migratedGroup)
      expect(stateAfter.inFlight).toBe(5)

      // Should be able to continue processing the in-flight messages
      for (let i = 5; i < 10; i++) {
        const acceptResponse = await migratedGroup.fetch(
          new Request('http://consumer-group/accept', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              acquisitionId: acquireResult.messages[i]._acquisitionId,
            }),
          })
        )
        expect(acceptResponse.ok).toBe(true)
      }

      // All messages should now be processed
      const finalState = await getShareGroupState(migratedGroup)
      expect(finalState.inFlight).toBe(0)
    })

    it('should handle member reconnection after migration', async () => {
      const groupName = `migrate-reconnect-${uniqueTestId()}`
      const topic = `migrate-reconnect-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire messages
      const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 5)

      // Simulate migration
      const migratedGroup = getConsumerGroupStub(groupName)

      // Member rejoins after migration
      await joinGroup(migratedGroup, groupName, 'member-1', [topic])

      // Should still have access to in-flight messages
      const state = await getShareGroupState(migratedGroup)
      expect(state.inFlight).toBe(5)

      // Can accept messages
      for (const msg of acquireResult.messages) {
        const acceptResponse = await migratedGroup.fetch(
          new Request('http://consumer-group/share/accept', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              acquisitionId: msg._acquisitionId,
              memberId: 'member-1',
            }),
          })
        )
        expect(acceptResponse.ok).toBe(true)
      }
    })
  })

  describe('Acquisition Timeout via DO Alarm', () => {
    it('should schedule alarm for acquisition timeout', async () => {
      const groupName = `alarm-schedule-${uniqueTestId()}`
      const topic = `alarm-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Set a short timeout
      await setAcquisitionTimeout(group, 1000) // 1 second

      // Acquire messages
      await acquireMessages(group, 'member-1', topic, 0, 5)

      // Verify state
      const state = await getShareGroupState(group)
      expect(state.inFlight).toBe(5)
      expect(state.acquisitionTimeout).toBe(1000)

      // Wait for timeout period (in real implementation, alarm would trigger)
      await new Promise((resolve) => setTimeout(resolve, 1500))

      // After alarm triggers, messages should be released
      // Use check-timeouts endpoint to simulate alarm behavior
      // The alarm might have already triggered, so we call checkTimeouts to ensure completion
      await checkTimeouts(group)

      // In-flight should be 0 after timeout (either by alarm or explicit check)
      const stateAfter = await getShareGroupState(group)
      expect(stateAfter.inFlight).toBe(0)
      // Released messages should be 5
      expect(stateAfter.releasedMessages).toBe(5)

      // Check that messages are in released state by trying to acquire them
      await joinGroup(group, groupName, 'member-2', [topic])
      const reacquired = await acquireMessages(group, 'member-2', topic, 0, 5)
      // Should be able to reacquire the released messages
      expect(reacquired.messages).toHaveLength(5)
      expect(reacquired.messages[0]._offset).toBe(0)
    })

    it('should release timed-out messages for redelivery', async () => {
      const groupName = `alarm-release-${uniqueTestId()}`
      const topic = `alarm-release-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])
      await setAcquisitionTimeout(group, 500)

      // Member 1 acquires but doesn't process
      const acquireResult1 = await acquireMessages(group, 'member-1', topic, 0, 3)
      expect(acquireResult1.messages).toHaveLength(3)

      // Wait for timeout
      await new Promise((resolve) => setTimeout(resolve, 600))

      // Check timeouts (simulates alarm trigger)
      await checkTimeouts(group)

      // Messages should now be available for redelivery to member 2
      await joinGroup(group, groupName, 'member-2', [topic])
      const acquireResult2 = await acquireMessages(group, 'member-2', topic, 0, 3)

      // Member 2 should get the same messages (they were released)
      expect(acquireResult2.messages).toHaveLength(3)
      // Same offsets should be available
      expect(acquireResult2.messages[0]._offset).toBe(0)
    })

    it('should auto-reject after max delivery attempts', async () => {
      const groupName = `alarm-max-attempts-${uniqueTestId()}`
      const topic = `alarm-max-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])
      await setAcquisitionTimeout(group, 200)

      // Acquire and let timeout repeatedly (5 times = max attempts)
      for (let attempt = 0; attempt < 5; attempt++) {
        const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 1)
        if (acquireResult.messages.length === 0) break

        // Wait for timeout
        await new Promise((resolve) => setTimeout(resolve, 300))
        await checkTimeouts(group)
      }

      // After max attempts, message should be rejected (not available for redelivery)
      const finalAcquire = await acquireMessages(group, 'member-1', topic, 0, 1)

      // The first message should no longer be available (rejected to DLQ)
      // Next message should be offset 1
      expect(finalAcquire.messages.length > 0 ? finalAcquire.messages[0]._offset : 1).toBeGreaterThanOrEqual(1)
    })

    it('should reschedule alarm for remaining in-flight messages', async () => {
      const groupName = `alarm-reschedule-${uniqueTestId()}`
      const topic = `alarm-reschedule-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])
      await setAcquisitionTimeout(group, 1000) // 1 second timeout

      // Acquire first batch
      const batch1 = await acquireMessages(group, 'member-1', topic, 0, 2)

      // Accept first batch immediately
      for (const msg of batch1.messages) {
        await acceptMessage(group, msg._acquisitionId)
      }

      // Acquire second batch (these will timeout)
      const batch2 = await acquireMessages(group, 'member-1', topic, 0, 2)

      // Verify batch2 is in-flight
      const stateMid = await getShareGroupState(group)
      expect(stateMid.inFlight).toBe(2)

      // Wait for timeout
      await new Promise((resolve) => setTimeout(resolve, 1200))
      await checkTimeouts(group)

      // Now batch2 should be released (available for redelivery)
      const stateAfter = await getShareGroupState(group)
      expect(stateAfter.inFlight).toBe(0)

      // Verify messages are available for redelivery
      await joinGroup(group, groupName, 'member-2', [topic])
      const reacquired = await acquireMessages(group, 'member-2', topic, 0, 2)
      expect(reacquired.messages).toHaveLength(2)
    })

    it('should persist acquisition timeout setting', async () => {
      const groupName = `alarm-persist-timeout-${uniqueTestId()}`
      const topic = `alarm-persist-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await joinGroup(group, groupName, 'member-1', [topic])
      await setAcquisitionTimeout(group, 15000)

      // Verify it was set
      const stateBefore = await getShareGroupState(group)
      expect(stateBefore.acquisitionTimeout).toBe(15000)

      // Simulate restart
      const groupAfterRestart = getConsumerGroupStub(groupName)

      // Timeout setting should persist
      const stateAfter = await getShareGroupState(groupAfterRestart)
      expect(stateAfter.acquisitionTimeout).toBe(15000)
    })
  })

  describe('Message State Restoration', () => {
    it('should correctly restore acquired state', async () => {
      const groupName = `restore-acquired-${uniqueTestId()}`
      const topic = `restore-acquired-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire messages
      const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 5)

      // Simulate restart
      const groupAfterRestart = getConsumerGroupStub(groupName)

      // All messages should still be in acquired state
      const state = await getShareGroupState(groupAfterRestart)
      expect(state.inFlight).toBe(5)

      // Each message should be associated with the correct member
      // Verify by trying to accept as wrong member (should fail)
      const wrongMemberAccept = await groupAfterRestart.fetch(
        new Request('http://consumer-group/share/accept', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquireResult.messages[0]._acquisitionId,
            memberId: 'wrong-member',
          }),
        })
      )
      expect(wrongMemberAccept.ok).toBe(false)

      // Correct member should succeed
      await joinGroup(groupAfterRestart, groupName, 'member-1', [topic])
      const correctMemberAccept = await groupAfterRestart.fetch(
        new Request('http://consumer-group/share/accept', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquireResult.messages[0]._acquisitionId,
            memberId: 'member-1',
          }),
        })
      )
      expect(correctMemberAccept.ok).toBe(true)
    })

    it('should restore message metadata correctly', async () => {
      const groupName = `restore-metadata-${uniqueTestId()}`
      const topic = `restore-metadata-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire messages and note their metadata
      const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 5)
      const originalMessages = acquireResult.messages

      // Simulate restart
      const groupAfterRestart = getConsumerGroupStub(groupName)
      await joinGroup(groupAfterRestart, groupName, 'member-1', [topic])

      // Accept and verify the message was tracked correctly
      for (const msg of originalMessages) {
        const acceptResponse = await groupAfterRestart.fetch(
          new Request('http://consumer-group/share/accept', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              acquisitionId: msg._acquisitionId,
              memberId: 'member-1',
            }),
          })
        )
        expect(acceptResponse.ok).toBe(true)
      }

      // Verify all messages were processed - offset should have advanced
      const offsets = await fetchOffsets(groupAfterRestart, [topic])
      expect(parseInt(offsets[topic]['0'])).toBe(5)
    })

    it('should handle mixed message states after restart', async () => {
      const groupName = `restore-mixed-${uniqueTestId()}`
      const topic = `restore-mixed-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire messages
      const batch1 = await acquireMessages(group, 'member-1', topic, 0, 4)

      // Process differently: accept first, release second
      await acceptMessage(group, batch1.messages[0]._acquisitionId)

      await group.fetch(
        new Request('http://consumer-group/share/release', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: batch1.messages[1]._acquisitionId,
            memberId: 'member-1',
          }),
        })
      )

      // Reject third
      await group.fetch(
        new Request('http://consumer-group/share/reject', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: batch1.messages[2]._acquisitionId,
            memberId: 'member-1',
            error: 'Test rejection',
          }),
        })
      )

      // Fourth still in-flight

      // Simulate restart
      const groupAfterRestart = getConsumerGroupStub(groupName)

      // Only fourth message should be in-flight
      const state = await getShareGroupState(groupAfterRestart)
      expect(state.inFlight).toBe(1)

      // Released message should be available for reacquire
      await joinGroup(groupAfterRestart, groupName, 'member-1', [topic])
      const reacquire = await acquireMessages(groupAfterRestart, 'member-1', topic, 0, 5)

      // Should get at least the released message (offset 1) plus any more
      const offsets = reacquire.messages.map((m) => m._offset)
      expect(offsets).toContain(1) // The released message
    })

    it('should persist error reasons for rejected messages', async () => {
      const groupName = `restore-error-${uniqueTestId()}`
      const topic = `restore-error-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'member-1', [topic])

      // Acquire and reject with error
      const acquireResult = await acquireMessages(group, 'member-1', topic, 0, 1)
      const errorMessage = 'Schema validation failed: missing required field'

      await group.fetch(
        new Request('http://consumer-group/share/reject', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            acquisitionId: acquireResult.messages[0]._acquisitionId,
            memberId: 'member-1',
            error: errorMessage,
          }),
        })
      )

      // Simulate restart - this tests that the rejection was persisted
      const groupAfterRestart = getConsumerGroupStub(groupName)

      // Message should not be available for reacquire (was rejected)
      await joinGroup(groupAfterRestart, groupName, 'member-1', [topic])
      const reacquire = await acquireMessages(groupAfterRestart, 'member-1', topic, 0, 1)

      // Should get the next message, not the rejected one
      expect(reacquire.messages[0]._offset).toBe(1)
    })
  })

  describe('Multi-Consumer State Consistency', () => {
    it('should maintain consistent state with multiple consumers', async () => {
      const groupName = `multi-consumer-${uniqueTestId()}`
      const topic = `multi-consumer-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 20)

      // Two consumers join
      await joinGroup(group, groupName, 'consumer-1', [topic])
      await joinGroup(group, groupName, 'consumer-2', [topic])

      // Each acquires messages
      const c1Messages = await acquireMessages(group, 'consumer-1', topic, 0, 5)
      const c2Messages = await acquireMessages(group, 'consumer-2', topic, 0, 5)

      // Verify no overlap
      const c1Offsets = new Set(c1Messages.messages.map((m) => m._offset))
      const c2Offsets = new Set(c2Messages.messages.map((m) => m._offset))
      for (const offset of c1Offsets) {
        expect(c2Offsets.has(offset)).toBe(false)
      }

      // Consumer 1 processes their messages
      for (const msg of c1Messages.messages) {
        await group.fetch(
          new Request('http://consumer-group/share/accept', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              acquisitionId: msg._acquisitionId,
              memberId: 'consumer-1',
            }),
          })
        )
      }

      // Simulate restart
      const groupAfterRestart = getConsumerGroupStub(groupName)

      // Consumer 2 should still have their messages in-flight
      const state = await getShareGroupState(groupAfterRestart)
      expect(state.inFlight).toBe(5) // Only consumer-2's messages

      // Consumer 2 rejoins and processes
      await joinGroup(groupAfterRestart, groupName, 'consumer-2', [topic])
      for (const msg of c2Messages.messages) {
        const acceptResponse = await groupAfterRestart.fetch(
          new Request('http://consumer-group/share/accept', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              acquisitionId: msg._acquisitionId,
              memberId: 'consumer-2',
            }),
          })
        )
        expect(acceptResponse.ok).toBe(true)
      }

      // All messages processed
      const finalState = await getShareGroupState(groupAfterRestart)
      expect(finalState.inFlight).toBe(0)
    })

    it('should handle consumer failure and recovery', async () => {
      const groupName = `consumer-failure-${uniqueTestId()}`
      const topic = `consumer-failure-topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setupPartitionWithMessages(topic, 0, 10)
      await joinGroup(group, groupName, 'failing-consumer', [topic])
      await setAcquisitionTimeout(group, 500)

      // Consumer acquires messages then "fails" (doesn't process)
      const failedAcquire = await acquireMessages(
        group,
        'failing-consumer',
        topic,
        0,
        5
      )

      // Wait for timeout
      await new Promise((resolve) => setTimeout(resolve, 600))
      await checkTimeouts(group)

      // New consumer joins and picks up the work
      await joinGroup(group, groupName, 'recovery-consumer', [topic])
      const recoveryAcquire = await acquireMessages(
        group,
        'recovery-consumer',
        topic,
        0,
        5
      )

      // Should get the same messages that timed out
      expect(recoveryAcquire.messages).toHaveLength(5)
      expect(recoveryAcquire.messages[0]._offset).toBe(0)
    })
  })
})
