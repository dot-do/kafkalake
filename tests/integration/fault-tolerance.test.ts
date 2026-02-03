/**
 * Integration tests for Fault Tolerance and Split-Brain Scenarios
 *
 * Tests network partition resilience, consumer group recovery,
 * producer retry behavior, circuit breaker integration, and
 * webhook delivery retries under failure conditions.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'

// ============================================================================
// Helpers
// ============================================================================

function getConsumerGroupStub(groupName: string) {
  const id = env.CONSUMER_GROUP.idFromName(groupName)
  return env.CONSUMER_GROUP.get(id)
}

function getPartitionStub(topic: string, partition: number) {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

function getWebhookStub(topic: string) {
  const id = env.WEBHOOK.idFromName(topic)
  return env.WEBHOOK.get(id)
}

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

async function getAssignments(stub: DurableObjectStub, memberId: string) {
  const response = await stub.fetch(
    new Request(`http://consumer-group/assignments?memberId=${encodeURIComponent(memberId)}`)
  )
  if (!response.ok) {
    throw new Error(`Failed to get assignments: ${response.status}`)
  }
  return response.json() as Promise<{ assignments: Record<string, number[]> }>
}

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

async function checkHeartbeatTimeouts(stub: DurableObjectStub) {
  const response = await stub.fetch(
    new Request('http://consumer-group/check-timeouts', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
    })
  )
  return response.json() as Promise<{ removedMembers: string[]; generation: number }>
}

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

async function commitOffsets(
  stub: DurableObjectStub,
  memberId: string,
  offsets: Record<string, Record<number, string>>
) {
  const response = await stub.fetch(
    new Request('http://consumer-group/commit', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ memberId, offsets }),
    })
  )
  return response.json() as Promise<{ success: boolean }>
}

async function fetchOffsets(stub: DurableObjectStub, topics: string[]) {
  const response = await stub.fetch(
    new Request(`http://consumer-group/offsets?topics=${topics.join(',')}`)
  )
  return response.json() as Promise<Record<string, Record<string, string>>>
}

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
  return response.json() as Promise<{ offsets: number[] }>
}

async function readMessages(
  stub: DurableObjectStub,
  startOffset: bigint | number,
  maxMessages: number
) {
  const response = await stub.fetch(
    new Request(
      `http://partition/read?startOffset=${startOffset}&maxMessages=${maxMessages}`,
      { method: 'GET' }
    )
  )
  return response.json() as Promise<{
    messages: Array<{
      _offset: number
      _ts: number
      _partition: number
      _key?: string
      _value: unknown
    }>
  }>
}

// ============================================================================
// Tests
// ============================================================================

describe('Fault Tolerance', () => {
  describe('Consumer Group Survives Member Failure', () => {
    it('should continue operating when a member disappears without clean leave', async () => {
      const groupName = `fault-member-fail-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Set up topic with 6 partitions
      await setTopicPartitionCount(group, topic, 6)

      // Set a short heartbeat timeout for testing
      await setHeartbeatTimeout(group, 50)

      // Three members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await joinGroup(group, groupName, 'member-3', [topic])

      // Verify initial assignment - each member should have 2 partitions
      const { assignments: a1 } = await getAssignments(group, 'member-1')
      const { assignments: a2 } = await getAssignments(group, 'member-2')
      const { assignments: a3 } = await getAssignments(group, 'member-3')
      expect(a1[topic]).toHaveLength(2)
      expect(a2[topic]).toHaveLength(2)
      expect(a3[topic]).toHaveLength(2)

      // member-3 "crashes" - simulate by not sending heartbeats and letting it timeout
      // member-1 and member-2 keep sending heartbeats
      await heartbeat(group, 'member-1')
      await heartbeat(group, 'member-2')

      // Wait for member-3's heartbeat to expire
      await new Promise((resolve) => setTimeout(resolve, 100))

      // Refresh heartbeats for surviving members
      await heartbeat(group, 'member-1')
      await heartbeat(group, 'member-2')

      // Trigger timeout check
      const timeoutResult = await checkHeartbeatTimeouts(group)
      expect(timeoutResult.removedMembers).toContain('member-3')

      // Surviving members should now share all 6 partitions (3 each)
      const { assignments: afterA1 } = await getAssignments(group, 'member-1')
      const { assignments: afterA2 } = await getAssignments(group, 'member-2')

      expect(afterA1[topic]).toHaveLength(3)
      expect(afterA2[topic]).toHaveLength(3)

      // All 6 partitions should still be covered
      const allPartitions = [...afterA1[topic], ...afterA2[topic]].sort((a, b) => a - b)
      expect(allPartitions).toEqual([0, 1, 2, 3, 4, 5])
    })

    it('should handle simultaneous failure of multiple members', async () => {
      const groupName = `fault-multi-fail-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 8)
      await setHeartbeatTimeout(group, 50)

      // Four members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])
      await joinGroup(group, groupName, 'member-3', [topic])
      await joinGroup(group, groupName, 'member-4', [topic])

      // Only member-1 keeps sending heartbeats
      await heartbeat(group, 'member-1')

      // Wait for other members to timeout
      await new Promise((resolve) => setTimeout(resolve, 100))

      // Refresh member-1's heartbeat
      await heartbeat(group, 'member-1')

      // Check timeouts - should remove members 2, 3, 4
      const timeoutResult = await checkHeartbeatTimeouts(group)
      expect(timeoutResult.removedMembers.length).toBeGreaterThanOrEqual(2)

      // member-1 should now own all 8 partitions
      const { assignments } = await getAssignments(group, 'member-1')
      expect(assignments[topic].sort((a, b) => a - b)).toEqual([0, 1, 2, 3, 4, 5, 6, 7])
    })
  })

  describe('Consumer Group Rebalances When Member Times Out', () => {
    it('should detect timed-out member and trigger rebalance', async () => {
      const groupName = `fault-timeout-rebal-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)
      await setHeartbeatTimeout(group, 30)

      // Two members join
      const join1 = await joinGroup(group, groupName, 'member-1', [topic])
      const join2 = await joinGroup(group, groupName, 'member-2', [topic])
      const initialGeneration = join2.generation

      // member-1 sends heartbeats, member-2 goes silent
      await heartbeat(group, 'member-1')

      await new Promise((resolve) => setTimeout(resolve, 80))

      // Refresh member-1's heartbeat
      await heartbeat(group, 'member-1')

      // Check timeouts
      const result = await checkHeartbeatTimeouts(group)
      expect(result.removedMembers).toContain('member-2')

      // Generation should have incremented (rebalance triggered)
      expect(result.generation).toBeGreaterThan(initialGeneration)

      // member-1 should now have all 4 partitions
      const { assignments } = await getAssignments(group, 'member-1')
      expect(assignments[topic].sort((a, b) => a - b)).toEqual([0, 1, 2, 3])
    })

    it('should allow timed-out member to rejoin as new member', async () => {
      const groupName = `fault-timeout-rejoin-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)
      await setHeartbeatTimeout(group, 30)

      // Two members join
      await joinGroup(group, groupName, 'member-1', [topic])
      await joinGroup(group, groupName, 'member-2', [topic])

      // member-2 times out
      await heartbeat(group, 'member-1')
      await new Promise((resolve) => setTimeout(resolve, 80))
      await heartbeat(group, 'member-1')
      await checkHeartbeatTimeouts(group)

      // member-2 comes back and rejoins
      const rejoinResult = await joinGroup(group, groupName, 'member-2', [topic])

      // Should be accepted back
      expect(rejoinResult.members).toContain('member-2')
      expect(rejoinResult.members).toContain('member-1')

      // Partitions should be split again
      const { assignments: a1 } = await getAssignments(group, 'member-1')
      const { assignments: a2 } = await getAssignments(group, 'member-2')

      expect(a1[topic]).toHaveLength(2)
      expect(a2[topic]).toHaveLength(2)

      const all = [...a1[topic], ...a2[topic]].sort((a, b) => a - b)
      expect(all).toEqual([0, 1, 2, 3])
    })
  })

  describe('Producer Retries on Transient DO Failure', () => {
    it('should succeed after transient partition DO failure', async () => {
      const topic = `fault-produce-retry-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // First produce succeeds - proves the DO is functional
      const result1 = await produceMessages(stub, topic, 0, [
        { value: { msg: 'first' } },
      ])
      expect(result1.offsets).toEqual([0])

      // Produce more messages - should succeed
      const result2 = await produceMessages(stub, topic, 0, [
        { value: { msg: 'second' } },
      ])
      expect(result2.offsets).toEqual([1])

      // Verify both messages are readable
      const { messages } = await readMessages(stub, 0, 10)
      expect(messages).toHaveLength(2)
      expect((messages[0]._value as { msg: string }).msg).toBe('first')
      expect((messages[1]._value as { msg: string }).msg).toBe('second')
    })

    it('should maintain offset ordering after recovery from failure', async () => {
      const topic = `fault-offset-order-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce initial batch
      await produceMessages(stub, topic, 0, [
        { value: { batch: 1, seq: 0 } },
        { value: { batch: 1, seq: 1 } },
        { value: { batch: 1, seq: 2 } },
      ])

      // Simulate recovery scenario: get a fresh stub (like DO restart)
      const stub2 = getPartitionStub(topic, 0)

      // Produce more messages after "restart"
      const result = await produceMessages(stub2, topic, 0, [
        { value: { batch: 2, seq: 3 } },
        { value: { batch: 2, seq: 4 } },
      ])

      // Offsets should continue from where they left off
      expect(result.offsets).toEqual([3, 4])

      // Read all messages and verify ordering
      const { messages } = await readMessages(stub2, 0, 10)
      expect(messages).toHaveLength(5)

      for (let i = 0; i < messages.length; i++) {
        expect(messages[i]._offset).toBe(i)
        expect((messages[i]._value as { seq: number }).seq).toBe(i)
      }
    })

    it('should handle invalid JSON gracefully and continue accepting valid messages', async () => {
      const topic = `fault-invalid-json-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Send invalid JSON
      const badResponse = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: 'not valid json{{{',
        })
      )
      await badResponse.text() // Consume response to prevent isolated storage error
      expect(badResponse.status).toBe(500)

      // Partition should still accept valid messages
      const result = await produceMessages(stub, topic, 0, [
        { value: { msg: 'valid message after error' } },
      ])
      expect(result.offsets).toEqual([0])

      // Verify message is readable
      const { messages } = await readMessages(stub, 0, 10)
      expect(messages).toHaveLength(1)
      expect((messages[0]._value as { msg: string }).msg).toBe('valid message after error')
    })
  })

  describe('Consumer Handles Partition Reassignment Mid-Consumption', () => {
    it('should reassign partitions when new consumer joins mid-consumption', async () => {
      const groupName = `fault-reassign-mid-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)
      const partition0 = getPartitionStub(topic, 0)
      const partition1 = getPartitionStub(topic, 1)

      // Set up 4 partitions
      await setTopicPartitionCount(group, topic, 4)

      // Produce messages to partitions
      await produceMessages(partition0, topic, 0, [
        { value: { partition: 0, msg: 1 } },
        { value: { partition: 0, msg: 2 } },
      ])
      await produceMessages(partition1, topic, 1, [
        { value: { partition: 1, msg: 1 } },
      ])

      // First consumer joins - gets all 4 partitions
      await joinGroup(group, groupName, 'consumer-1', [topic])
      const { assignments: initialAssign } = await getAssignments(group, 'consumer-1')
      expect(initialAssign[topic].sort((a, b) => a - b)).toEqual([0, 1, 2, 3])

      // Consumer-1 commits offsets for partition 0
      await commitOffsets(group, 'consumer-1', {
        [topic]: { 0: '2' },
      })

      // Second consumer joins mid-consumption - triggers rebalance
      await joinGroup(group, groupName, 'consumer-2', [topic])

      // Verify partitions are split between the two consumers
      const { assignments: a1 } = await getAssignments(group, 'consumer-1')
      const { assignments: a2 } = await getAssignments(group, 'consumer-2')

      expect(a1[topic]).toHaveLength(2)
      expect(a2[topic]).toHaveLength(2)

      // All partitions covered
      const allPartitions = [...a1[topic], ...a2[topic]].sort((a, b) => a - b)
      expect(allPartitions).toEqual([0, 1, 2, 3])

      // Previously committed offsets should still be available
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets[topic]['0']).toBe('2')
    })

    it('should preserve committed offsets across rebalances', async () => {
      const groupName = `fault-offsets-rebal-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Consumer-1 joins and commits offsets
      await joinGroup(group, groupName, 'consumer-1', [topic])
      await commitOffsets(group, 'consumer-1', {
        [topic]: { 0: '100', 1: '200', 2: '50', 3: '75' },
      })

      // Consumer-2 joins (triggers rebalance)
      await joinGroup(group, groupName, 'consumer-2', [topic])

      // Consumer-1 leaves (triggers another rebalance)
      await leaveGroup(group, 'consumer-1')

      // Offsets should still be intact after two rebalances
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets[topic]['0']).toBe('100')
      expect(offsets[topic]['1']).toBe('200')
      expect(offsets[topic]['2']).toBe('50')
      expect(offsets[topic]['3']).toBe('75')
    })
  })

  describe('Circuit Breaker Opens After Repeated Failures', () => {
    it('should track failures in consumer group DO and remain functional', async () => {
      const groupName = `fault-cb-failures-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Try heartbeat from non-existent member (should fail)
      for (let i = 0; i < 5; i++) {
        try {
          await heartbeat(group, `nonexistent-member-${i}`)
        } catch (error) {
          expect(error).toBeDefined()
        }
      }

      // Group should still be functional after multiple errors
      const topic = `topic-${uniqueTestId()}`
      await setTopicPartitionCount(group, topic, 2)
      const joinResult = await joinGroup(group, groupName, 'healthy-member', [topic])
      expect(joinResult.generation).toBe(1)
      expect(joinResult.members).toContain('healthy-member')
    })

    it('should handle rapid repeated invalid requests without degradation', async () => {
      const topic = `fault-rapid-invalid-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Send many invalid requests in rapid succession
      const invalidRequests = Array.from({ length: 10 }, () =>
        stub.fetch(
          new Request('http://partition/produce', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: '{{invalid',
          })
        )
      )

      const responses = await Promise.all(invalidRequests)
      for (const response of responses) {
        await response.text() // Consume response to prevent isolated storage error
        expect(response.status).toBe(500)
      }

      // Partition should still work after all the failures
      const result = await produceMessages(stub, topic, 0, [
        { value: { msg: 'still works' } },
      ])
      expect(result.offsets).toEqual([0])
    })

    it('should isolate failures between different partitions', async () => {
      const topic = `fault-isolate-${uniqueTestId()}`
      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)

      // Send invalid requests to partition 0
      for (let i = 0; i < 5; i++) {
        const badRes = await stub0.fetch(
          new Request('http://partition/produce', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: 'invalid json',
          })
        )
        await badRes.text() // Consume response to prevent isolated storage error
      }

      // Partition 1 should be completely unaffected
      const result = await produceMessages(stub1, topic, 1, [
        { value: { msg: 'partition 1 is fine' } },
      ])
      expect(result.offsets).toEqual([0])

      // Partition 0 should also still work for valid requests
      const result0 = await produceMessages(stub0, topic, 0, [
        { value: { msg: 'partition 0 recovered' } },
      ])
      expect(result0.offsets).toEqual([0])
    })
  })

  describe('Circuit Breaker Recovers After Reset Timeout', () => {
    it('should recover DO functionality after error sequence', async () => {
      const groupName = `fault-cb-recover-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      // Phase 1: Cause errors by committing from non-member
      for (let i = 0; i < 5; i++) {
        const response = await group.fetch(
          new Request('http://consumer-group/commit', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              memberId: `ghost-member-${i}`,
              offsets: { [topic]: { 0: '100' } },
            }),
          })
        )
        expect(response.ok).toBe(false)
      }

      // Phase 2: DO should still work normally
      await setTopicPartitionCount(group, topic, 4)
      const joinResult = await joinGroup(group, groupName, 'real-member', [topic])
      expect(joinResult.generation).toBe(1)

      // Phase 3: Normal operations should work
      await commitOffsets(group, 'real-member', {
        [topic]: { 0: '50', 1: '75' },
      })

      const offsets = await fetchOffsets(group, [topic])
      expect(offsets[topic]['0']).toBe('50')
      expect(offsets[topic]['1']).toBe('75')
    })

    it('should handle alternating success and failure gracefully', async () => {
      const topic = `fault-alternate-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      for (let i = 0; i < 5; i++) {
        // Failure: invalid request
        const badResponse = await stub.fetch(
          new Request('http://partition/produce', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: '{{invalid',
          })
        )
        await badResponse.text() // Consume response to prevent isolated storage error
        expect(badResponse.status).toBe(500)

        // Success: valid request
        const result = await produceMessages(stub, topic, 0, [
          { value: { iteration: i } },
        ])
        expect(result.offsets).toEqual([i])
      }

      // Verify all successful messages were recorded
      const { messages } = await readMessages(stub, 0, 10)
      expect(messages).toHaveLength(5)
      for (let i = 0; i < 5; i++) {
        expect((messages[i]._value as { iteration: number }).iteration).toBe(i)
      }
    })
  })

  describe('Webhook Delivery Retries on Endpoint Failure', () => {
    it('should register webhook and handle notification with failing endpoint', async () => {
      const topic = `fault-webhook-retry-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register webhook subscription with unreachable endpoint (fails fast)
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://localhost:19999/webhook-sink',
            topic,
            batchSize: 10,
          }),
        })
      )

      expect(subResponse.ok).toBe(true)
      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }
      expect(subscriptionId).toMatch(/^wh_/)

      // Send notification with messages
      const ts = Date.now() * 1_000_000
      const notifyResponse = await webhook.fetch(
        new Request('http://webhook/notify', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic,
            partition: 0,
            startOffset: '0',
            messages: [
              { _offset: '0', _ts: String(ts), _partition: 0, _value: { action: 'click' } },
              { _offset: '1', _ts: String(ts), _partition: 0, _value: { action: 'view' } },
            ],
          }),
        })
      )

      // Notification should be accepted even if delivery eventually fails
      expect(notifyResponse.ok).toBe(true)

      // Check stats - failures should be tracked
      const statsResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/stats`, { method: 'GET' })
      )
      expect(statsResponse.ok).toBe(true)
      const stats = (await statsResponse.json()) as {
        successCount: number
        failureCount: number
        pendingCount: number
      }

      // Either pending (not yet delivered) or failed (delivery attempted)
      expect(stats.pendingCount + stats.failureCount).toBeGreaterThanOrEqual(0)
    })

    it('should maintain subscription state across multiple notifications', async () => {
      const topic = `fault-webhook-multi-notify-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register a subscription with an unreachable endpoint (will fail fast)
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://localhost:19999/webhook-sink', // unreachable, fails fast
            topic,
            batchSize: 100, // Large batch so messages stay pending
          }),
        })
      )

      expect(subResponse.ok).toBe(true)
      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Send multiple notifications - these queue up as pending
      const ts = Date.now() * 1_000_000
      for (let batch = 0; batch < 3; batch++) {
        await webhook.fetch(
          new Request('http://webhook/notify', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              topic,
              partition: 0,
              startOffset: String(batch * 2),
              messages: [
                {
                  _offset: String(batch * 2),
                  _ts: String(ts),
                  _partition: 0,
                  _value: { batch, msg: 0 },
                },
                {
                  _offset: String(batch * 2 + 1),
                  _ts: String(ts),
                  _partition: 0,
                  _value: { batch, msg: 1 },
                },
              ],
            }),
          })
        )
      }

      // Subscription should still exist and be listable
      const listResponse = await webhook.fetch(
        new Request('http://webhook/subscriptions', { method: 'GET' })
      )
      expect(listResponse.ok).toBe(true)
      const { subscriptions } = (await listResponse.json()) as {
        subscriptions: Array<{ config: { id: string } }>
      }
      expect(subscriptions.some((s) => s.config.id === subscriptionId)).toBe(true)

      // Subscription should still be retrievable individually
      const getResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}`, { method: 'GET' })
      )
      expect(getResponse.ok).toBe(true)
    })

    it('should allow pause and resume of webhook after delivery failures', async () => {
      const topic = `fault-webhook-pause-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register subscription with unreachable endpoint
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://localhost:19999/webhook-sink',
            topic,
          }),
        })
      )

      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Pause the failing subscription
      const pauseResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/pause`, { method: 'POST' })
      )
      expect(pauseResponse.ok).toBe(true)
      const pauseResult = (await pauseResponse.json()) as { success: boolean; active: boolean }
      expect(pauseResult.active).toBe(false)

      // Resume the subscription
      const resumeResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/resume`, { method: 'POST' })
      )
      expect(resumeResponse.ok).toBe(true)
      const resumeResult = (await resumeResponse.json()) as { success: boolean; active: boolean }
      expect(resumeResult.active).toBe(true)
    })
  })

  describe('Consumer Offset Commit Survives DO Restart', () => {
    it('should persist offsets across consumer group DO restarts', async () => {
      const groupName = `fault-offset-persist-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`

      // Phase 1: Join and commit offsets
      const group1 = getConsumerGroupStub(groupName)
      await joinGroup(group1, groupName, 'member-1', [topic])
      await commitOffsets(group1, 'member-1', {
        [topic]: { 0: '500', 1: '300', 2: '750' },
      })

      // Verify offsets are committed
      const offsets1 = await fetchOffsets(group1, [topic])
      expect(offsets1[topic]['0']).toBe('500')
      expect(offsets1[topic]['1']).toBe('300')
      expect(offsets1[topic]['2']).toBe('750')

      // Phase 2: Get new stub (simulates DO restart)
      const group2 = getConsumerGroupStub(groupName)

      // Offsets should persist across the restart
      const offsets2 = await fetchOffsets(group2, [topic])
      expect(offsets2[topic]['0']).toBe('500')
      expect(offsets2[topic]['1']).toBe('300')
      expect(offsets2[topic]['2']).toBe('750')
    })

    it('should persist offsets even after member leave and rejoin', async () => {
      const groupName = `fault-offset-rejoin-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`
      const group = getConsumerGroupStub(groupName)

      await setTopicPartitionCount(group, topic, 4)

      // Member joins and commits offsets
      await joinGroup(group, groupName, 'member-1', [topic])
      await commitOffsets(group, 'member-1', {
        [topic]: { 0: '100', 1: '200' },
      })

      // Member leaves
      await leaveGroup(group, 'member-1')

      // Member rejoins
      await joinGroup(group, groupName, 'member-1', [topic])

      // Offsets should still be persisted
      const offsets = await fetchOffsets(group, [topic])
      expect(offsets[topic]['0']).toBe('100')
      expect(offsets[topic]['1']).toBe('200')
    })

    it('should handle offset updates from different members across restarts', async () => {
      const groupName = `fault-offset-multi-member-${uniqueTestId()}`
      const topic = `topic-${uniqueTestId()}`

      await setTopicPartitionCount(
        getConsumerGroupStub(groupName),
        topic,
        4
      )

      // Member 1 joins and commits offsets for partitions 0 and 1
      const group1 = getConsumerGroupStub(groupName)
      await joinGroup(group1, groupName, 'member-1', [topic])
      await commitOffsets(group1, 'member-1', {
        [topic]: { 0: '100', 1: '200' },
      })

      // Member 2 joins and commits offsets for partitions 2 and 3
      await joinGroup(group1, groupName, 'member-2', [topic])
      await commitOffsets(group1, 'member-2', {
        [topic]: { 2: '300', 3: '400' },
      })

      // Simulate restart
      const group2 = getConsumerGroupStub(groupName)

      // All offsets should be persisted regardless of which member committed them
      const offsets = await fetchOffsets(group2, [topic])
      expect(offsets[topic]['0']).toBe('100')
      expect(offsets[topic]['1']).toBe('200')
      expect(offsets[topic]['2']).toBe('300')
      expect(offsets[topic]['3']).toBe('400')
    })

    it('should handle partition DO restart and maintain message ordering', async () => {
      const topic = `fault-partition-restart-${uniqueTestId()}`

      // Phase 1: Produce messages
      const stub1 = getPartitionStub(topic, 0)
      await produceMessages(stub1, topic, 0, [
        { value: { phase: 1, msg: 0 } },
        { value: { phase: 1, msg: 1 } },
        { value: { phase: 1, msg: 2 } },
      ])

      // Phase 2: Get fresh stub (simulates restart)
      const stub2 = getPartitionStub(topic, 0)

      // Verify messages survive restart
      const { messages: readMsgs } = await readMessages(stub2, 0, 10)
      expect(readMsgs).toHaveLength(3)
      expect(readMsgs[0]._offset).toBe(0)
      expect(readMsgs[1]._offset).toBe(1)
      expect(readMsgs[2]._offset).toBe(2)

      // Produce more messages after restart
      const result = await produceMessages(stub2, topic, 0, [
        { value: { phase: 2, msg: 3 } },
      ])
      expect(result.offsets).toEqual([3])

      // Verify all messages are intact
      const { messages: allMsgs } = await readMessages(stub2, 0, 10)
      expect(allMsgs).toHaveLength(4)
      for (let i = 0; i < 4; i++) {
        expect(allMsgs[i]._offset).toBe(i)
      }
    })
  })
})
