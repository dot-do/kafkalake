/**
 * Integration tests for multi-partition queries
 *
 * Tests that find() and aggregate() correctly query all partitions
 * and merge results in cloud mode.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import { KafkaLakeClient } from '../../src/client/index.js'
import { uniqueTestId } from '../lib/unique-id.js'

// Helper to get a partition DO stub
function getPartitionStub(topic: string, partition: number) {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

// Helper to produce messages directly to a partition via HTTP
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
  return response.json() as Promise<{ offsets: string[] }>
}

// Create a KafkaLakeClient with the test bindings
function createTestClient() {
  return new KafkaLakeClient({
    bindings: env as unknown as {
      BUCKET: R2Bucket
      PARTITION: DurableObjectNamespace
      CONSUMER_GROUP: DurableObjectNamespace
    },
  })
}

describe('Multi-Partition Queries', () => {
  // Use random suffix to ensure unique topic names across test runs
  const testId = `${uniqueTestId()}`

  describe('find() across partitions', () => {
    it('should find messages across all partitions', async () => {
      const topic = `multi-find-${testId}-${Math.random().toString(36).slice(2)}`
      const client = createTestClient()

      // Create topic with 3 partitions
      await client.createTopic(topic, { partitions: 3 })

      // Produce messages directly to each partition
      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)
      const stub2 = getPartitionStub(topic, 2)

      await produceMessages(stub0, topic, 0, [
        { value: { type: 'click', partition: 0, index: 0 } },
        { value: { type: 'view', partition: 0, index: 1 } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { type: 'click', partition: 1, index: 0 } },
        { value: { type: 'purchase', partition: 1, index: 1 } },
      ])

      await produceMessages(stub2, topic, 2, [
        { value: { type: 'click', partition: 2, index: 0 } },
        { value: { type: 'view', partition: 2, index: 1 } },
      ])

      // Find all messages (no filter)
      const allMessages: Array<{ _partition: number; _value: { type: string } }> = []
      for await (const msg of client.find(topic)) {
        allMessages.push(msg as { _partition: number; _value: { type: string } })
      }

      // Should get messages from all 3 partitions
      expect(allMessages.length).toBe(6)

      // Verify we have messages from each partition
      const partitionCounts = new Map<number, number>()
      for (const msg of allMessages) {
        const count = partitionCounts.get(msg._partition) ?? 0
        partitionCounts.set(msg._partition, count + 1)
      }

      expect(partitionCounts.get(0)).toBe(2)
      expect(partitionCounts.get(1)).toBe(2)
      expect(partitionCounts.get(2)).toBe(2)
    })

    it('should filter messages across all partitions', async () => {
      const topic = `multi-filter-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 3 partitions
      await client.createTopic(topic, { partitions: 3 })

      // Produce messages to each partition
      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)
      const stub2 = getPartitionStub(topic, 2)

      await produceMessages(stub0, topic, 0, [
        { value: { type: 'click', count: 1 } },
        { value: { type: 'view', count: 2 } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { type: 'click', count: 3 } },
        { value: { type: 'purchase', count: 4 } },
      ])

      await produceMessages(stub2, topic, 2, [
        { value: { type: 'click', count: 5 } },
        { value: { type: 'view', count: 6 } },
      ])

      // Find only click messages
      const clickMessages: Array<{ _value: { type: string; count: number } }> = []
      for await (const msg of client.find(topic, { type: 'click' })) {
        clickMessages.push(msg as { _value: { type: string; count: number } })
      }

      // Should get click messages from all 3 partitions
      expect(clickMessages.length).toBe(3)
      for (const msg of clickMessages) {
        expect(msg._value.type).toBe('click')
      }
    })

    it('should respect limit option across partitions', async () => {
      const topic = `multi-limit-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 3 partitions
      await client.createTopic(topic, { partitions: 3 })

      // Produce 10 messages to each partition (30 total)
      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)
      const stub2 = getPartitionStub(topic, 2)

      const messagesPerPartition = 10
      for (let i = 0; i < messagesPerPartition; i++) {
        await produceMessages(stub0, topic, 0, [{ value: { index: i, partition: 0 } }])
        await produceMessages(stub1, topic, 1, [{ value: { index: i, partition: 1 } }])
        await produceMessages(stub2, topic, 2, [{ value: { index: i, partition: 2 } }])
      }

      // Find with limit of 5
      const messages: unknown[] = []
      for await (const msg of client.find(topic, undefined, { limit: 5 })) {
        messages.push(msg)
      }

      // Should get exactly 5 messages
      expect(messages.length).toBe(5)
    })

    it('should maintain offset ordering within partitions', async () => {
      const topic = `multi-offset-order-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 2 partitions
      await client.createTopic(topic, { partitions: 2 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)

      // Produce messages in specific order
      await produceMessages(stub0, topic, 0, [
        { value: { seq: 1 } },
        { value: { seq: 2 } },
        { value: { seq: 3 } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { seq: 4 } },
        { value: { seq: 5 } },
        { value: { seq: 6 } },
      ])

      // Collect all messages
      const messages: Array<{ _partition: number; _offset: bigint }> = []
      for await (const msg of client.find(topic)) {
        messages.push(msg as { _partition: number; _offset: bigint })
      }

      expect(messages.length).toBe(6)

      // Verify offset ordering within each partition
      const partition0Msgs = messages.filter(m => m._partition === 0)
      const partition1Msgs = messages.filter(m => m._partition === 1)

      // Offsets should be monotonically increasing within each partition
      for (let i = 1; i < partition0Msgs.length; i++) {
        expect(partition0Msgs[i]._offset).toBeGreaterThan(partition0Msgs[i - 1]._offset)
      }
      for (let i = 1; i < partition1Msgs.length; i++) {
        expect(partition1Msgs[i]._offset).toBeGreaterThan(partition1Msgs[i - 1]._offset)
      }
    })

    it('should include partition metadata in results', async () => {
      const topic = `multi-partition-meta-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 2 partitions
      await client.createTopic(topic, { partitions: 2 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)

      await produceMessages(stub0, topic, 0, [{ value: { data: 'from-p0' } }])
      await produceMessages(stub1, topic, 1, [{ value: { data: 'from-p1' } }])

      // Collect messages
      const messages: Array<{ _partition: number; _value: { data: string } }> = []
      for await (const msg of client.find(topic)) {
        messages.push(msg as { _partition: number; _value: { data: string } })
      }

      expect(messages.length).toBe(2)

      // Each message should have correct partition metadata
      const p0Msg = messages.find(m => m._partition === 0)
      const p1Msg = messages.find(m => m._partition === 1)

      expect(p0Msg).toBeDefined()
      expect(p0Msg!._value.data).toBe('from-p0')

      expect(p1Msg).toBeDefined()
      expect(p1Msg!._value.data).toBe('from-p1')
    })
  })

  describe('aggregate() across partitions', () => {
    it('should aggregate $count across all partitions', async () => {
      const topic = `multi-agg-count-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 3 partitions
      await client.createTopic(topic, { partitions: 3 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)
      const stub2 = getPartitionStub(topic, 2)

      // Produce different counts to each partition
      await produceMessages(stub0, topic, 0, [
        { value: { type: 'event' } },
        { value: { type: 'event' } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { type: 'event' } },
        { value: { type: 'event' } },
        { value: { type: 'event' } },
      ])

      await produceMessages(stub2, topic, 2, [
        { value: { type: 'event' } },
      ])

      // Count all events
      const results = await client.aggregate(topic, [
        { $count: 'total' },
      ])

      expect(results.length).toBe(1)
      expect(results[0].total).toBe(6) // 2 + 3 + 1
    })

    it('should aggregate $group with $sum across partitions', async () => {
      const topic = `multi-agg-sum-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 2 partitions
      await client.createTopic(topic, { partitions: 2 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)

      // Produce purchase events with amounts
      await produceMessages(stub0, topic, 0, [
        { value: { category: 'electronics', amount: 100 } },
        { value: { category: 'clothing', amount: 50 } },
        { value: { category: 'electronics', amount: 200 } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { category: 'electronics', amount: 150 } },
        { value: { category: 'clothing', amount: 75 } },
      ])

      // Group by category and sum amounts
      const results = await client.aggregate<{ _id: string; total: number }>(topic, [
        { $group: { _id: '$category', total: { $sum: '$amount' } } },
        { $sort: { _id: 1 } },
      ])

      expect(results.length).toBe(2)

      // Clothing: 50 + 75 = 125
      const clothing = results.find(r => r._id === 'clothing')
      expect(clothing).toBeDefined()
      expect(clothing!.total).toBe(125)

      // Electronics: 100 + 200 + 150 = 450
      const electronics = results.find(r => r._id === 'electronics')
      expect(electronics).toBeDefined()
      expect(electronics!.total).toBe(450)
    })

    it('should aggregate $group with $avg across partitions', async () => {
      const topic = `multi-agg-avg-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 2 partitions
      await client.createTopic(topic, { partitions: 2 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)

      // Produce scores for users
      await produceMessages(stub0, topic, 0, [
        { value: { userId: 'user1', score: 80 } },
        { value: { userId: 'user1', score: 90 } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { userId: 'user1', score: 100 } },
        { value: { userId: 'user2', score: 70 } },
      ])

      // Calculate average score per user
      const results = await client.aggregate<{ _id: string; avgScore: number }>(topic, [
        { $group: { _id: '$userId', avgScore: { $avg: '$score' } } },
        { $sort: { _id: 1 } },
      ])

      expect(results.length).toBe(2)

      // user1 average: (80 + 90 + 100) / 3 = 90
      const user1 = results.find(r => r._id === 'user1')
      expect(user1).toBeDefined()
      expect(user1!.avgScore).toBe(90)

      // user2 average: 70 / 1 = 70
      const user2 = results.find(r => r._id === 'user2')
      expect(user2).toBeDefined()
      expect(user2!.avgScore).toBe(70)
    })

    it('should aggregate with $match filter across partitions', async () => {
      const topic = `multi-agg-match-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 2 partitions
      await client.createTopic(topic, { partitions: 2 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)

      // Produce events with different statuses
      await produceMessages(stub0, topic, 0, [
        { value: { status: 'success', duration: 100 } },
        { value: { status: 'error', duration: 50 } },
        { value: { status: 'success', duration: 200 } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { status: 'success', duration: 150 } },
        { value: { status: 'error', duration: 75 } },
      ])

      // Only count successful events
      const results = await client.aggregate(topic, [
        { $match: { status: 'success' } },
        { $count: 'successCount' },
      ])

      expect(results.length).toBe(1)
      expect(results[0].successCount).toBe(3) // 2 from p0 + 1 from p1
    })

    it('should aggregate with $min and $max across partitions', async () => {
      const topic = `multi-agg-minmax-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 3 partitions
      await client.createTopic(topic, { partitions: 3 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)
      const stub2 = getPartitionStub(topic, 2)

      // Produce temperature readings
      await produceMessages(stub0, topic, 0, [
        { value: { sensor: 'A', temp: 20 } },
        { value: { sensor: 'A', temp: 25 } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { sensor: 'A', temp: 15 } },
        { value: { sensor: 'B', temp: 30 } },
      ])

      await produceMessages(stub2, topic, 2, [
        { value: { sensor: 'A', temp: 28 } },
        { value: { sensor: 'B', temp: 22 } },
      ])

      // Get min/max temperature per sensor
      const results = await client.aggregate<{ _id: string; minTemp: number; maxTemp: number }>(topic, [
        { $group: { _id: '$sensor', minTemp: { $min: '$temp' }, maxTemp: { $max: '$temp' } } },
        { $sort: { _id: 1 } },
      ])

      expect(results.length).toBe(2)

      // Sensor A: min=15 (p1), max=28 (p2)
      const sensorA = results.find(r => r._id === 'A')
      expect(sensorA).toBeDefined()
      expect(sensorA!.minTemp).toBe(15)
      expect(sensorA!.maxTemp).toBe(28)

      // Sensor B: min=22 (p2), max=30 (p1)
      const sensorB = results.find(r => r._id === 'B')
      expect(sensorB).toBeDefined()
      expect(sensorB!.minTemp).toBe(22)
      expect(sensorB!.maxTemp).toBe(30)
    })
  })

  describe('count() across partitions', () => {
    it('should count all messages across partitions', async () => {
      const topic = `multi-count-all-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 3 partitions
      await client.createTopic(topic, { partitions: 3 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)
      const stub2 = getPartitionStub(topic, 2)

      // Produce different counts to each partition
      await produceMessages(stub0, topic, 0, [
        { value: { n: 1 } },
        { value: { n: 2 } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { n: 3 } },
        { value: { n: 4 } },
        { value: { n: 5 } },
      ])

      await produceMessages(stub2, topic, 2, [
        { value: { n: 6 } },
      ])

      // Count all messages
      const count = await client.count(topic)

      expect(count).toBe(6) // 2 + 3 + 1
    })

    it('should count filtered messages across partitions', async () => {
      const topic = `multi-count-filter-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 2 partitions
      await client.createTopic(topic, { partitions: 2 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)

      await produceMessages(stub0, topic, 0, [
        { value: { type: 'click' } },
        { value: { type: 'view' } },
        { value: { type: 'click' } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { type: 'click' } },
        { value: { type: 'view' } },
      ])

      // Count only click events
      const count = await client.count(topic, { type: 'click' })

      expect(count).toBe(3) // 2 from p0 + 1 from p1
    })
  })

  describe('findOne() across partitions', () => {
    it('should find first matching message across partitions', async () => {
      const topic = `multi-findone-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 2 partitions
      await client.createTopic(topic, { partitions: 2 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)

      await produceMessages(stub0, topic, 0, [
        { value: { type: 'view' } },
        { value: { type: 'click' } },
      ])

      await produceMessages(stub1, topic, 1, [
        { value: { type: 'view' } },
        { value: { type: 'purchase' } },
      ])

      // Find first click event
      const result = await client.findOne<{ type: string }>(topic, { type: 'click' })

      expect(result).not.toBeNull()
      expect(result!._value.type).toBe('click')
    })

    it('should return null when no message matches across partitions', async () => {
      const topic = `multi-findone-null-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 2 partitions
      await client.createTopic(topic, { partitions: 2 })

      const stub0 = getPartitionStub(topic, 0)
      const stub1 = getPartitionStub(topic, 1)

      await produceMessages(stub0, topic, 0, [{ value: { type: 'view' } }])
      await produceMessages(stub1, topic, 1, [{ value: { type: 'click' } }])

      // Try to find a purchase event (none exist)
      const result = await client.findOne(topic, { type: 'purchase' })

      expect(result).toBeNull()
    })
  })

  describe('Edge cases', () => {
    it('should handle empty partitions gracefully', async () => {
      const topic = `multi-empty-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 3 partitions
      await client.createTopic(topic, { partitions: 3 })

      // Only produce to partition 1, leave 0 and 2 empty
      const stub1 = getPartitionStub(topic, 1)
      await produceMessages(stub1, topic, 1, [
        { value: { data: 'only-in-p1' } },
      ])

      // Find should only get the one message from p1
      const messages: unknown[] = []
      for await (const msg of client.find(topic)) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
    })

    it('should handle single partition topic', async () => {
      const topic = `single-partition-${uniqueTestId()}`
      const client = createTestClient()

      // Create topic with 1 partition (default)
      await client.createTopic(topic, { partitions: 1 })

      const stub0 = getPartitionStub(topic, 0)
      await produceMessages(stub0, topic, 0, [
        { value: { n: 1 } },
        { value: { n: 2 } },
      ])

      // Should work just like before
      const messages: unknown[] = []
      for await (const msg of client.find(topic)) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
    })
  })
})
