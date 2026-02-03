/**
 * Integration tests for cloud mode find()
 *
 * Tests the find() functionality in PartitionDO with MongoDB-style filters.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'

// Helper to get a partition DO stub
function getPartitionStub(topic: string, partition: number) {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

// Helper to produce messages via HTTP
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

// Helper to find messages via HTTP
async function findMessages(
  stub: DurableObjectStub,
  filter?: Record<string, unknown>,
  options?: { limit?: number; skip?: number }
) {
  const response = await stub.fetch(
    new Request('http://partition/find', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ filter, options }),
    })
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

describe('PartitionDO find()', () => {
  describe('Basic Find Operations', () => {
    it('should find all messages when no filter is provided', async () => {
      const topic = `find-all-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { type: 'click', count: 1 } },
        { value: { type: 'view', count: 2 } },
        { value: { type: 'click', count: 3 } },
      ])

      const result = await findMessages(stub)

      expect(result.messages).toHaveLength(3)
      expect((result.messages[0]._value as { type: string }).type).toBe('click')
      expect((result.messages[1]._value as { type: string }).type).toBe('view')
      expect((result.messages[2]._value as { type: string }).type).toBe('click')
    })

    it('should filter by exact match', async () => {
      const topic = `find-exact-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { type: 'click', count: 1 } },
        { value: { type: 'view', count: 2 } },
        { value: { type: 'click', count: 3 } },
      ])

      const result = await findMessages(stub, { type: 'click' })

      expect(result.messages).toHaveLength(2)
      expect((result.messages[0]._value as { count: number }).count).toBe(1)
      expect((result.messages[1]._value as { count: number }).count).toBe(3)
    })

    it('should respect limit option', async () => {
      const topic = `find-limit-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { index: 0 } },
        { value: { index: 1 } },
        { value: { index: 2 } },
        { value: { index: 3 } },
        { value: { index: 4 } },
      ])

      const result = await findMessages(stub, undefined, { limit: 3 })

      expect(result.messages).toHaveLength(3)
      expect((result.messages[0]._value as { index: number }).index).toBe(0)
      expect((result.messages[2]._value as { index: number }).index).toBe(2)
    })

    it('should respect skip option', async () => {
      const topic = `find-skip-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { index: 0 } },
        { value: { index: 1 } },
        { value: { index: 2 } },
        { value: { index: 3 } },
        { value: { index: 4 } },
      ])

      const result = await findMessages(stub, undefined, { skip: 2 })

      expect(result.messages).toHaveLength(3)
      expect((result.messages[0]._value as { index: number }).index).toBe(2)
    })

    it('should combine limit and skip', async () => {
      const topic = `find-limit-skip-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { index: 0 } },
        { value: { index: 1 } },
        { value: { index: 2 } },
        { value: { index: 3 } },
        { value: { index: 4 } },
      ])

      const result = await findMessages(stub, undefined, { skip: 1, limit: 2 })

      expect(result.messages).toHaveLength(2)
      expect((result.messages[0]._value as { index: number }).index).toBe(1)
      expect((result.messages[1]._value as { index: number }).index).toBe(2)
    })
  })

  describe('Filter Operators', () => {
    let topic: string
    let stub: DurableObjectStub

    beforeEach(async () => {
      topic = `filter-ops-${uniqueTestId()}`
      stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { name: 'Alice', age: 25, active: true } },
        { value: { name: 'Bob', age: 30, active: false } },
        { value: { name: 'Charlie', age: 35, active: true } },
        { value: { name: 'Diana', age: 28, active: true } },
        { value: { name: 'Eve', age: 22 } }, // missing active field
      ])
    })

    it('should filter with $eq operator', async () => {
      const result = await findMessages(stub, { age: { $eq: 30 } })

      expect(result.messages).toHaveLength(1)
      expect((result.messages[0]._value as { name: string }).name).toBe('Bob')
    })

    it('should filter with $ne operator', async () => {
      const result = await findMessages(stub, { active: { $ne: true } })

      // $ne returns records where active !== true, which includes:
      // - Bob (active: false)
      // - Eve (active: undefined, which is !== true)
      expect(result.messages).toHaveLength(2)
      const names = result.messages.map(m => (m._value as { name: string }).name)
      expect(names).toContain('Bob')
      expect(names).toContain('Eve')
    })

    it('should filter with $gt operator', async () => {
      const result = await findMessages(stub, { age: { $gt: 28 } })

      expect(result.messages).toHaveLength(2)
      const names = result.messages.map(m => (m._value as { name: string }).name)
      expect(names).toContain('Bob')
      expect(names).toContain('Charlie')
    })

    it('should filter with $gte operator', async () => {
      const result = await findMessages(stub, { age: { $gte: 28 } })

      expect(result.messages).toHaveLength(3)
      const names = result.messages.map(m => (m._value as { name: string }).name)
      expect(names).toContain('Bob')
      expect(names).toContain('Charlie')
      expect(names).toContain('Diana')
    })

    it('should filter with $lt operator', async () => {
      const result = await findMessages(stub, { age: { $lt: 25 } })

      expect(result.messages).toHaveLength(1)
      expect((result.messages[0]._value as { name: string }).name).toBe('Eve')
    })

    it('should filter with $lte operator', async () => {
      const result = await findMessages(stub, { age: { $lte: 25 } })

      expect(result.messages).toHaveLength(2)
      const names = result.messages.map(m => (m._value as { name: string }).name)
      expect(names).toContain('Alice')
      expect(names).toContain('Eve')
    })

    it('should filter with $in operator', async () => {
      const result = await findMessages(stub, { name: { $in: ['Alice', 'Bob', 'Eve'] } })

      expect(result.messages).toHaveLength(3)
      const names = result.messages.map(m => (m._value as { name: string }).name)
      expect(names).toContain('Alice')
      expect(names).toContain('Bob')
      expect(names).toContain('Eve')
    })

    it('should filter with $nin operator', async () => {
      const result = await findMessages(stub, { name: { $nin: ['Alice', 'Bob', 'Eve'] } })

      expect(result.messages).toHaveLength(2)
      const names = result.messages.map(m => (m._value as { name: string }).name)
      expect(names).toContain('Charlie')
      expect(names).toContain('Diana')
    })

    it('should filter with $exists operator (true)', async () => {
      const result = await findMessages(stub, { active: { $exists: true } })

      expect(result.messages).toHaveLength(4)
      const names = result.messages.map(m => (m._value as { name: string }).name)
      expect(names).not.toContain('Eve')
    })

    it('should filter with $exists operator (false)', async () => {
      const result = await findMessages(stub, { active: { $exists: false } })

      expect(result.messages).toHaveLength(1)
      expect((result.messages[0]._value as { name: string }).name).toBe('Eve')
    })

    it('should filter with $regex operator', async () => {
      const result = await findMessages(stub, { name: { $regex: '^[A-C]' } })

      expect(result.messages).toHaveLength(3)
      const names = result.messages.map(m => (m._value as { name: string }).name)
      expect(names).toContain('Alice')
      expect(names).toContain('Bob')
      expect(names).toContain('Charlie')
    })
  })

  describe('Multiple Conditions', () => {
    it('should combine multiple field conditions (AND)', async () => {
      const topic = `find-multi-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { type: 'click', count: 5, active: true } },
        { value: { type: 'click', count: 10, active: true } },
        { value: { type: 'click', count: 15, active: false } },
        { value: { type: 'view', count: 8, active: true } },
      ])

      const result = await findMessages(stub, {
        type: 'click',
        count: { $gte: 10 },
      })

      expect(result.messages).toHaveLength(2)
      const counts = result.messages.map(m => (m._value as { count: number }).count)
      expect(counts).toContain(10)
      expect(counts).toContain(15)
    })

    it('should handle filter with limit on filtered results', async () => {
      const topic = `find-filter-limit-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { type: 'click', index: 0 } },
        { value: { type: 'view', index: 1 } },
        { value: { type: 'click', index: 2 } },
        { value: { type: 'view', index: 3 } },
        { value: { type: 'click', index: 4 } },
        { value: { type: 'view', index: 5 } },
      ])

      const result = await findMessages(stub, { type: 'click' }, { limit: 2 })

      expect(result.messages).toHaveLength(2)
      expect((result.messages[0]._value as { index: number }).index).toBe(0)
      expect((result.messages[1]._value as { index: number }).index).toBe(2)
    })
  })

  describe('Edge Cases', () => {
    it('should return empty array when no messages match', async () => {
      const topic = `find-empty-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { type: 'click' } },
        { value: { type: 'view' } },
      ])

      const result = await findMessages(stub, { type: 'purchase' })

      expect(result.messages).toHaveLength(0)
    })

    it('should return empty array for empty topic', async () => {
      const topic = `find-empty-topic-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const result = await findMessages(stub)

      expect(result.messages).toHaveLength(0)
    })

    it('should handle null values in filter', async () => {
      const topic = `find-null-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { value: { name: 'test', extra: null } },
        { value: { name: 'test2', extra: 'value' } },
      ])

      const result = await findMessages(stub, { extra: null })

      expect(result.messages).toHaveLength(1)
      expect((result.messages[0]._value as { name: string }).name).toBe('test')
    })

    it('should preserve message keys in find results', async () => {
      const topic = `find-keys-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      await produceMessages(stub, topic, 0, [
        { key: 'user-123', value: { action: 'login' } },
        { key: 'user-456', value: { action: 'logout' } },
      ])

      const result = await findMessages(stub, { action: 'login' })

      expect(result.messages).toHaveLength(1)
      expect(result.messages[0]._key).toBe('user-123')
    })
  })
})
