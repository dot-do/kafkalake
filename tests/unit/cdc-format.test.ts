/**
 * Unit tests for CDC (Change Data Capture) format support
 *
 * Tests for Delta Lake compatibility with CDC event fields:
 * - _op: Operation type (insert, update, delete)
 * - _seq: Sequence number within transaction
 *
 * These fields enable Delta Lake CDC compatibility for:
 * - Tracking data lineage
 * - Replaying changes
 * - Building materialized views
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { KafkaLakeClient } from '../../src/client/index.js'
import type { KafkaLakeMessage } from '../../src/types.js'
import { uniqueTestId } from '../lib/unique-id.js'

// Helper to generate unique topic names for test isolation
let topicCounter = 0
function uniqueTopic(base: string): string {
  return `${base}-${uniqueTestId()}-${++topicCounter}`
}

describe('CDC Format Support', () => {
  let client: KafkaLakeClient

  beforeEach(() => {
    client = new KafkaLakeClient()
  })

  describe('CDC Fields in Messages', () => {
    it('should support _op field for insert operation', async () => {
      const result = await client.produce('cdc-events', {
        userId: 'user-1',
        name: 'John Doe',
        _op: 'insert',
      })

      expect(result.offset).toBe(0n)

      const msg = await client.findOne<{ userId: string; name: string; _op: 'insert' }>('cdc-events')
      expect(msg).not.toBeNull()
      expect(msg!._value._op).toBe('insert')
      expect(msg!._value.userId).toBe('user-1')
    })

    it('should support _op field for update operation', async () => {
      await client.produce('cdc-updates', {
        userId: 'user-1',
        name: 'John Updated',
        _op: 'update',
      })

      const msg = await client.findOne<{ userId: string; name: string; _op: 'update' }>('cdc-updates')
      expect(msg).not.toBeNull()
      expect(msg!._value._op).toBe('update')
    })

    it('should support _op field for delete operation (tombstone)', async () => {
      await client.produce('cdc-deletes', {
        userId: 'user-1',
        _op: 'delete',
      })

      const msg = await client.findOne<{ userId: string; _op: 'delete' }>('cdc-deletes')
      expect(msg).not.toBeNull()
      expect(msg!._value._op).toBe('delete')
    })

    it('should support _seq field for sequence within transaction', async () => {
      const topic = uniqueTopic('cdc-transaction')
      // Produce a batch of changes within a transaction
      // Note: BigInt values in message payloads are serialized as strings for JSON compatibility
      await client.produce(topic, {
        entityId: 'entity-1',
        _op: 'insert',
        _seq: 0n,
      })
      await client.produce(topic, {
        entityId: 'entity-1',
        _op: 'update',
        _seq: 1n,
      })
      await client.produce(topic, {
        entityId: 'entity-1',
        _op: 'update',
        _seq: 2n,
      })

      const messages = []
      for await (const msg of client.find<{ entityId: string; _op: string; _seq: string }>(topic)) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(3)
      // BigInt values in the message value are serialized as strings for JSON storage
      expect(messages[0]._value._seq).toBe('0')
      expect(messages[1]._value._seq).toBe('1')
      expect(messages[2]._value._seq).toBe('2')
    })

    it('should support numeric _seq values', async () => {
      await client.produce('cdc-seq-number', {
        id: 'record-1',
        _op: 'insert',
        _seq: 42,
      })

      const msg = await client.findOne<{ id: string; _op: string; _seq: number }>('cdc-seq-number')
      expect(msg).not.toBeNull()
      expect(msg!._value._seq).toBe(42)
    })
  })

  describe('CDC Fields Preserved Through Produce/Consume Cycle', () => {
    it('should preserve CDC fields through produce and consume', async () => {
      const topic = uniqueTopic('cdc-roundtrip')
      // Note: BigInt values are serialized as strings in JSON
      const originalEvent = {
        table: 'users',
        rowId: 'row-123',
        _op: 'update' as const,
        _seq: 5n,
        newData: { name: 'Updated Name' },
      }

      await client.produce(topic, originalEvent)

      // Consume and verify
      const iterator = client.consumeStream<{
        table: string
        rowId: string
        _op: string
        _seq: string
        newData: { name: string }
      }>(topic, {
        fromBeginning: true,
      })

      const messages = []
      for await (const msg of iterator) {
        messages.push(msg)
        break // Just get the first message
      }

      expect(messages).toHaveLength(1)
      expect(messages[0]._value._op).toBe('update')
      // BigInt values are serialized as strings for JSON storage
      expect(messages[0]._value._seq).toBe('5')
      expect(messages[0]._value.table).toBe('users')
      expect(messages[0]._value.newData).toEqual({ name: 'Updated Name' })
    })

    it('should preserve CDC fields through find operations', async () => {
      const topic = uniqueTopic('cdc-find')
      await client.produce(topic, { id: 1, _op: 'insert', _seq: 0n })
      await client.produce(topic, { id: 1, _op: 'update', _seq: 1n, data: 'v2' })
      await client.produce(topic, { id: 1, _op: 'delete', _seq: 2n })

      const messages = []
      for await (const msg of client.find<{ id: number; _op: string; _seq: string }>(topic)) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(3)
      expect(messages.map(m => m._value._op)).toEqual(['insert', 'update', 'delete'])
    })
  })

  describe('CDC Fields with find/aggregate Queries', () => {
    let queryTopic: string

    beforeEach(async () => {
      queryTopic = uniqueTopic('cdc-query')
      // Set up CDC events for a table
      await client.produce(queryTopic, { table: 'orders', id: 1, _op: 'insert', amount: 100 })
      await client.produce(queryTopic, { table: 'orders', id: 2, _op: 'insert', amount: 200 })
      await client.produce(queryTopic, { table: 'orders', id: 1, _op: 'update', amount: 150 })
      await client.produce(queryTopic, { table: 'orders', id: 2, _op: 'delete' })
      await client.produce(queryTopic, { table: 'users', id: 1, _op: 'insert', name: 'John' })
    })

    it('should filter by _op field', async () => {
      const inserts = []
      for await (const msg of client.find<{ table: string; _op: string }>(queryTopic, { _op: 'insert' })) {
        inserts.push(msg)
      }

      expect(inserts).toHaveLength(3) // 2 order inserts + 1 user insert
      expect(inserts.every(m => m._value._op === 'insert')).toBe(true)
    })

    it('should filter delete operations (tombstones)', async () => {
      const deletes = []
      for await (const msg of client.find<{ table: string; id: number; _op: string }>(queryTopic, { _op: 'delete' })) {
        deletes.push(msg)
      }

      expect(deletes).toHaveLength(1)
      expect(deletes[0]._value.id).toBe(2)
    })

    it('should combine _op filter with other filters', async () => {
      const orderInserts = []
      for await (const msg of client.find<{ table: string; _op: string }>(queryTopic, {
        table: 'orders',
        _op: 'insert',
      })) {
        orderInserts.push(msg)
      }

      expect(orderInserts).toHaveLength(2)
    })

    it('should aggregate by _op type', async () => {
      const results = await client.aggregate(queryTopic, [
        { $group: { _id: '$_op', count: { $count: {} } } },
        { $sort: { count: -1 } },
      ])

      expect(results).toHaveLength(3)
      // Inserts should be most common
      const insertGroup = results.find(r => r._id === 'insert')
      expect(insertGroup?.count).toBe(3)
    })

    it('should aggregate operations per table', async () => {
      const results = await client.aggregate(queryTopic, [
        { $match: { table: 'orders' } },
        { $group: { _id: '$_op', count: { $count: {} } } },
      ])

      expect(results).toHaveLength(3) // insert, update, delete
    })
  })

  describe('Tombstone Messages (op=delete) Handling', () => {
    it('should handle delete messages with minimal payload', async () => {
      // Delete messages typically only need the key/id
      await client.produce('cdc-tombstone', {
        _key: 'user-123',
        _op: 'delete',
      })

      const msg = await client.findOne<{ _key: string; _op: 'delete' }>('cdc-tombstone')
      expect(msg).not.toBeNull()
      expect(msg!._value._op).toBe('delete')
    })

    it('should allow filtering out tombstones', async () => {
      await client.produce('cdc-filter-tombstones', { id: 1, _op: 'insert', data: 'v1' })
      await client.produce('cdc-filter-tombstones', { id: 1, _op: 'delete' })
      await client.produce('cdc-filter-tombstones', { id: 2, _op: 'insert', data: 'v2' })

      // Get non-delete operations
      const activeRecords = []
      for await (const msg of client.find<{ id: number; _op: string }>('cdc-filter-tombstones', {
        _op: { $ne: 'delete' },
      })) {
        activeRecords.push(msg)
      }

      expect(activeRecords).toHaveLength(2)
      expect(activeRecords.every(m => m._value._op !== 'delete')).toBe(true)
    })

    it('should count tombstones separately', async () => {
      await client.produce('cdc-count-tombstones', { id: 1, _op: 'insert' })
      await client.produce('cdc-count-tombstones', { id: 2, _op: 'insert' })
      await client.produce('cdc-count-tombstones', { id: 1, _op: 'delete' })
      await client.produce('cdc-count-tombstones', { id: 3, _op: 'insert' })
      await client.produce('cdc-count-tombstones', { id: 2, _op: 'delete' })

      const deleteCount = await client.count('cdc-count-tombstones', { _op: 'delete' })
      const insertCount = await client.count('cdc-count-tombstones', { _op: 'insert' })

      expect(deleteCount).toBe(2)
      expect(insertCount).toBe(3)
    })
  })

  describe('Backward Compatibility', () => {
    it('should work without CDC fields (regular messages)', async () => {
      // Messages without CDC fields should work normally
      await client.produce('regular-topic', { userId: 'user-1', action: 'click' })
      await client.produce('regular-topic', { userId: 'user-2', action: 'view' })

      const messages = []
      for await (const msg of client.find<{ userId: string; action: string }>('regular-topic')) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
      expect(messages[0]._value.userId).toBe('user-1')
      // No _op field should be present
      expect((messages[0]._value as any)._op).toBeUndefined()
    })

    it('should allow mixing CDC and non-CDC messages', async () => {
      await client.produce('mixed-topic', { data: 'regular message' })
      await client.produce('mixed-topic', { data: 'cdc insert', _op: 'insert' })
      await client.produce('mixed-topic', { data: 'another regular' })

      const messages = []
      for await (const msg of client.find<{ data: string; _op?: string }>('mixed-topic')) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(3)
      expect(messages[0]._value._op).toBeUndefined()
      expect(messages[1]._value._op).toBe('insert')
      expect(messages[2]._value._op).toBeUndefined()
    })
  })

  describe('CDC with $in operator for operation types', () => {
    let inQueryTopic: string

    beforeEach(async () => {
      inQueryTopic = uniqueTopic('cdc-in-query')
      await client.produce(inQueryTopic, { id: 1, _op: 'insert' })
      await client.produce(inQueryTopic, { id: 2, _op: 'update' })
      await client.produce(inQueryTopic, { id: 3, _op: 'delete' })
      await client.produce(inQueryTopic, { id: 4, _op: 'insert' })
    })

    it('should filter using $in for multiple operation types', async () => {
      const writeOps = []
      for await (const msg of client.find<{ id: number; _op: string }>(inQueryTopic, {
        _op: { $in: ['insert', 'update'] },
      })) {
        writeOps.push(msg)
      }

      expect(writeOps).toHaveLength(3)
      expect(writeOps.every(m => m._value._op === 'insert' || m._value._op === 'update')).toBe(true)
    })
  })
})
