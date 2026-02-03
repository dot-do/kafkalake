/**
 * Unit tests for aggregation pipeline
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { KafkaLakeClient } from '../../src/client/index.js'
import {
  executePipeline,
  executeMatch,
  executeGroup,
  executeSort,
  executeLimit,
  executeSkip,
  executeProject,
  executeUnwind,
  executeCount,
  messageToDocument,
  type AggregateDocument,
} from '../../src/aggregation/index.js'

describe('Aggregation Pipeline', () => {
  describe('Stage Executors', () => {
    describe('executeMatch', () => {
      it('should filter documents by equality', () => {
        const docs: AggregateDocument[] = [
          { type: 'click', count: 1 },
          { type: 'view', count: 2 },
          { type: 'click', count: 3 },
        ]

        const result = executeMatch({ type: 'click' })(docs)

        expect(result).toHaveLength(2)
        expect(result[0].type).toBe('click')
        expect(result[1].type).toBe('click')
      })

      it('should filter with comparison operators', () => {
        const docs: AggregateDocument[] = [
          { value: 10 },
          { value: 20 },
          { value: 30 },
        ]

        const result = executeMatch({ value: { $gt: 15 } })(docs)

        expect(result).toHaveLength(2)
        expect(result[0].value).toBe(20)
        expect(result[1].value).toBe(30)
      })

      it('should filter with $in operator', () => {
        const docs: AggregateDocument[] = [
          { status: 'active' },
          { status: 'pending' },
          { status: 'inactive' },
        ]

        const result = executeMatch({ status: { $in: ['active', 'pending'] } })(docs)

        expect(result).toHaveLength(2)
      })
    })

    describe('executeGroup', () => {
      it('should group by single field', () => {
        const docs: AggregateDocument[] = [
          { userId: 'a', amount: 10 },
          { userId: 'b', amount: 20 },
          { userId: 'a', amount: 15 },
        ]

        const result = executeGroup({
          _id: '$userId',
          total: { $sum: '$amount' },
        })(docs)

        expect(result).toHaveLength(2)
        const groupA = result.find((r) => r._id === 'a')
        const groupB = result.find((r) => r._id === 'b')
        expect(groupA?.total).toBe(25)
        expect(groupB?.total).toBe(20)
      })

      it('should compute $count', () => {
        const docs: AggregateDocument[] = [
          { userId: 'a' },
          { userId: 'b' },
          { userId: 'a' },
        ]

        const result = executeGroup({
          _id: '$userId',
          count: { $count: {} },
        })(docs)

        const groupA = result.find((r) => r._id === 'a')
        const groupB = result.find((r) => r._id === 'b')
        expect(groupA?.count).toBe(2)
        expect(groupB?.count).toBe(1)
      })

      it('should compute $avg', () => {
        const docs: AggregateDocument[] = [
          { category: 'x', value: 10 },
          { category: 'x', value: 20 },
          { category: 'x', value: 30 },
        ]

        const result = executeGroup({
          _id: '$category',
          average: { $avg: '$value' },
        })(docs)

        expect(result).toHaveLength(1)
        expect(result[0].average).toBe(20)
      })

      it('should compute $min and $max', () => {
        const docs: AggregateDocument[] = [
          { type: 'a', score: 50 },
          { type: 'a', score: 100 },
          { type: 'a', score: 25 },
        ]

        const result = executeGroup({
          _id: '$type',
          minScore: { $min: '$score' },
          maxScore: { $max: '$score' },
        })(docs)

        expect(result[0].minScore).toBe(25)
        expect(result[0].maxScore).toBe(100)
      })

      it('should compute $first and $last', () => {
        const docs: AggregateDocument[] = [
          { group: 1, name: 'first' },
          { group: 1, name: 'middle' },
          { group: 1, name: 'last' },
        ]

        const result = executeGroup({
          _id: '$group',
          firstName: { $first: '$name' },
          lastName: { $last: '$name' },
        })(docs)

        expect(result[0].firstName).toBe('first')
        expect(result[0].lastName).toBe('last')
      })

      it('should compute $push', () => {
        const docs: AggregateDocument[] = [
          { category: 'fruit', name: 'apple' },
          { category: 'fruit', name: 'banana' },
          { category: 'vegetable', name: 'carrot' },
        ]

        const result = executeGroup({
          _id: '$category',
          items: { $push: '$name' },
        })(docs)

        const fruits = result.find((r) => r._id === 'fruit')
        expect(fruits?.items).toEqual(['apple', 'banana'])
      })

      it('should group all with _id: null', () => {
        const docs: AggregateDocument[] = [
          { value: 10 },
          { value: 20 },
          { value: 30 },
        ]

        const result = executeGroup({
          _id: null,
          total: { $sum: '$value' },
          count: { $count: {} },
        })(docs)

        expect(result).toHaveLength(1)
        expect(result[0]._id).toBe(null)
        expect(result[0].total).toBe(60)
        expect(result[0].count).toBe(3)
      })
    })

    describe('executeSort', () => {
      it('should sort ascending', () => {
        const docs: AggregateDocument[] = [
          { value: 30 },
          { value: 10 },
          { value: 20 },
        ]

        const result = executeSort({ value: 1 })(docs)

        expect(result[0].value).toBe(10)
        expect(result[1].value).toBe(20)
        expect(result[2].value).toBe(30)
      })

      it('should sort descending', () => {
        const docs: AggregateDocument[] = [
          { value: 10 },
          { value: 30 },
          { value: 20 },
        ]

        const result = executeSort({ value: -1 })(docs)

        expect(result[0].value).toBe(30)
        expect(result[1].value).toBe(20)
        expect(result[2].value).toBe(10)
      })

      it('should sort by multiple fields', () => {
        const docs: AggregateDocument[] = [
          { category: 'a', value: 2 },
          { category: 'b', value: 1 },
          { category: 'a', value: 1 },
        ]

        const result = executeSort({ category: 1, value: 1 })(docs)

        expect(result[0]).toEqual({ category: 'a', value: 1 })
        expect(result[1]).toEqual({ category: 'a', value: 2 })
        expect(result[2]).toEqual({ category: 'b', value: 1 })
      })
    })

    describe('executeLimit', () => {
      it('should limit results', () => {
        const docs: AggregateDocument[] = [
          { value: 1 },
          { value: 2 },
          { value: 3 },
        ]

        const result = executeLimit(2)(docs)

        expect(result).toHaveLength(2)
        expect(result[0].value).toBe(1)
        expect(result[1].value).toBe(2)
      })
    })

    describe('executeSkip', () => {
      it('should skip results', () => {
        const docs: AggregateDocument[] = [
          { value: 1 },
          { value: 2 },
          { value: 3 },
        ]

        const result = executeSkip(1)(docs)

        expect(result).toHaveLength(2)
        expect(result[0].value).toBe(2)
        expect(result[1].value).toBe(3)
      })
    })

    describe('executeProject', () => {
      it('should include specified fields', () => {
        const docs: AggregateDocument[] = [
          { _id: 1, name: 'test', secret: 'hidden' },
        ]

        const result = executeProject({ name: 1 })(docs)

        expect(result[0]).toEqual({ _id: 1, name: 'test' })
      })

      it('should exclude specified fields', () => {
        const docs: AggregateDocument[] = [
          { _id: 1, name: 'test', secret: 'hidden' },
        ]

        const result = executeProject({ secret: 0 })(docs)

        expect(result[0]).toEqual({ _id: 1, name: 'test' })
      })

      it('should support field expressions', () => {
        const docs: AggregateDocument[] = [
          { firstName: 'John', lastName: 'Doe' },
        ]

        const result = executeProject({
          first: '$firstName',
          _id: 0,
        })(docs)

        expect(result[0].first).toBe('John')
        expect(result[0]._id).toBeUndefined()
      })
    })

    describe('executeUnwind', () => {
      it('should unwind array field', () => {
        const docs: AggregateDocument[] = [
          { name: 'test', tags: ['a', 'b', 'c'] },
        ]

        const result = executeUnwind('$tags')(docs)

        expect(result).toHaveLength(3)
        expect(result[0].tags).toBe('a')
        expect(result[1].tags).toBe('b')
        expect(result[2].tags).toBe('c')
      })

      it('should preserve null and empty arrays when configured', () => {
        const docs: AggregateDocument[] = [
          { name: 'empty', tags: [] },
          { name: 'null', tags: null },
        ]

        const result = executeUnwind({
          path: '$tags',
          preserveNullAndEmptyArrays: true,
        })(docs)

        expect(result).toHaveLength(2)
      })
    })

    describe('executeCount', () => {
      it('should count documents', () => {
        const docs: AggregateDocument[] = [
          { value: 1 },
          { value: 2 },
          { value: 3 },
        ]

        const result = executeCount('total')(docs)

        expect(result).toHaveLength(1)
        expect(result[0].total).toBe(3)
      })
    })
  })

  describe('executePipeline', () => {
    it('should execute multiple stages in order', () => {
      const docs: AggregateDocument[] = [
        { type: 'purchase', amount: 100 },
        { type: 'purchase', amount: 200 },
        { type: 'refund', amount: 50 },
        { type: 'purchase', amount: 150 },
      ]

      const result = executePipeline(docs, [
        { $match: { type: 'purchase' } },
        { $group: { _id: null, total: { $sum: '$amount' }, count: { $count: {} } } },
      ])

      expect(result).toHaveLength(1)
      expect(result[0].total).toBe(450)
      expect(result[0].count).toBe(3)
    })

    it('should handle complex pipeline', () => {
      const docs: AggregateDocument[] = [
        { userId: 'a', type: 'purchase', amount: 100 },
        { userId: 'b', type: 'purchase', amount: 200 },
        { userId: 'a', type: 'purchase', amount: 50 },
        { userId: 'c', type: 'purchase', amount: 300 },
        { userId: 'b', type: 'refund', amount: 20 },
      ]

      const result = executePipeline(docs, [
        { $match: { type: 'purchase' } },
        { $group: { _id: '$userId', total: { $sum: '$amount' } } },
        { $sort: { total: -1 } },
        { $limit: 2 },
      ])

      expect(result).toHaveLength(2)
      expect(result[0]._id).toBe('c')
      expect(result[0].total).toBe(300)
      expect(result[1]._id).toBe('b')
      expect(result[1].total).toBe(200)
    })
  })

  describe('messageToDocument', () => {
    it('should convert message to document with flattened value', () => {
      const msg = {
        _offset: 1n,
        _ts: 1000n,
        _partition: 0,
        _key: 'test-key',
        _value: { type: 'event', data: 'hello' },
      }

      const doc = messageToDocument(msg)

      expect(doc._offset).toBe(1n)
      expect(doc._ts).toBe(1000n)
      expect(doc._partition).toBe(0)
      expect(doc._key).toBe('test-key')
      expect(doc.type).toBe('event')
      expect(doc.data).toBe('hello')
    })

    it('should handle non-object values', () => {
      const msg = {
        _offset: 1n,
        _ts: 1000n,
        _partition: 0,
        _value: 'simple string',
      }

      const doc = messageToDocument(msg)

      expect(doc._value).toBe('simple string')
    })
  })
})

describe('KafkaLakeClient.aggregate', () => {
  let client: KafkaLakeClient

  beforeEach(() => {
    client = new KafkaLakeClient()
  })

  it('should execute aggregation pipeline on topic', async () => {
    // Produce some test data
    await client.produce('events', { type: 'purchase', userId: 'a', amount: 100 })
    await client.produce('events', { type: 'purchase', userId: 'b', amount: 200 })
    await client.produce('events', { type: 'purchase', userId: 'a', amount: 150 })
    await client.produce('events', { type: 'refund', userId: 'a', amount: 50 })

    // Run aggregation
    const results = await client.aggregate('events', [
      { $match: { type: 'purchase' } },
      { $group: { _id: '$userId', total: { $sum: '$amount' }, count: { $count: {} } } },
      { $sort: { total: -1 } },
    ])

    expect(results).toHaveLength(2)
    expect(results[0]._id).toBe('a')
    expect(results[0].total).toBe(250)
    expect(results[0].count).toBe(2)
    expect(results[1]._id).toBe('b')
    expect(results[1].total).toBe(200)
    expect(results[1].count).toBe(1)
  })

  it('should handle empty results', async () => {
    await client.produce('empty-test', { type: 'x' })

    const results = await client.aggregate('empty-test', [
      { $match: { type: 'nonexistent' } },
    ])

    expect(results).toHaveLength(0)
  })

  it('should compute global aggregations', async () => {
    await client.produce('metrics', { value: 10 })
    await client.produce('metrics', { value: 20 })
    await client.produce('metrics', { value: 30 })

    const results = await client.aggregate('metrics', [
      {
        $group: {
          _id: null,
          total: { $sum: '$value' },
          avg: { $avg: '$value' },
          min: { $min: '$value' },
          max: { $max: '$value' },
          count: { $count: {} },
        },
      },
    ])

    expect(results).toHaveLength(1)
    expect(results[0].total).toBe(60)
    expect(results[0].avg).toBe(20)
    expect(results[0].min).toBe(10)
    expect(results[0].max).toBe(30)
    expect(results[0].count).toBe(3)
  })

  it('should support $limit', async () => {
    await client.produce('limit-test', { value: 1 })
    await client.produce('limit-test', { value: 2 })
    await client.produce('limit-test', { value: 3 })

    const results = await client.aggregate('limit-test', [
      { $sort: { value: 1 } },
      { $limit: 2 },
    ])

    expect(results).toHaveLength(2)
    expect(results[0].value).toBe(1)
    expect(results[1].value).toBe(2)
  })

  it('should support $skip', async () => {
    await client.produce('skip-test', { value: 1 })
    await client.produce('skip-test', { value: 2 })
    await client.produce('skip-test', { value: 3 })

    const results = await client.aggregate('skip-test', [
      { $sort: { value: 1 } },
      { $skip: 1 },
    ])

    expect(results).toHaveLength(2)
    expect(results[0].value).toBe(2)
    expect(results[1].value).toBe(3)
  })

  it('should support $project', async () => {
    await client.produce('project-test', { name: 'test', secret: 'hidden', data: 123 })

    const results = await client.aggregate('project-test', [
      { $project: { name: 1, data: 1, _offset: 0, _ts: 0, _partition: 0 } },
    ])

    expect(results).toHaveLength(1)
    expect(results[0].name).toBe('test')
    expect(results[0].data).toBe(123)
    expect(results[0].secret).toBeUndefined()
  })
})
