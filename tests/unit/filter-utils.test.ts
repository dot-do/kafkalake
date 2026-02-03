/**
 * Tests for filter utility functions
 *
 * Comprehensive tests for shared filter matching logic used across:
 * - local/index.ts
 * - webhook/index.ts
 * - partition/index.ts
 */

import { describe, it, expect } from 'vitest'
import {
  matchesValueFilter,
  matchesMessageFilter,
} from '../../src/utils/filter-utils.js'
import type { KafkaLakeMessage, QueryFilter } from '../../src/types.js'

/**
 * Helper to create a test message
 */
function createMessage<T>(
  value: T,
  overrides: Partial<KafkaLakeMessage<T>> = {}
): KafkaLakeMessage<T> {
  return {
    _offset: 0n,
    _ts: BigInt(Date.now()) * 1_000_000n,
    _partition: 0,
    _value: value,
    ...overrides,
  }
}

describe('Filter Utilities', () => {
  describe('matchesValueFilter', () => {
    describe('direct equality', () => {
      it('should match simple field equality', () => {
        const value = { action: 'click', count: 5 }
        expect(matchesValueFilter(value, { action: 'click' })).toBe(true)
        expect(matchesValueFilter(value, { action: 'scroll' })).toBe(false)
      })

      it('should match multiple field equality', () => {
        const value = { action: 'click', count: 5, active: true }
        expect(matchesValueFilter(value, { action: 'click', count: 5 })).toBe(true)
        expect(matchesValueFilter(value, { action: 'click', count: 10 })).toBe(false)
      })

      it('should match with null field value', () => {
        const value = { action: null, count: 5 }
        expect(matchesValueFilter(value, { action: null })).toBe(true)
        expect(matchesValueFilter(value, { action: 'click' })).toBe(false)
      })
    })

    describe('$eq operator', () => {
      it('should match with $eq operator', () => {
        const value = { action: 'click' }
        expect(matchesValueFilter(value, { action: { $eq: 'click' } })).toBe(true)
        expect(matchesValueFilter(value, { action: { $eq: 'scroll' } })).toBe(false)
      })

      it('should match null with $eq', () => {
        const value = { action: null }
        expect(matchesValueFilter(value, { action: { $eq: null } })).toBe(true)
      })
    })

    describe('$ne operator', () => {
      it('should match with $ne operator', () => {
        const value = { action: 'click' }
        expect(matchesValueFilter(value, { action: { $ne: 'scroll' } })).toBe(true)
        expect(matchesValueFilter(value, { action: { $ne: 'click' } })).toBe(false)
      })

      it('should handle null with $ne', () => {
        const value = { action: null }
        expect(matchesValueFilter(value, { action: { $ne: 'click' } })).toBe(true)
        expect(matchesValueFilter(value, { action: { $ne: null } })).toBe(false)
      })
    })

    describe('$gt operator', () => {
      it('should match with $gt operator for numbers', () => {
        const value = { count: 10 }
        expect(matchesValueFilter(value, { count: { $gt: 5 } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $gt: 10 } })).toBe(false)
        expect(matchesValueFilter(value, { count: { $gt: 15 } })).toBe(false)
      })

      it('should handle bigint with $gt', () => {
        const value = { offset: 100n }
        expect(matchesValueFilter(value, { offset: { $gt: 50n } })).toBe(true)
        expect(matchesValueFilter(value, { offset: { $gt: 100n } })).toBe(false)
      })
    })

    describe('$gte operator', () => {
      it('should match with $gte operator for numbers', () => {
        const value = { count: 10 }
        expect(matchesValueFilter(value, { count: { $gte: 5 } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $gte: 10 } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $gte: 15 } })).toBe(false)
      })

      it('should handle bigint with $gte', () => {
        const value = { offset: 100n }
        expect(matchesValueFilter(value, { offset: { $gte: 100n } })).toBe(true)
        expect(matchesValueFilter(value, { offset: { $gte: 101n } })).toBe(false)
      })
    })

    describe('$lt operator', () => {
      it('should match with $lt operator for numbers', () => {
        const value = { count: 10 }
        expect(matchesValueFilter(value, { count: { $lt: 15 } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $lt: 10 } })).toBe(false)
        expect(matchesValueFilter(value, { count: { $lt: 5 } })).toBe(false)
      })

      it('should handle bigint with $lt', () => {
        const value = { offset: 100n }
        expect(matchesValueFilter(value, { offset: { $lt: 150n } })).toBe(true)
        expect(matchesValueFilter(value, { offset: { $lt: 100n } })).toBe(false)
      })
    })

    describe('$lte operator', () => {
      it('should match with $lte operator for numbers', () => {
        const value = { count: 10 }
        expect(matchesValueFilter(value, { count: { $lte: 15 } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $lte: 10 } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $lte: 5 } })).toBe(false)
      })

      it('should handle bigint with $lte', () => {
        const value = { offset: 100n }
        expect(matchesValueFilter(value, { offset: { $lte: 100n } })).toBe(true)
        expect(matchesValueFilter(value, { offset: { $lte: 99n } })).toBe(false)
      })
    })

    describe('$in operator', () => {
      it('should match when value is in array', () => {
        const value = { status: 'active' }
        expect(matchesValueFilter(value, { status: { $in: ['active', 'pending'] } })).toBe(true)
        expect(matchesValueFilter(value, { status: { $in: ['inactive', 'deleted'] } })).toBe(false)
      })

      it('should match numbers in array', () => {
        const value = { code: 200 }
        expect(matchesValueFilter(value, { code: { $in: [200, 201, 202] } })).toBe(true)
        expect(matchesValueFilter(value, { code: { $in: [400, 404, 500] } })).toBe(false)
      })

      it('should match null in array', () => {
        const value = { status: null }
        expect(matchesValueFilter(value, { status: { $in: [null, 'pending'] } })).toBe(true)
      })
    })

    describe('$nin operator', () => {
      it('should match when value is not in array', () => {
        const value = { status: 'active' }
        expect(matchesValueFilter(value, { status: { $nin: ['inactive', 'deleted'] } })).toBe(true)
        expect(matchesValueFilter(value, { status: { $nin: ['active', 'pending'] } })).toBe(false)
      })

      it('should match numbers not in array', () => {
        const value = { code: 200 }
        expect(matchesValueFilter(value, { code: { $nin: [400, 404, 500] } })).toBe(true)
        expect(matchesValueFilter(value, { code: { $nin: [200, 201, 202] } })).toBe(false)
      })
    })

    describe('$exists operator', () => {
      it('should match when field exists', () => {
        const value = { name: 'test', count: 5 }
        expect(matchesValueFilter(value, { name: { $exists: true } })).toBe(true)
        expect(matchesValueFilter(value, { missing: { $exists: true } })).toBe(false)
      })

      it('should match when field does not exist', () => {
        const value = { name: 'test' }
        expect(matchesValueFilter(value, { missing: { $exists: false } })).toBe(true)
        expect(matchesValueFilter(value, { name: { $exists: false } })).toBe(false)
      })

      it('should treat null as existing', () => {
        const value = { name: null }
        // null is considered as existing (field is present, just has null value)
        // The field exists in the object, its value is just null
        expect(matchesValueFilter(value, { name: { $exists: true } })).toBe(true)
        expect(matchesValueFilter(value, { name: { $exists: false } })).toBe(false)
      })

      it('should treat undefined as not existing', () => {
        const value = { name: undefined }
        expect(matchesValueFilter(value, { name: { $exists: true } })).toBe(false)
        expect(matchesValueFilter(value, { name: { $exists: false } })).toBe(true)
      })
    })

    describe('$regex operator', () => {
      it('should match with regex pattern', () => {
        const value = { email: 'user@example.com' }
        expect(matchesValueFilter(value, { email: { $regex: '@example\\.com$' } })).toBe(true)
        expect(matchesValueFilter(value, { email: { $regex: '@other\\.com$' } })).toBe(false)
      })

      it('should match partial strings', () => {
        const value = { message: 'Hello World' }
        expect(matchesValueFilter(value, { message: { $regex: 'World' } })).toBe(true)
        expect(matchesValueFilter(value, { message: { $regex: '^Hello' } })).toBe(true)
        expect(matchesValueFilter(value, { message: { $regex: 'Goodbye' } })).toBe(false)
      })

      it('should handle numbers converted to string for regex', () => {
        const value = { code: 404 }
        expect(matchesValueFilter(value, { code: { $regex: '40' } })).toBe(true)
        expect(matchesValueFilter(value, { code: { $regex: '500' } })).toBe(false)
      })

      it('should handle null in regex matching', () => {
        const value = { name: null }
        expect(matchesValueFilter(value, { name: { $regex: 'null' } })).toBe(true)
      })
    })

    describe('combined operators', () => {
      it('should match with multiple operators on same field', () => {
        const value = { count: 50 }
        expect(matchesValueFilter(value, { count: { $gt: 10, $lt: 100 } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $gt: 10, $lt: 40 } })).toBe(false)
      })

      it('should match with operators on multiple fields', () => {
        const value = { count: 50, status: 'active' }
        expect(matchesValueFilter(value, {
          count: { $gte: 50 },
          status: { $in: ['active', 'pending'] },
        })).toBe(true)
        expect(matchesValueFilter(value, {
          count: { $gte: 50 },
          status: { $in: ['inactive'] },
        })).toBe(false)
      })
    })

    describe('edge cases', () => {
      it('should return false for non-object values', () => {
        expect(matchesValueFilter(null, { field: 'value' })).toBe(false)
        expect(matchesValueFilter('string', { field: 'value' })).toBe(false)
        expect(matchesValueFilter(123, { field: 'value' })).toBe(false)
        expect(matchesValueFilter(undefined, { field: 'value' })).toBe(false)
      })

      it('should return true for empty filter', () => {
        const value = { action: 'click' }
        expect(matchesValueFilter(value, {})).toBe(true)
      })

      it('should handle nested objects (shallow comparison)', () => {
        const value = { user: { name: 'test', age: 25 } }
        // Direct nested object comparison - objects are compared by reference
        const nestedObj = { name: 'test', age: 25 }
        expect(matchesValueFilter(value, { user: nestedObj })).toBe(false) // Different reference
      })

      it('should handle array field values', () => {
        const value = { tags: ['a', 'b', 'c'] }
        // Arrays can be matched via $in on element basis or direct equality
        expect(matchesValueFilter(value, { tags: { $exists: true } })).toBe(true)
      })
    })
  })

  describe('matchesMessageFilter', () => {
    describe('filtering on _value fields', () => {
      it('should match simple field in value', () => {
        const message = createMessage({ action: 'click', count: 5 })
        expect(matchesMessageFilter(message, { action: 'click' })).toBe(true)
        expect(matchesMessageFilter(message, { action: 'scroll' })).toBe(false)
      })

      it('should match with operators on value fields', () => {
        const message = createMessage({ count: 50 })
        expect(matchesMessageFilter(message, { count: { $gt: 25 } })).toBe(true)
        expect(matchesMessageFilter(message, { count: { $lt: 25 } })).toBe(false)
      })
    })

    describe('filtering on system fields', () => {
      it('should filter on _offset', () => {
        const message = createMessage({ data: 'test' }, { _offset: 100n })
        expect(matchesMessageFilter(message, { _offset: 100n })).toBe(true)
        expect(matchesMessageFilter(message, { _offset: 50n })).toBe(false)
      })

      it('should filter on _offset with operators', () => {
        const message = createMessage({ data: 'test' }, { _offset: 100n })
        expect(matchesMessageFilter(message, { _offset: { $gte: 100n } })).toBe(true)
        expect(matchesMessageFilter(message, { _offset: { $gt: 100n } })).toBe(false)
        expect(matchesMessageFilter(message, { _offset: { $lt: 200n } })).toBe(true)
      })

      it('should filter on _ts', () => {
        const ts = BigInt(Date.now()) * 1_000_000n
        const message = createMessage({ data: 'test' }, { _ts: ts })
        expect(matchesMessageFilter(message, { _ts: ts })).toBe(true)
        expect(matchesMessageFilter(message, { _ts: { $gte: ts } })).toBe(true)
      })

      it('should filter on _partition', () => {
        const message = createMessage({ data: 'test' }, { _partition: 3 })
        expect(matchesMessageFilter(message, { _partition: 3 })).toBe(true)
        expect(matchesMessageFilter(message, { _partition: 0 })).toBe(false)
        expect(matchesMessageFilter(message, { _partition: { $in: [1, 2, 3] } })).toBe(true)
      })

      it('should filter on _key', () => {
        const message = createMessage({ data: 'test' }, { _key: 'user-123' })
        expect(matchesMessageFilter(message, { _key: 'user-123' })).toBe(true)
        expect(matchesMessageFilter(message, { _key: 'user-456' })).toBe(false)
      })

      it('should filter on _key with $exists', () => {
        const withKey = createMessage({ data: 'test' }, { _key: 'key-1' })
        const withoutKey = createMessage({ data: 'test' })
        expect(matchesMessageFilter(withKey, { _key: { $exists: true } })).toBe(true)
        expect(matchesMessageFilter(withoutKey, { _key: { $exists: true } })).toBe(false)
        expect(matchesMessageFilter(withoutKey, { _key: { $exists: false } })).toBe(true)
      })
    })

    describe('combining system and value fields', () => {
      it('should filter on both system and value fields', () => {
        const message = createMessage({ action: 'click', count: 5 }, {
          _offset: 100n,
          _partition: 2,
        })
        expect(matchesMessageFilter(message, {
          _offset: { $gte: 50n },
          _partition: 2,
          action: 'click',
        })).toBe(true)

        expect(matchesMessageFilter(message, {
          _offset: { $gte: 50n },
          _partition: 3, // Wrong partition
          action: 'click',
        })).toBe(false)
      })
    })

    describe('undefined filter', () => {
      it('should return true when filter is undefined', () => {
        const message = createMessage({ data: 'test' })
        expect(matchesMessageFilter(message, undefined)).toBe(true)
        expect(matchesMessageFilter(message)).toBe(true)
      })
    })

    describe('empty filter', () => {
      it('should return true for empty filter', () => {
        const message = createMessage({ data: 'test' })
        expect(matchesMessageFilter(message, {})).toBe(true)
      })
    })

    describe('edge cases', () => {
      it('should handle non-object _value', () => {
        const stringMessage = createMessage('just a string')
        expect(matchesMessageFilter(stringMessage, { someField: 'value' })).toBe(false)
        expect(matchesMessageFilter(stringMessage, { _offset: 0n })).toBe(true)
      })

      it('should handle null _value', () => {
        const nullMessage = createMessage(null)
        expect(matchesMessageFilter(nullMessage, { someField: 'value' })).toBe(false)
        expect(matchesMessageFilter(nullMessage, { _offset: 0n })).toBe(true)
      })

      it('should handle array _value', () => {
        const arrayMessage = createMessage([1, 2, 3])
        // Arrays are not objects with string keys, so field access won't work
        expect(matchesMessageFilter(arrayMessage, { someField: 'value' })).toBe(false)
        // But system fields should still work
        expect(matchesMessageFilter(arrayMessage, { _offset: 0n })).toBe(true)
      })
    })
  })
})
