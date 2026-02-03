/**
 * Advanced Predicate Pushdown Tests
 *
 * Tests for complex filter operators including:
 * - Logical operators ($and, $or, $not, nested combinations)
 * - Nested field access (dot notation, array index, deep nesting)
 * - Array operators ($elemMatch, $all, $size)
 * - Type checking ($type, null vs undefined vs missing)
 * - Edge cases (system fields, mixed filters, empty filters, no-match filters)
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

describe('Predicate Pushdown Advanced Tests', () => {
  // ==========================================================================
  // 1. Logical Operators
  // ==========================================================================
  describe('Logical Operators', () => {
    describe('$and operator', () => {
      it('should match when all conditions are true', () => {
        const value = { status: 'active', count: 10, type: 'user' }
        const filter: QueryFilter = {
          $and: [
            { status: 'active' },
            { count: { $gte: 5 } },
            { type: 'user' },
          ],
        }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })

      it('should not match when any condition is false', () => {
        const value = { status: 'active', count: 3, type: 'user' }
        const filter: QueryFilter = {
          $and: [
            { status: 'active' },
            { count: { $gte: 5 } }, // This fails
            { type: 'user' },
          ],
        }
        expect(matchesValueFilter(value, filter)).toBe(false)
      })

      it('should handle empty $and array', () => {
        const value = { status: 'active' }
        const filter: QueryFilter = { $and: [] }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })

      it('should handle single condition in $and', () => {
        const value = { status: 'active' }
        const filter: QueryFilter = { $and: [{ status: 'active' }] }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })
    })

    describe('$or operator', () => {
      it('should match when any condition is true', () => {
        const value = { status: 'pending', priority: 'high' }
        const filter: QueryFilter = {
          $or: [
            { status: 'active' },
            { priority: 'high' },
          ],
        }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })

      it('should not match when all conditions are false', () => {
        const value = { status: 'pending', priority: 'low' }
        const filter: QueryFilter = {
          $or: [
            { status: 'active' },
            { priority: 'high' },
          ],
        }
        expect(matchesValueFilter(value, filter)).toBe(false)
      })

      it('should handle empty $or array', () => {
        const value = { status: 'active' }
        const filter: QueryFilter = { $or: [] }
        // Empty $or should match nothing (no conditions to satisfy)
        expect(matchesValueFilter(value, filter)).toBe(false)
      })

      it('should handle multiple matching conditions in $or', () => {
        const value = { status: 'active', priority: 'high' }
        const filter: QueryFilter = {
          $or: [
            { status: 'active' },
            { priority: 'high' },
          ],
        }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })
    })

    describe('$not operator', () => {
      it('should negate equality condition', () => {
        const value = { status: 'pending' }
        expect(matchesValueFilter(value, { status: { $not: { $eq: 'active' } } })).toBe(true)
        expect(matchesValueFilter(value, { status: { $not: { $eq: 'pending' } } })).toBe(false)
      })

      it('should negate comparison operators', () => {
        const value = { count: 5 }
        expect(matchesValueFilter(value, { count: { $not: { $gt: 10 } } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $not: { $lt: 10 } } })).toBe(false)
      })

      it('should negate $in operator', () => {
        const value = { status: 'pending' }
        expect(matchesValueFilter(value, { status: { $not: { $in: ['active', 'deleted'] } } })).toBe(true)
        expect(matchesValueFilter(value, { status: { $not: { $in: ['pending', 'active'] } } })).toBe(false)
      })

      it('should negate $regex operator', () => {
        const value = { email: 'user@test.com' }
        expect(matchesValueFilter(value, { email: { $not: { $regex: '@example\\.com$' } } })).toBe(true)
        expect(matchesValueFilter(value, { email: { $not: { $regex: '@test\\.com$' } } })).toBe(false)
      })
    })

    describe('Nested $and/$or combinations', () => {
      it('should handle $and inside $or', () => {
        const value = { status: 'active', tier: 'premium', country: 'US' }
        const filter: QueryFilter = {
          $or: [
            { $and: [{ status: 'active' }, { tier: 'premium' }] },
            { $and: [{ status: 'pending' }, { country: 'US' }] },
          ],
        }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })

      it('should handle $or inside $and', () => {
        const value = { status: 'active', region: 'west', type: 'admin' }
        const filter: QueryFilter = {
          $and: [
            { $or: [{ status: 'active' }, { status: 'pending' }] },
            { $or: [{ region: 'west' }, { region: 'east' }] },
          ],
        }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })

      it('should handle deeply nested logical operators', () => {
        const value = { a: 1, b: 2, c: 3, d: 4 }
        const filter: QueryFilter = {
          $and: [
            {
              $or: [
                { $and: [{ a: 1 }, { b: 2 }] },
                { $and: [{ c: 3 }, { d: 5 }] },
              ],
            },
            { c: 3 },
          ],
        }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })

      it('should handle $not with $and/$or', () => {
        const value = { status: 'pending', priority: 'low' }
        const filter: QueryFilter = {
          $not: {
            $and: [{ status: 'active' }, { priority: 'high' }],
          },
        }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })
    })
  })

  // ==========================================================================
  // 2. Nested Field Access
  // ==========================================================================
  describe('Nested Field Access', () => {
    describe('Dot notation for nested objects', () => {
      it('should access nested object fields with dot notation', () => {
        const value = { user: { address: { city: 'NYC', zip: '10001' } } }
        expect(matchesValueFilter(value, { 'user.address.city': 'NYC' })).toBe(true)
        expect(matchesValueFilter(value, { 'user.address.city': 'LA' })).toBe(false)
      })

      it('should support operators on nested fields', () => {
        const value = { user: { profile: { age: 25 } } }
        expect(matchesValueFilter(value, { 'user.profile.age': { $gte: 18 } })).toBe(true)
        expect(matchesValueFilter(value, { 'user.profile.age': { $lt: 18 } })).toBe(false)
      })

      it('should handle missing nested paths gracefully', () => {
        const value = { user: { name: 'John' } }
        expect(matchesValueFilter(value, { 'user.profile.age': { $exists: true } })).toBe(false)
        expect(matchesValueFilter(value, { 'user.profile.age': { $exists: false } })).toBe(true)
      })

      it('should return false for non-object intermediate values', () => {
        const value = { user: 'not an object' }
        expect(matchesValueFilter(value, { 'user.name': 'John' })).toBe(false)
      })
    })

    describe('Array index access', () => {
      it('should access array elements by index with dot notation', () => {
        const value = { items: [{ price: 10 }, { price: 20 }, { price: 30 }] }
        expect(matchesValueFilter(value, { 'items.0.price': 10 })).toBe(true)
        expect(matchesValueFilter(value, { 'items.1.price': 20 })).toBe(true)
        expect(matchesValueFilter(value, { 'items.2.price': 30 })).toBe(true)
      })

      it('should support operators on array element fields', () => {
        const value = { items: [{ price: 10 }, { price: 50 }, { price: 100 }] }
        expect(matchesValueFilter(value, { 'items.1.price': { $gt: 25 } })).toBe(true)
        expect(matchesValueFilter(value, { 'items.0.price': { $gt: 25 } })).toBe(false)
      })

      it('should handle out of bounds index access', () => {
        const value = { items: [{ price: 10 }] }
        expect(matchesValueFilter(value, { 'items.5.price': { $exists: true } })).toBe(false)
        expect(matchesValueFilter(value, { 'items.5.price': { $exists: false } })).toBe(true)
      })

      it('should access scalar array elements', () => {
        const value = { tags: ['alpha', 'beta', 'gamma'] }
        expect(matchesValueFilter(value, { 'tags.0': 'alpha' })).toBe(true)
        expect(matchesValueFilter(value, { 'tags.1': 'beta' })).toBe(true)
      })
    })

    describe('Deep nesting (5+ levels)', () => {
      it('should access deeply nested fields', () => {
        const value = {
          level1: {
            level2: {
              level3: {
                level4: {
                  level5: {
                    level6: { value: 'deep' },
                  },
                },
              },
            },
          },
        }
        expect(matchesValueFilter(value, {
          'level1.level2.level3.level4.level5.level6.value': 'deep',
        })).toBe(true)
      })

      it('should support operators on deeply nested fields', () => {
        const value = {
          a: { b: { c: { d: { e: { count: 100 } } } } },
        }
        expect(matchesValueFilter(value, {
          'a.b.c.d.e.count': { $gte: 50 },
        })).toBe(true)
      })

      it('should handle mixed array and object nesting', () => {
        const value = {
          orders: [
            {
              items: [
                { product: { details: { sku: 'ABC123' } } },
              ],
            },
          ],
        }
        expect(matchesValueFilter(value, {
          'orders.0.items.0.product.details.sku': 'ABC123',
        })).toBe(true)
      })
    })
  })

  // ==========================================================================
  // 3. Array Operators
  // ==========================================================================
  describe('Array Operators', () => {
    describe('$elemMatch operator', () => {
      it('should match array with element satisfying all conditions', () => {
        const value = {
          items: [
            { name: 'apple', price: 1.5 },
            { name: 'banana', price: 0.5 },
            { name: 'orange', price: 2.0 },
          ],
        }
        const filter: QueryFilter = {
          items: { $elemMatch: { name: 'apple', price: { $gt: 1 } } },
        }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })

      it('should not match when no single element satisfies all conditions', () => {
        const value = {
          items: [
            { name: 'apple', price: 0.5 },
            { name: 'banana', price: 2.0 },
          ],
        }
        const filter: QueryFilter = {
          items: { $elemMatch: { name: 'apple', price: { $gt: 1 } } },
        }
        expect(matchesValueFilter(value, filter)).toBe(false)
      })

      it('should handle $elemMatch on array of scalars', () => {
        const value = { scores: [75, 85, 90, 95] }
        const filter: QueryFilter = {
          scores: { $elemMatch: { $gte: 90, $lte: 95 } },
        }
        expect(matchesValueFilter(value, filter)).toBe(true)
      })

      it('should handle empty array with $elemMatch', () => {
        const value = { items: [] }
        const filter: QueryFilter = {
          items: { $elemMatch: { price: { $gt: 0 } } },
        }
        expect(matchesValueFilter(value, filter)).toBe(false)
      })
    })

    describe('$all operator', () => {
      it('should match when array contains all specified elements', () => {
        const value = { tags: ['javascript', 'typescript', 'nodejs', 'react'] }
        expect(matchesValueFilter(value, { tags: { $all: ['javascript', 'typescript'] } })).toBe(true)
      })

      it('should not match when array is missing any specified element', () => {
        const value = { tags: ['javascript', 'react'] }
        expect(matchesValueFilter(value, { tags: { $all: ['javascript', 'typescript'] } })).toBe(false)
      })

      it('should match when all elements are present regardless of order', () => {
        const value = { tags: ['c', 'a', 'b'] }
        expect(matchesValueFilter(value, { tags: { $all: ['a', 'b', 'c'] } })).toBe(true)
      })

      it('should handle empty $all array', () => {
        const value = { tags: ['any'] }
        expect(matchesValueFilter(value, { tags: { $all: [] } })).toBe(true)
      })

      it('should handle $all on empty array', () => {
        const value = { tags: [] }
        expect(matchesValueFilter(value, { tags: { $all: ['a'] } })).toBe(false)
        expect(matchesValueFilter(value, { tags: { $all: [] } })).toBe(true)
      })
    })

    describe('$size operator', () => {
      it('should match array with exact size', () => {
        const value = { items: [1, 2, 3, 4, 5] }
        expect(matchesValueFilter(value, { items: { $size: 5 } })).toBe(true)
        expect(matchesValueFilter(value, { items: { $size: 3 } })).toBe(false)
      })

      it('should handle empty array with $size', () => {
        const value = { items: [] }
        expect(matchesValueFilter(value, { items: { $size: 0 } })).toBe(true)
        expect(matchesValueFilter(value, { items: { $size: 1 } })).toBe(false)
      })

      it('should return false for non-array fields', () => {
        const value = { items: 'not an array' }
        expect(matchesValueFilter(value, { items: { $size: 1 } })).toBe(false)
      })

      it('should return false for null/undefined fields', () => {
        const value = { items: null }
        expect(matchesValueFilter(value, { items: { $size: 0 } })).toBe(false)
      })
    })
  })

  // ==========================================================================
  // 4. Type Checking
  // ==========================================================================
  describe('Type Checking', () => {
    describe('$type operator', () => {
      it('should match string type', () => {
        const value = { name: 'test', count: 5 }
        expect(matchesValueFilter(value, { name: { $type: 'string' } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $type: 'string' } })).toBe(false)
      })

      it('should match number type', () => {
        const value = { count: 42, label: 'test' }
        expect(matchesValueFilter(value, { count: { $type: 'number' } })).toBe(true)
        expect(matchesValueFilter(value, { label: { $type: 'number' } })).toBe(false)
      })

      it('should match boolean type', () => {
        const value = { active: true, status: 'enabled' }
        expect(matchesValueFilter(value, { active: { $type: 'boolean' } })).toBe(true)
        expect(matchesValueFilter(value, { active: { $type: 'bool' } })).toBe(true)
      })

      it('should match array type', () => {
        const value = { items: [1, 2, 3], count: 3 }
        expect(matchesValueFilter(value, { items: { $type: 'array' } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $type: 'array' } })).toBe(false)
      })

      it('should match object type', () => {
        const value = { user: { name: 'test' }, tags: ['a', 'b'] }
        expect(matchesValueFilter(value, { user: { $type: 'object' } })).toBe(true)
        expect(matchesValueFilter(value, { tags: { $type: 'object' } })).toBe(false)
      })

      it('should match null type', () => {
        const value = { data: null, other: 'value' }
        expect(matchesValueFilter(value, { data: { $type: 'null' } })).toBe(true)
        expect(matchesValueFilter(value, { other: { $type: 'null' } })).toBe(false)
      })

      it('should match bigint type', () => {
        const value = { offset: 100n, count: 100 }
        expect(matchesValueFilter(value, { offset: { $type: 'bigint' } })).toBe(true)
        expect(matchesValueFilter(value, { offset: { $type: 'long' } })).toBe(true)
        expect(matchesValueFilter(value, { count: { $type: 'bigint' } })).toBe(false)
      })

      it('should match BSON type numbers', () => {
        const value = { str: 'test', num: 42, arr: [1] }
        expect(matchesValueFilter(value, { str: { $type: 2 } })).toBe(true) // BSON string
        expect(matchesValueFilter(value, { num: { $type: 1 } })).toBe(true) // BSON double
        expect(matchesValueFilter(value, { arr: { $type: 4 } })).toBe(true) // BSON array
      })
    })

    describe('null vs undefined vs missing', () => {
      it('should distinguish null from undefined', () => {
        const withNull = { field: null }
        const withUndefined = { field: undefined }
        const missing = { other: 'value' }

        expect(matchesValueFilter(withNull, { field: null })).toBe(true)
        expect(matchesValueFilter(withUndefined, { field: null })).toBe(false)
        expect(matchesValueFilter(missing, { field: null })).toBe(false)
      })

      it('should match null with $eq: null', () => {
        const value = { field: null }
        expect(matchesValueFilter(value, { field: { $eq: null } })).toBe(true)
      })

      it('should differentiate $exists on null vs missing', () => {
        const withNull = { field: null }
        const missing = { other: 'value' }

        expect(matchesValueFilter(withNull, { field: { $exists: true } })).toBe(true)
        expect(matchesValueFilter(missing, { field: { $exists: true } })).toBe(false)
        expect(matchesValueFilter(missing, { field: { $exists: false } })).toBe(true)
      })

      it('should handle $ne with null correctly', () => {
        const withNull = { field: null }
        const withValue = { field: 'value' }
        const missing = { other: 'test' }

        expect(matchesValueFilter(withNull, { field: { $ne: null } })).toBe(false)
        expect(matchesValueFilter(withValue, { field: { $ne: null } })).toBe(true)
        expect(matchesValueFilter(missing, { field: { $ne: null } })).toBe(true)
      })

      it('should handle undefined field in $in', () => {
        const missing = { other: 'value' }
        expect(matchesValueFilter(missing, { field: { $in: [null, undefined] } })).toBe(true)
        expect(matchesValueFilter(missing, { field: { $in: ['a', 'b'] } })).toBe(false)
      })
    })
  })

  // ==========================================================================
  // 5. Edge Cases
  // ==========================================================================
  describe('Edge Cases', () => {
    describe('Filter on system fields (_offset, _ts, _partition)', () => {
      it('should filter on _offset with various operators', () => {
        const msg = createMessage({ data: 'test' }, { _offset: 100n })

        expect(matchesMessageFilter(msg, { _offset: 100n })).toBe(true)
        expect(matchesMessageFilter(msg, { _offset: { $eq: 100n } })).toBe(true)
        expect(matchesMessageFilter(msg, { _offset: { $gt: 50n } })).toBe(true)
        expect(matchesMessageFilter(msg, { _offset: { $gte: 100n } })).toBe(true)
        expect(matchesMessageFilter(msg, { _offset: { $lt: 200n } })).toBe(true)
        expect(matchesMessageFilter(msg, { _offset: { $lte: 100n } })).toBe(true)
        expect(matchesMessageFilter(msg, { _offset: { $in: [50n, 100n, 150n] } })).toBe(true)
        expect(matchesMessageFilter(msg, { _offset: { $nin: [50n, 150n] } })).toBe(true)
      })

      it('should filter on _ts for time-based queries', () => {
        const ts = 1700000000000000000n // Nanosecond timestamp
        const msg = createMessage({ data: 'test' }, { _ts: ts })

        expect(matchesMessageFilter(msg, { _ts: ts })).toBe(true)
        expect(matchesMessageFilter(msg, { _ts: { $gte: ts - 1000000000n } })).toBe(true)
        expect(matchesMessageFilter(msg, { _ts: { $lt: ts + 1000000000n } })).toBe(true)
      })

      it('should filter on _partition for partition-specific queries', () => {
        const msg = createMessage({ data: 'test' }, { _partition: 5 })

        expect(matchesMessageFilter(msg, { _partition: 5 })).toBe(true)
        expect(matchesMessageFilter(msg, { _partition: { $in: [3, 5, 7] } })).toBe(true)
        expect(matchesMessageFilter(msg, { _partition: { $gte: 5 } })).toBe(true)
        expect(matchesMessageFilter(msg, { _partition: { $ne: 0 } })).toBe(true)
      })

      it('should filter on _key', () => {
        const msg = createMessage({ data: 'test' }, { _key: 'user-123' })

        expect(matchesMessageFilter(msg, { _key: 'user-123' })).toBe(true)
        expect(matchesMessageFilter(msg, { _key: { $regex: '^user-' } })).toBe(true)
        expect(matchesMessageFilter(msg, { _key: { $exists: true } })).toBe(true)
      })
    })

    describe('Mixed system and value field filters', () => {
      it('should filter on both system and value fields', () => {
        const msg = createMessage(
          { action: 'click', userId: 'u123' },
          { _offset: 50n, _partition: 2, _key: 'events' }
        )

        const filter: QueryFilter = {
          _offset: { $gte: 0n },
          _partition: 2,
          action: 'click',
          userId: { $regex: '^u' },
        }
        expect(matchesMessageFilter(msg, filter)).toBe(true)

        const failingFilter: QueryFilter = {
          _offset: { $gte: 0n },
          _partition: 3, // Wrong partition
          action: 'click',
        }
        expect(matchesMessageFilter(msg, failingFilter)).toBe(false)
      })

      it('should handle complex queries with system and value fields', () => {
        const msg = createMessage(
          { type: 'purchase', amount: 99.99, items: ['a', 'b'] },
          { _offset: 1000n, _ts: 1700000000000000000n, _partition: 0 }
        )

        const filter: QueryFilter = {
          _offset: { $gte: 500n, $lt: 2000n },
          _partition: { $in: [0, 1, 2] },
          type: 'purchase',
          amount: { $gt: 50 },
        }
        expect(matchesMessageFilter(msg, filter)).toBe(true)
      })
    })

    describe('Empty filter optimization', () => {
      it('should return true for empty filter object', () => {
        const value = { any: 'value', nested: { deep: true } }
        expect(matchesValueFilter(value, {})).toBe(true)
      })

      it('should return true for undefined filter on messages', () => {
        const msg = createMessage({ data: 'test' })
        expect(matchesMessageFilter(msg, undefined)).toBe(true)
        expect(matchesMessageFilter(msg)).toBe(true)
      })

      it('should short-circuit on empty filter without evaluating fields', () => {
        const value = { get field() { throw new Error('Should not access') } }
        // This test verifies that empty filter returns true immediately
        expect(matchesValueFilter(value, {})).toBe(true)
      })
    })

    describe('Filter that matches nothing', () => {
      it('should return false for impossible equality', () => {
        const value = { status: 'active' }
        expect(matchesValueFilter(value, { status: 'nonexistent' })).toBe(false)
      })

      it('should return false for contradictory conditions', () => {
        const value = { count: 10 }
        expect(matchesValueFilter(value, { count: { $gt: 100, $lt: 5 } })).toBe(false)
      })

      it('should return false when filtering missing field with equality', () => {
        const value = { other: 'value' }
        expect(matchesValueFilter(value, { missing: 'expected' })).toBe(false)
      })

      it('should return false for $in with empty array', () => {
        const value = { status: 'active' }
        expect(matchesValueFilter(value, { status: { $in: [] } })).toBe(false)
      })

      it('should return false for $all on non-array with values', () => {
        const value = { tags: 'not-an-array' }
        expect(matchesValueFilter(value, { tags: { $all: ['a', 'b'] } })).toBe(false)
      })

      it('should return false for type mismatch on comparison operators', () => {
        const value = { count: 'not-a-number' }
        // Comparing string with numeric operators should fail
        expect(matchesValueFilter(value, { count: { $gt: 5 } })).toBe(false)
      })
    })

    describe('Special value types', () => {
      it('should handle Date objects in filter', () => {
        const now = new Date()
        const value = { createdAt: now }
        expect(matchesValueFilter(value, { createdAt: now })).toBe(true)
      })

      it('should handle RegExp objects in value', () => {
        const regex = /test/i
        const value = { pattern: regex }
        expect(matchesValueFilter(value, { pattern: regex })).toBe(true)
      })

      it('should handle Uint8Array in filter', () => {
        const bytes = new Uint8Array([1, 2, 3])
        const value = { data: bytes }
        expect(matchesValueFilter(value, { data: bytes })).toBe(true)
      })

      it('should handle NaN in comparisons', () => {
        const value = { score: NaN }
        // NaN !== NaN, so equality should fail
        expect(matchesValueFilter(value, { score: NaN })).toBe(false)
        expect(matchesValueFilter(value, { score: { $eq: NaN } })).toBe(false)
      })

      it('should handle Infinity in comparisons', () => {
        const value = { limit: Infinity }
        expect(matchesValueFilter(value, { limit: Infinity })).toBe(true)
        expect(matchesValueFilter(value, { limit: { $gt: 1000000 } })).toBe(true)
      })
    })
  })
})
