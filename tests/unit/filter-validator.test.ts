/**
 * Unit tests for deep semantic filter validation
 */

import { describe, it, expect } from 'vitest'
import { validateQueryFilter } from '../../src/validation/filter-validator.js'
import { ValidationError } from '../../src/errors.js'

describe('validateQueryFilter', () => {
  // ===========================================================================
  // Valid filters
  // ===========================================================================

  describe('valid filters', () => {
    it('should accept undefined filter', () => {
      expect(() => validateQueryFilter(undefined)).not.toThrow()
    })

    it('should accept null filter', () => {
      expect(() => validateQueryFilter(null)).not.toThrow()
    })

    it('should accept empty filter object', () => {
      expect(() => validateQueryFilter({})).not.toThrow()
    })

    it('should accept direct value fields (implicit $eq)', () => {
      expect(() => validateQueryFilter({
        name: 'test',
        count: 42,
        active: true,
      })).not.toThrow()
    })

    it('should accept null field values', () => {
      expect(() => validateQueryFilter({
        deletedAt: null,
      })).not.toThrow()
    })

    it('should accept comparison operators', () => {
      expect(() => validateQueryFilter({
        count: { $gte: 10, $lt: 100 },
        name: { $ne: 'admin' },
      })).not.toThrow()
    })

    it('should accept $eq and $ne with any type', () => {
      expect(() => validateQueryFilter({
        a: { $eq: 'string' },
        b: { $eq: 42 },
        c: { $eq: true },
        d: { $eq: null },
        e: { $ne: 'other' },
      })).not.toThrow()
    })

    it('should accept $gt/$gte/$lt/$lte with numbers', () => {
      expect(() => validateQueryFilter({
        price: { $gt: 0, $lte: 999.99 },
      })).not.toThrow()
    })

    it('should accept $gt/$gte/$lt/$lte with strings', () => {
      expect(() => validateQueryFilter({
        name: { $gte: 'A', $lt: 'Z' },
      })).not.toThrow()
    })

    it('should accept $gt/$gte/$lt/$lte with bigint', () => {
      expect(() => validateQueryFilter({
        _offset: { $gte: 100n, $lt: 200n },
      })).not.toThrow()
    })

    it('should accept $gt/$gte/$lt/$lte with Date', () => {
      expect(() => validateQueryFilter({
        createdAt: { $gte: new Date('2024-01-01') },
      })).not.toThrow()
    })

    it('should accept $in and $nin with arrays', () => {
      expect(() => validateQueryFilter({
        status: { $in: ['active', 'pending'] },
        role: { $nin: ['banned'] },
      })).not.toThrow()
    })

    it('should accept $exists with boolean', () => {
      expect(() => validateQueryFilter({
        email: { $exists: true },
        phone: { $exists: false },
      })).not.toThrow()
    })

    it('should accept $regex with string', () => {
      expect(() => validateQueryFilter({
        name: { $regex: '^test' },
      })).not.toThrow()
    })

    it('should accept $regex with RegExp', () => {
      expect(() => validateQueryFilter({
        name: { $regex: /^test/i },
      })).not.toThrow()
    })

    it('should accept array field values', () => {
      expect(() => validateQueryFilter({
        tags: ['a', 'b'],
      })).not.toThrow()
    })

    it('should accept plain object field values (implicit $eq)', () => {
      expect(() => validateQueryFilter({
        metadata: { key: 'value', nested: true },
      })).not.toThrow()
    })
  })

  // ===========================================================================
  // Logical operators
  // ===========================================================================

  describe('logical operators ($and, $or, $nor)', () => {
    it('should accept $and with array of filters', () => {
      expect(() => validateQueryFilter({
        $and: [
          { status: 'active' },
          { count: { $gte: 10 } },
        ],
      })).not.toThrow()
    })

    it('should accept $or with array of filters', () => {
      expect(() => validateQueryFilter({
        $or: [
          { status: 'active' },
          { status: 'pending' },
        ],
      })).not.toThrow()
    })

    it('should accept $nor with array of filters', () => {
      expect(() => validateQueryFilter({
        $nor: [
          { status: 'deleted' },
          { status: 'banned' },
        ],
      })).not.toThrow()
    })

    it('should accept nested logical operators', () => {
      expect(() => validateQueryFilter({
        $and: [
          { $or: [{ a: 1 }, { b: 2 }] },
          { c: 3 },
        ],
      })).not.toThrow()
    })

    it('should accept $not with an object', () => {
      expect(() => validateQueryFilter({
        $not: { status: 'deleted' },
      })).not.toThrow()
    })

    it('should accept field-level $not with operators', () => {
      expect(() => validateQueryFilter({
        count: { $not: { $lt: 10 } },
      })).not.toThrow()
    })

    it('should reject $and that is not an array', () => {
      expect(() => validateQueryFilter({
        $and: { status: 'active' },
      })).toThrow(ValidationError)
      expect(() => validateQueryFilter({
        $and: { status: 'active' },
      })).toThrow('must be an array')
    })

    it('should reject $or that is not an array', () => {
      expect(() => validateQueryFilter({
        $or: 'invalid',
      })).toThrow('must be an array')
    })

    it('should reject empty $and array', () => {
      expect(() => validateQueryFilter({
        $and: [],
      })).toThrow('at least one filter')
    })

    it('should reject empty $or array', () => {
      expect(() => validateQueryFilter({
        $or: [],
      })).toThrow('at least one filter')
    })

    it('should reject non-object items in $and', () => {
      expect(() => validateQueryFilter({
        $and: ['not an object'],
      })).toThrow('must be a filter object')
    })

    it('should reject non-object items in $or', () => {
      expect(() => validateQueryFilter({
        $or: [42],
      })).toThrow('must be a filter object')
    })

    it('should reject $not that is not an object', () => {
      expect(() => validateQueryFilter({
        $not: 'invalid',
      })).toThrow('must be an object')
    })
  })

  // ===========================================================================
  // Invalid operator names
  // ===========================================================================

  describe('invalid operator names', () => {
    it('should reject unknown comparison operator in field', () => {
      expect(() => validateQueryFilter({
        count: { $unknown: 10 },
      })).toThrow('Unknown comparison operator "$unknown"')
    })

    it('should reject $between (not a valid operator)', () => {
      expect(() => validateQueryFilter({
        price: { $between: [10, 100] },
      })).toThrow('Unknown comparison operator "$between"')
    })

    it('should reject unknown top-level operator', () => {
      expect(() => validateQueryFilter({
        $invalid: [{ a: 1 }],
      })).toThrow('Unknown top-level operator')
    })
  })

  // ===========================================================================
  // Invalid operator values
  // ===========================================================================

  describe('invalid operator values', () => {
    it('should reject $gt with object value', () => {
      expect(() => validateQueryFilter({
        count: { $gt: { nested: true } },
      })).toThrow('requires a comparable value')
    })

    it('should reject $gte with array value', () => {
      expect(() => validateQueryFilter({
        count: { $gte: [1, 2, 3] },
      })).toThrow('requires a comparable value')
    })

    it('should reject $lt with boolean value', () => {
      expect(() => validateQueryFilter({
        count: { $lt: true },
      })).toThrow('requires a comparable value')
    })

    it('should reject $lte with object value', () => {
      expect(() => validateQueryFilter({
        count: { $lte: {} },
      })).toThrow('requires a comparable value')
    })

    it('should reject $in with non-array value', () => {
      expect(() => validateQueryFilter({
        status: { $in: 'active' },
      })).toThrow('requires an array')
    })

    it('should reject $nin with non-array value', () => {
      expect(() => validateQueryFilter({
        status: { $nin: 42 },
      })).toThrow('requires an array')
    })

    it('should reject $exists with non-boolean', () => {
      expect(() => validateQueryFilter({
        email: { $exists: 1 },
      })).toThrow('requires a boolean')
    })

    it('should reject $exists with string', () => {
      expect(() => validateQueryFilter({
        email: { $exists: 'yes' },
      })).toThrow('requires a boolean')
    })

    it('should reject $regex with number', () => {
      expect(() => validateQueryFilter({
        name: { $regex: 123 },
      })).toThrow('requires a string or RegExp')
    })

    it('should reject $regex with object', () => {
      expect(() => validateQueryFilter({
        name: { $regex: {} },
      })).toThrow('requires a string or RegExp')
    })
  })

  // ===========================================================================
  // Mixed operator / non-operator keys
  // ===========================================================================

  describe('mixed keys', () => {
    it('should reject mixing operator and non-operator keys in field value', () => {
      expect(() => validateQueryFilter({
        price: { $gte: 10, minValue: 5 },
      })).toThrow('cannot mix operator keys')
    })
  })

  // ===========================================================================
  // Non-object filter
  // ===========================================================================

  describe('non-object filter', () => {
    it('should reject string filter', () => {
      expect(() => validateQueryFilter('invalid')).toThrow('must be an object')
    })

    it('should reject number filter', () => {
      expect(() => validateQueryFilter(42)).toThrow('must be an object')
    })

    it('should reject array filter', () => {
      expect(() => validateQueryFilter([1, 2, 3])).toThrow('must be an object')
    })
  })

  // ===========================================================================
  // Deep recursive validation
  // ===========================================================================

  describe('deep recursive validation', () => {
    it('should validate operators inside $and clauses', () => {
      expect(() => validateQueryFilter({
        $and: [
          { count: { $unknownOp: 5 } },
        ],
      })).toThrow('Unknown comparison operator')
    })

    it('should validate operators inside $or clauses', () => {
      expect(() => validateQueryFilter({
        $or: [
          { status: { $in: 'not-array' } },
        ],
      })).toThrow('requires an array')
    })

    it('should validate operators inside field-level $not', () => {
      expect(() => validateQueryFilter({
        count: { $not: { $badOp: 5 } },
      })).toThrow('Unknown comparison operator')
    })

    it('should reject field-level $not that is not an object', () => {
      expect(() => validateQueryFilter({
        count: { $not: 'invalid' },
      })).toThrow('must be an object')
    })
  })
})
