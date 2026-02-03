/**
 * Tests for type guard utility functions
 */

import { describe, it, expect } from 'vitest'
import {
  isNumber,
  isString,
  isBigInt,
  isDate,
  isArray,
  isRecord,
  isComparable,
} from '../../src/utils/type-guards.js'

describe('Type Guards', () => {
  describe('isNumber', () => {
    it('should return true for numbers', () => {
      expect(isNumber(0)).toBe(true)
      expect(isNumber(42)).toBe(true)
      expect(isNumber(-1)).toBe(true)
      expect(isNumber(3.14)).toBe(true)
      expect(isNumber(Infinity)).toBe(true)
      expect(isNumber(-Infinity)).toBe(true)
    })

    it('should return false for NaN', () => {
      expect(isNumber(NaN)).toBe(false)
    })

    it('should return false for non-numbers', () => {
      expect(isNumber('42')).toBe(false)
      expect(isNumber(null)).toBe(false)
      expect(isNumber(undefined)).toBe(false)
      expect(isNumber({})).toBe(false)
      expect(isNumber([])).toBe(false)
      expect(isNumber(true)).toBe(false)
      expect(isNumber(42n)).toBe(false)
    })
  })

  describe('isString', () => {
    it('should return true for strings', () => {
      expect(isString('')).toBe(true)
      expect(isString('hello')).toBe(true)
      expect(isString('42')).toBe(true)
      expect(isString(String('test'))).toBe(true)
    })

    it('should return false for non-strings', () => {
      expect(isString(42)).toBe(false)
      expect(isString(null)).toBe(false)
      expect(isString(undefined)).toBe(false)
      expect(isString({})).toBe(false)
      expect(isString([])).toBe(false)
      expect(isString(true)).toBe(false)
    })
  })

  describe('isBigInt', () => {
    it('should return true for bigints', () => {
      expect(isBigInt(0n)).toBe(true)
      expect(isBigInt(42n)).toBe(true)
      expect(isBigInt(-1n)).toBe(true)
      expect(isBigInt(BigInt(100))).toBe(true)
      expect(isBigInt(9007199254740992n)).toBe(true)
    })

    it('should return false for non-bigints', () => {
      expect(isBigInt(42)).toBe(false)
      expect(isBigInt('42n')).toBe(false)
      expect(isBigInt(null)).toBe(false)
      expect(isBigInt(undefined)).toBe(false)
      expect(isBigInt({})).toBe(false)
    })
  })

  describe('isDate', () => {
    it('should return true for Date instances', () => {
      expect(isDate(new Date())).toBe(true)
      expect(isDate(new Date('2024-01-01'))).toBe(true)
      expect(isDate(new Date(0))).toBe(true)
    })

    it('should return false for invalid dates', () => {
      expect(isDate(new Date('invalid'))).toBe(false)
    })

    it('should return false for non-dates', () => {
      expect(isDate('2024-01-01')).toBe(false)
      expect(isDate(1704067200000)).toBe(false)
      expect(isDate(null)).toBe(false)
      expect(isDate(undefined)).toBe(false)
      expect(isDate({})).toBe(false)
    })
  })

  describe('isArray', () => {
    it('should return true for arrays', () => {
      expect(isArray([])).toBe(true)
      expect(isArray([1, 2, 3])).toBe(true)
      expect(isArray(['a', 'b'])).toBe(true)
      expect(isArray(Array(3))).toBe(true)
    })

    it('should return false for non-arrays', () => {
      expect(isArray({})).toBe(false)
      expect(isArray('array')).toBe(false)
      expect(isArray(null)).toBe(false)
      expect(isArray(undefined)).toBe(false)
      expect(isArray({ length: 3 })).toBe(false)
    })
  })

  describe('isRecord', () => {
    it('should return true for plain objects', () => {
      expect(isRecord({})).toBe(true)
      expect(isRecord({ key: 'value' })).toBe(true)
      expect(isRecord(Object.create(null))).toBe(true)
    })

    it('should return false for arrays', () => {
      expect(isRecord([])).toBe(false)
      expect(isRecord([1, 2, 3])).toBe(false)
    })

    it('should return false for null', () => {
      expect(isRecord(null)).toBe(false)
    })

    it('should return false for class instances', () => {
      expect(isRecord(new Date())).toBe(false)
      expect(isRecord(new Map())).toBe(false)
      expect(isRecord(new Set())).toBe(false)
    })

    it('should return false for primitives', () => {
      expect(isRecord('string')).toBe(false)
      expect(isRecord(42)).toBe(false)
      expect(isRecord(true)).toBe(false)
      expect(isRecord(undefined)).toBe(false)
    })
  })

  describe('isComparable', () => {
    it('should return true for numbers', () => {
      expect(isComparable(0)).toBe(true)
      expect(isComparable(42)).toBe(true)
      expect(isComparable(-1)).toBe(true)
      expect(isComparable(3.14)).toBe(true)
    })

    it('should return true for bigints', () => {
      expect(isComparable(0n)).toBe(true)
      expect(isComparable(42n)).toBe(true)
    })

    it('should return true for strings', () => {
      expect(isComparable('a')).toBe(true)
      expect(isComparable('hello')).toBe(true)
    })

    it('should return true for valid dates', () => {
      expect(isComparable(new Date())).toBe(true)
      expect(isComparable(new Date('2024-01-01'))).toBe(true)
    })

    it('should return false for NaN', () => {
      expect(isComparable(NaN)).toBe(false)
    })

    it('should return false for invalid dates', () => {
      expect(isComparable(new Date('invalid'))).toBe(false)
    })

    it('should return false for non-comparable types', () => {
      expect(isComparable(null)).toBe(false)
      expect(isComparable(undefined)).toBe(false)
      expect(isComparable({})).toBe(false)
      expect(isComparable([])).toBe(false)
      expect(isComparable(true)).toBe(false)
      expect(isComparable(() => {})).toBe(false)
    })
  })

  describe('type narrowing', () => {
    it('should narrow types correctly for isNumber', () => {
      const value: unknown = 42
      if (isNumber(value)) {
        // TypeScript should allow math operations
        const result: number = value + 1
        expect(result).toBe(43)
      }
    })

    it('should narrow types correctly for isString', () => {
      const value: unknown = 'hello'
      if (isString(value)) {
        // TypeScript should allow string operations
        const result: string = value.toUpperCase()
        expect(result).toBe('HELLO')
      }
    })

    it('should narrow types correctly for isBigInt', () => {
      const value: unknown = 42n
      if (isBigInt(value)) {
        // TypeScript should allow bigint operations
        const result: bigint = value + 1n
        expect(result).toBe(43n)
      }
    })

    it('should narrow types correctly for isArray', () => {
      const value: unknown = [1, 2, 3]
      if (isArray(value)) {
        // TypeScript should allow array operations
        const result: number = value.length
        expect(result).toBe(3)
      }
    })

    it('should narrow types correctly for isRecord', () => {
      const value: unknown = { key: 'value' }
      if (isRecord(value)) {
        // TypeScript should allow object key access
        const keys: string[] = Object.keys(value)
        expect(keys).toContain('key')
      }
    })
  })
})
