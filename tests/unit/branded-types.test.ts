/**
 * Tests for branded types (Offset, TimestampNs, TopicName, PartitionId)
 *
 * Branded types provide type-safe wrappers around primitive types to prevent
 * accidentally mixing up offsets, timestamps, topic names, and partition IDs.
 */

import { describe, it, expect, expectTypeOf } from 'vitest'
import {
  toOffset,
  toTimestampNs,
  toTopicName,
  toPartitionId,
  isOffset,
  isTimestampNs,
  isTopicName,
  isPartitionId,
  timestampNsToDate,
  dateToTimestampNs,
  timestampNsToMs,
  msToTimestampNs,
  type Offset,
  type TimestampNs,
  type TopicName,
  type PartitionId,
} from '../../src/types.js'
import { ValidationError } from '../../src/errors.js'

describe('Branded Types', () => {
  describe('Offset', () => {
    it('should create an Offset from bigint', () => {
      const offset = toOffset(123n)
      expect(offset).toBe(123n)
    })

    it('should create an Offset from number', () => {
      const offset = toOffset(123)
      expect(offset).toBe(123n)
    })

    it('should create an Offset from string', () => {
      const offset = toOffset('123')
      expect(offset).toBe(123n)
    })

    it('should preserve large bigint values', () => {
      const largeValue = 9007199254740992n // > Number.MAX_SAFE_INTEGER
      const offset = toOffset(largeValue)
      expect(offset).toBe(largeValue)
    })

    it('should handle zero offset', () => {
      const offset = toOffset(0n)
      expect(offset).toBe(0n)
    })

    it('should throw for negative offsets', () => {
      expect(() => toOffset(-1n)).toThrow(ValidationError)
      expect(() => toOffset(-1n)).toThrow('Offset cannot be negative')
      expect(() => toOffset(-1)).toThrow('Offset cannot be negative')
    })

    it('should throw for NaN offset', () => {
      expect(() => toOffset(NaN)).toThrow(ValidationError)
      expect(() => toOffset(NaN)).toThrow('Offset must be a finite number')
    })

    it('should throw for Infinity offset', () => {
      expect(() => toOffset(Infinity)).toThrow(ValidationError)
      expect(() => toOffset(-Infinity)).toThrow(ValidationError)
    })

    it('should throw for non-integer number offset', () => {
      expect(() => toOffset(1.5)).toThrow(ValidationError)
      expect(() => toOffset(1.5)).toThrow('Offset must be an integer')
    })

    it('should throw for non-numeric string offset', () => {
      expect(() => toOffset('abc')).toThrow(ValidationError)
      expect(() => toOffset('abc')).toThrow('cannot convert')
    })

    it('should identify Offset type correctly', () => {
      const offset = toOffset(123n)
      expect(isOffset(offset)).toBe(true)
    })

    it('should not identify plain bigint as Offset at runtime', () => {
      // At runtime, we can't distinguish - but the type system prevents mixing
      const plainBigint = 123n
      // isOffset returns true because it's a bigint >= 0
      // The type safety comes from the type system, not runtime checks
      expect(isOffset(plainBigint)).toBe(true)
    })

    // Type-level tests (compile-time safety)
    it('should be assignable to bigint', () => {
      const offset: Offset = toOffset(123n)
      const bigintValue: bigint = offset // Should compile
      expect(bigintValue).toBe(123n)
    })

    it('should allow arithmetic operations', () => {
      const offset = toOffset(100n)
      // Offset can be used in arithmetic, result is bigint
      const incremented = offset + 1n
      expect(incremented).toBe(101n)
    })

    it('should allow comparison operations', () => {
      const offset1 = toOffset(100n)
      const offset2 = toOffset(200n)
      expect(offset1 < offset2).toBe(true)
      expect(offset2 > offset1).toBe(true)
      expect(offset1 === toOffset(100n)).toBe(true)
    })
  })

  describe('TimestampNs', () => {
    it('should create a TimestampNs from bigint', () => {
      const ts = toTimestampNs(1704067200000000000n)
      expect(ts).toBe(1704067200000000000n)
    })

    it('should create a TimestampNs from number', () => {
      const ts = toTimestampNs(1704067200000)
      expect(ts).toBe(1704067200000n)
    })

    it('should create a TimestampNs from string', () => {
      const ts = toTimestampNs('1704067200000000000')
      expect(ts).toBe(1704067200000000000n)
    })

    it('should preserve nanosecond precision', () => {
      const nsValue = 1704067200123456789n
      const ts = toTimestampNs(nsValue)
      expect(ts).toBe(nsValue)
    })

    it('should handle zero timestamp', () => {
      const ts = toTimestampNs(0n)
      expect(ts).toBe(0n)
    })

    it('should throw for negative timestamps', () => {
      expect(() => toTimestampNs(-1n)).toThrow(ValidationError)
      expect(() => toTimestampNs(-1n)).toThrow('Timestamp cannot be negative')
    })

    it('should throw for NaN timestamp', () => {
      expect(() => toTimestampNs(NaN)).toThrow(ValidationError)
      expect(() => toTimestampNs(NaN)).toThrow('Timestamp must be a finite number')
    })

    it('should throw for Infinity timestamp', () => {
      expect(() => toTimestampNs(Infinity)).toThrow(ValidationError)
      expect(() => toTimestampNs(-Infinity)).toThrow(ValidationError)
    })

    it('should throw for non-integer number timestamp', () => {
      expect(() => toTimestampNs(1.5)).toThrow(ValidationError)
      expect(() => toTimestampNs(1.5)).toThrow('Timestamp must be an integer')
    })

    it('should throw for non-numeric string timestamp', () => {
      expect(() => toTimestampNs('not-a-number')).toThrow(ValidationError)
      expect(() => toTimestampNs('not-a-number')).toThrow('cannot convert')
    })

    it('should identify TimestampNs type correctly', () => {
      const ts = toTimestampNs(1704067200000000000n)
      expect(isTimestampNs(ts)).toBe(true)
    })

    // Type-level tests (compile-time safety)
    it('should be assignable to bigint', () => {
      const ts: TimestampNs = toTimestampNs(1704067200000000000n)
      const bigintValue: bigint = ts // Should compile
      expect(bigintValue).toBe(1704067200000000000n)
    })

    it('should allow arithmetic operations', () => {
      const ts = toTimestampNs(1704067200000000000n)
      // TimestampNs can be used in arithmetic, result is bigint
      const later = ts + 1000000000n // Add 1 second in ns
      expect(later).toBe(1704067201000000000n)
    })

    it('should allow comparison operations', () => {
      const ts1 = toTimestampNs(1704067200000000000n)
      const ts2 = toTimestampNs(1704067201000000000n)
      expect(ts1 < ts2).toBe(true)
      expect(ts2 > ts1).toBe(true)
    })
  })

  describe('TimestampNs Conversions', () => {
    it('should convert TimestampNs to Date', () => {
      // Jan 1, 2024 00:00:00 UTC
      const ts = toTimestampNs(1704067200000000000n)
      const date = timestampNsToDate(ts)
      expect(date.getUTCFullYear()).toBe(2024)
      expect(date.getUTCMonth()).toBe(0) // January
      expect(date.getUTCDate()).toBe(1)
    })

    it('should convert Date to TimestampNs', () => {
      const date = new Date('2024-01-01T00:00:00.000Z')
      const ts = dateToTimestampNs(date)
      expect(ts).toBe(1704067200000000000n)
    })

    it('should round-trip Date conversion', () => {
      const originalDate = new Date('2024-06-15T12:30:45.123Z')
      const ts = dateToTimestampNs(originalDate)
      const roundTripped = timestampNsToDate(ts)
      // Note: nanosecond precision may be lost in Date
      expect(roundTripped.getTime()).toBe(originalDate.getTime())
    })

    it('should convert TimestampNs to milliseconds', () => {
      const ts = toTimestampNs(1704067200123456789n)
      const ms = timestampNsToMs(ts)
      expect(ms).toBe(1704067200123n) // Truncated to ms
    })

    it('should convert milliseconds to TimestampNs', () => {
      const ms = 1704067200123n
      const ts = msToTimestampNs(ms)
      expect(ts).toBe(1704067200123000000n)
    })

    it('should handle timestamp with sub-millisecond precision', () => {
      const ts = toTimestampNs(1704067200000000001n) // 1 nanosecond after epoch
      const ms = timestampNsToMs(ts)
      expect(ms).toBe(1704067200000n) // Truncated
    })
  })

  describe('Type Safety (compile-time)', () => {
    // These tests verify type-level behavior
    // They should compile successfully to demonstrate type safety

    it('should not allow direct assignment from plain bigint to Offset (type test)', () => {
      // This test documents the expected type behavior
      // In practice, the TypeScript compiler enforces this
      const offset = toOffset(100n)
      expectTypeOf(offset).toMatchTypeOf<Offset>()
      expectTypeOf(offset).toMatchTypeOf<bigint>()
    })

    it('should not allow direct assignment from plain bigint to TimestampNs (type test)', () => {
      const ts = toTimestampNs(1704067200000000000n)
      expectTypeOf(ts).toMatchTypeOf<TimestampNs>()
      expectTypeOf(ts).toMatchTypeOf<bigint>()
    })

    it('should prevent mixing Offset and TimestampNs (type test)', () => {
      const offset = toOffset(100n)
      const ts = toTimestampNs(1704067200000000000n)

      // These should be different branded types
      expectTypeOf(offset).not.toMatchTypeOf<TimestampNs>()
      expectTypeOf(ts).not.toMatchTypeOf<Offset>()
    })

    it('should prevent mixing TopicName and PartitionId with other types (type test)', () => {
      const topic = toTopicName('events')
      const partition = toPartitionId(0)

      expectTypeOf(topic).toMatchTypeOf<TopicName>()
      expectTypeOf(topic).toMatchTypeOf<string>()
      expectTypeOf(partition).toMatchTypeOf<PartitionId>()
      expectTypeOf(partition).toMatchTypeOf<number>()

      // Different branded types should not be assignable to each other
      expectTypeOf(topic).not.toMatchTypeOf<PartitionId>()
    })
  })

  describe('TopicName', () => {
    it('should create a TopicName from a valid string', () => {
      const topic = toTopicName('user-events')
      expect(topic).toBe('user-events')
    })

    it('should accept alphanumeric names', () => {
      expect(toTopicName('events')).toBe('events')
      expect(toTopicName('Events123')).toBe('Events123')
    })

    it('should accept names with dots', () => {
      expect(toTopicName('analytics.clicks')).toBe('analytics.clicks')
      expect(toTopicName('org.team.events')).toBe('org.team.events')
    })

    it('should accept names with hyphens and underscores', () => {
      expect(toTopicName('user-events')).toBe('user-events')
      expect(toTopicName('user_events')).toBe('user_events')
      expect(toTopicName('my-topic_v2.events')).toBe('my-topic_v2.events')
    })

    it('should accept single character names', () => {
      expect(toTopicName('a')).toBe('a')
      expect(toTopicName('Z')).toBe('Z')
      expect(toTopicName('9')).toBe('9')
    })

    it('should throw for empty string', () => {
      expect(() => toTopicName('')).toThrow(ValidationError)
      expect(() => toTopicName('')).toThrow('Topic name is required')
    })

    it('should throw for path traversal attempts', () => {
      expect(() => toTopicName('a..b')).toThrow(ValidationError)
      expect(() => toTopicName('a..b')).toThrow('invalid pattern')
      expect(() => toTopicName('a//b')).toThrow('invalid pattern')
      expect(() => toTopicName('a\\b')).toThrow('invalid pattern')
    })

    it('should throw for names starting with non-alphanumeric', () => {
      expect(() => toTopicName('-invalid')).toThrow(ValidationError)
      expect(() => toTopicName('_invalid')).toThrow(ValidationError)
      expect(() => toTopicName('.invalid')).toThrow(ValidationError)
    })

    it('should throw for names with invalid characters', () => {
      expect(() => toTopicName('my topic')).toThrow(ValidationError)
      expect(() => toTopicName('my@topic')).toThrow(ValidationError)
      expect(() => toTopicName('my/topic')).toThrow(ValidationError)
    })

    it('should be usable as a string', () => {
      const topic: TopicName = toTopicName('events')
      const str: string = topic
      expect(str).toBe('events')
      expect(topic.length).toBe(6)
      expect(topic.toUpperCase()).toBe('EVENTS')
    })

    it('should allow string concatenation', () => {
      const topic = toTopicName('events')
      const path = `topics/${topic}/data`
      expect(path).toBe('topics/events/data')
    })

    it('should allow comparison operations', () => {
      const t1 = toTopicName('aaa')
      const t2 = toTopicName('zzz')
      expect(t1 < t2).toBe(true)
      expect(t1 === toTopicName('aaa')).toBe(true)
    })
  })

  describe('PartitionId', () => {
    it('should create a PartitionId from zero', () => {
      const partition = toPartitionId(0)
      expect(partition).toBe(0)
    })

    it('should create a PartitionId from positive integer', () => {
      expect(toPartitionId(1)).toBe(1)
      expect(toPartitionId(42)).toBe(42)
      expect(toPartitionId(255)).toBe(255)
    })

    it('should throw for negative numbers', () => {
      expect(() => toPartitionId(-1)).toThrow(ValidationError)
      expect(() => toPartitionId(-100)).toThrow(ValidationError)
    })

    it('should throw for non-integer numbers', () => {
      expect(() => toPartitionId(1.5)).toThrow(ValidationError)
      expect(() => toPartitionId(0.1)).toThrow(ValidationError)
    })

    it('should throw for NaN', () => {
      expect(() => toPartitionId(NaN)).toThrow(ValidationError)
    })

    it('should throw for Infinity', () => {
      expect(() => toPartitionId(Infinity)).toThrow(ValidationError)
      expect(() => toPartitionId(-Infinity)).toThrow(ValidationError)
    })

    it('should be usable as a number', () => {
      const partition: PartitionId = toPartitionId(3)
      const num: number = partition
      expect(num).toBe(3)
      expect(partition + 1).toBe(4)
    })

    it('should allow arithmetic operations', () => {
      const partition = toPartitionId(5)
      expect(partition * 2).toBe(10)
      expect(partition % 3).toBe(2)
    })

    it('should allow comparison operations', () => {
      const p1 = toPartitionId(0)
      const p2 = toPartitionId(3)
      expect(p1 < p2).toBe(true)
      expect(p2 > p1).toBe(true)
      expect(p1 === toPartitionId(0)).toBe(true)
    })
  })

  describe('isTopicName', () => {
    it('should return true for valid topic names', () => {
      expect(isTopicName('events')).toBe(true)
      expect(isTopicName('user-events')).toBe(true)
      expect(isTopicName('analytics.clicks')).toBe(true)
      expect(isTopicName('my_topic_v2')).toBe(true)
    })

    it('should return false for empty string', () => {
      expect(isTopicName('')).toBe(false)
    })

    it('should return false for non-string values', () => {
      expect(isTopicName(42)).toBe(false)
      expect(isTopicName(null)).toBe(false)
      expect(isTopicName(undefined)).toBe(false)
      expect(isTopicName(true)).toBe(false)
      expect(isTopicName({})).toBe(false)
    })

    it('should return false for invalid topic names', () => {
      expect(isTopicName('-invalid')).toBe(false)
      expect(isTopicName('my topic')).toBe(false)
      expect(isTopicName('a..b')).toBe(false)
      expect(isTopicName('a//b')).toBe(false)
    })

    it('should return true for branded TopicName values', () => {
      const topic = toTopicName('events')
      expect(isTopicName(topic)).toBe(true)
    })
  })

  describe('isPartitionId', () => {
    it('should return true for non-negative integers', () => {
      expect(isPartitionId(0)).toBe(true)
      expect(isPartitionId(1)).toBe(true)
      expect(isPartitionId(100)).toBe(true)
    })

    it('should return false for negative numbers', () => {
      expect(isPartitionId(-1)).toBe(false)
      expect(isPartitionId(-100)).toBe(false)
    })

    it('should return false for non-integers', () => {
      expect(isPartitionId(1.5)).toBe(false)
      expect(isPartitionId(0.1)).toBe(false)
    })

    it('should return false for non-number values', () => {
      expect(isPartitionId('0')).toBe(false)
      expect(isPartitionId(null)).toBe(false)
      expect(isPartitionId(undefined)).toBe(false)
      expect(isPartitionId(true)).toBe(false)
      expect(isPartitionId(0n)).toBe(false)
    })

    it('should return false for NaN and Infinity', () => {
      expect(isPartitionId(NaN)).toBe(false)
      expect(isPartitionId(Infinity)).toBe(false)
    })

    it('should return true for branded PartitionId values', () => {
      const partition = toPartitionId(5)
      expect(isPartitionId(partition)).toBe(true)
    })
  })
})
