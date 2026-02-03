/**
 * Tests for predicate pushdown in local mode
 *
 * Verifies that MongoDB-style filters are correctly converted to hyparquet filters
 * and that row group skipping works correctly based on column statistics.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'
import {
  convertToParquetFilter,
  extractValueFilters,
  matchesValueFilter,
  canFullyPushDown,
  estimateSelectivity,
} from '../../src/query/predicate-pushdown.js'

describe('Predicate Pushdown', () => {
  describe('convertToParquetFilter', () => {
    it('should convert system field filters to parquet filter', () => {
      const filter = {
        _offset: { $gte: 10n },
        _ts: { $lt: 1000000000n },
      }

      const result = convertToParquetFilter(filter)

      // Should have filters for offset and timestamp columns
      expect(result).toBeDefined()
    })

    it('should add offset range filters from options', () => {
      const result = convertToParquetFilter(undefined, {
        startOffset: 0n,
        endOffset: 100n,
      })

      expect(result).toBeDefined()
      expect(result).toHaveProperty('$and')
    })

    it('should return undefined when no filters specified', () => {
      const result = convertToParquetFilter(undefined)

      expect(result).toBeUndefined()
    })

    it('should handle value field filters (not pushable)', () => {
      const filter = {
        action: 'click',
        amount: { $gte: 100 },
      }

      // Value filters can't be pushed to parquet (they're on JSON-serialized column)
      const result = convertToParquetFilter(filter)

      // No system fields, so no pushable filter
      expect(result).toBeUndefined()
    })

    it('should combine system and offset range filters with $and', () => {
      const filter = {
        _offset: { $gte: 50n },
      }

      const result = convertToParquetFilter(filter, {
        startOffset: 0n,
        endOffset: 100n,
      })

      expect(result).toBeDefined()
      expect(result).toHaveProperty('$and')
    })
  })

  describe('extractValueFilters', () => {
    it('should extract non-system field filters', () => {
      const filter = {
        _offset: { $gte: 10n },
        action: 'click',
        amount: { $gte: 100 },
      }

      const valueFilters = extractValueFilters(filter)

      expect(valueFilters).toEqual({
        action: 'click',
        amount: { $gte: 100 },
      })
    })

    it('should return undefined when only system fields', () => {
      const filter = {
        _offset: { $gte: 10n },
        _ts: { $lt: 1000n },
      }

      const valueFilters = extractValueFilters(filter)

      expect(valueFilters).toBeUndefined()
    })

    it('should return undefined for undefined filter', () => {
      const valueFilters = extractValueFilters(undefined)

      expect(valueFilters).toBeUndefined()
    })
  })

  describe('matchesValueFilter', () => {
    it('should match with exact equality', () => {
      const value = { action: 'click', user: 'alice' }

      expect(matchesValueFilter(value, { action: 'click' })).toBe(true)
      expect(matchesValueFilter(value, { action: 'purchase' })).toBe(false)
    })

    it('should match with $eq operator', () => {
      const value = { action: 'click' }

      expect(matchesValueFilter(value, { action: { $eq: 'click' } })).toBe(true)
      expect(matchesValueFilter(value, { action: { $eq: 'view' } })).toBe(false)
    })

    it('should match with $ne operator', () => {
      const value = { action: 'click' }

      expect(matchesValueFilter(value, { action: { $ne: 'view' } })).toBe(true)
      expect(matchesValueFilter(value, { action: { $ne: 'click' } })).toBe(false)
    })

    it('should match with comparison operators', () => {
      const value = { count: 50 }

      expect(matchesValueFilter(value, { count: { $gt: 40 } })).toBe(true)
      expect(matchesValueFilter(value, { count: { $gt: 60 } })).toBe(false)
      expect(matchesValueFilter(value, { count: { $gte: 50 } })).toBe(true)
      expect(matchesValueFilter(value, { count: { $lt: 60 } })).toBe(true)
      expect(matchesValueFilter(value, { count: { $lte: 50 } })).toBe(true)
    })

    it('should match with $in operator', () => {
      const value = { status: 'active' }

      expect(matchesValueFilter(value, { status: { $in: ['active', 'pending'] } })).toBe(true)
      expect(matchesValueFilter(value, { status: { $in: ['closed', 'pending'] } })).toBe(false)
    })

    it('should match with $nin operator', () => {
      const value = { status: 'active' }

      expect(matchesValueFilter(value, { status: { $nin: ['closed', 'pending'] } })).toBe(true)
      expect(matchesValueFilter(value, { status: { $nin: ['active', 'pending'] } })).toBe(false)
    })

    it('should match with $exists operator', () => {
      const value = { name: 'test' }

      expect(matchesValueFilter(value, { name: { $exists: true } })).toBe(true)
      expect(matchesValueFilter(value, { missing: { $exists: true } })).toBe(false)
      expect(matchesValueFilter(value, { missing: { $exists: false } })).toBe(true)
    })

    it('should match with $regex operator', () => {
      const value = { email: 'test@example.com' }

      expect(matchesValueFilter(value, { email: { $regex: '@example\\.com$' } })).toBe(true)
      expect(matchesValueFilter(value, { email: { $regex: '@other\\.com$' } })).toBe(false)
    })

    it('should skip system fields', () => {
      const value = { action: 'click' }

      // System fields are handled by pushdown, not value matching
      expect(matchesValueFilter(value, { _offset: { $gte: 0n }, action: 'click' })).toBe(true)
    })
  })

  describe('canFullyPushDown', () => {
    it('should return true for filter with only system fields', () => {
      const filter = {
        _offset: { $gte: 10n },
        _ts: { $lt: 1000n },
      }

      expect(canFullyPushDown(filter)).toBe(true)
    })

    it('should return false for filter with value fields', () => {
      const filter = {
        _offset: { $gte: 10n },
        action: 'click',
      }

      expect(canFullyPushDown(filter)).toBe(false)
    })

    it('should return true for undefined filter', () => {
      expect(canFullyPushDown(undefined)).toBe(true)
    })

    it('should return true for empty filter', () => {
      expect(canFullyPushDown({})).toBe(true)
    })
  })

  describe('estimateSelectivity', () => {
    it('should return 1 for undefined filter', () => {
      expect(estimateSelectivity(undefined)).toBe(1)
    })

    it('should return 1 for empty filter', () => {
      expect(estimateSelectivity({})).toBe(1)
    })

    it('should estimate low selectivity for equality filter', () => {
      const selectivity = estimateSelectivity({ action: 'click' })

      expect(selectivity).toBeLessThan(0.2)
    })

    it('should estimate high selectivity for $ne filter', () => {
      const selectivity = estimateSelectivity({ status: { $ne: 'deleted' } })

      expect(selectivity).toBeGreaterThan(0.8)
    })

    it('should estimate medium selectivity for range filter', () => {
      const selectivity = estimateSelectivity({ count: { $gte: 100 } })

      expect(selectivity).toBeGreaterThan(0.4)
      expect(selectivity).toBeLessThan(0.6)
    })
  })
})

describe('LocalKafkaLake with Predicate Pushdown', () => {
  let kafka: LocalKafkaLake

  beforeEach(() => {
    LocalStorage.clearAllInstances()
    kafka = new LocalKafkaLake({ persist: false })
  })

  describe('find() with filters', () => {
    beforeEach(async () => {
      // Produce test messages
      await kafka.produce('events', { action: 'click', user: 'alice', count: 1 })
      await kafka.produce('events', { action: 'purchase', user: 'bob', count: 100 })
      await kafka.produce('events', { action: 'click', user: 'charlie', count: 5 })
      await kafka.produce('events', { action: 'view', user: 'alice', count: 1 })
      await kafka.produce('events', { action: 'purchase', user: 'alice', count: 50 })
    })

    it('should find all messages without filter', async () => {
      const messages = []
      for await (const msg of kafka.find('events')) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(5)
    })

    it('should filter by exact match', async () => {
      const messages = []
      for await (const msg of kafka.find('events', { action: 'click' })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
      messages.forEach(msg => {
        expect((msg._value as { action: string }).action).toBe('click')
      })
    })

    it('should filter with comparison operators', async () => {
      const messages = []
      for await (const msg of kafka.find('events', { count: { $gte: 50 } })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
      messages.forEach(msg => {
        expect((msg._value as { count: number }).count).toBeGreaterThanOrEqual(50)
      })
    })

    it('should filter with $in operator', async () => {
      const messages = []
      for await (const msg of kafka.find('events', { action: { $in: ['click', 'view'] } })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(3)
      messages.forEach(msg => {
        const action = (msg._value as { action: string }).action
        expect(['click', 'view']).toContain(action)
      })
    })

    it('should combine multiple filter conditions', async () => {
      const messages = []
      for await (const msg of kafka.find('events', {
        action: 'purchase',
        count: { $gte: 50 },
      })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
      messages.forEach(msg => {
        expect((msg._value as { action: string }).action).toBe('purchase')
        expect((msg._value as { count: number }).count).toBeGreaterThanOrEqual(50)
      })
    })

    it('should respect limit option', async () => {
      const messages = []
      for await (const msg of kafka.find('events', { action: 'click' }, { limit: 1 })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(1)
      expect((messages[0]._value as { action: string }).action).toBe('click')
    })

    it('should respect skip option', async () => {
      const messages = []
      for await (const msg of kafka.find('events', {}, { skip: 2 })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(3)
      expect(messages[0]._offset).toBe(2n)
    })

    it('should combine skip and limit', async () => {
      const messages = []
      for await (const msg of kafka.find('events', {}, { skip: 1, limit: 2 })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
      expect(messages[0]._offset).toBe(1n)
      expect(messages[1]._offset).toBe(2n)
    })
  })

  describe('findOne() with filters', () => {
    beforeEach(async () => {
      await kafka.produce('events', { action: 'click', user: 'alice' })
      await kafka.produce('events', { action: 'purchase', user: 'bob' })
    })

    it('should return first matching message', async () => {
      const msg = await kafka.findOne('events', { action: 'purchase' })

      expect(msg).not.toBeNull()
      expect((msg!._value as { action: string }).action).toBe('purchase')
      expect((msg!._value as { user: string }).user).toBe('bob')
    })

    it('should return null when no match', async () => {
      const msg = await kafka.findOne('events', { action: 'view' })

      expect(msg).toBeNull()
    })
  })

  describe('count() with filters', () => {
    beforeEach(async () => {
      await kafka.produce('events', { type: 'A' })
      await kafka.produce('events', { type: 'B' })
      await kafka.produce('events', { type: 'A' })
      await kafka.produce('events', { type: 'C' })
    })

    it('should count all messages without filter', async () => {
      const count = await kafka.count('events')

      expect(count).toBe(4)
    })

    it('should count filtered messages', async () => {
      const count = await kafka.count('events', { type: 'A' })

      expect(count).toBe(2)
    })

    it('should return 0 when no matches', async () => {
      const count = await kafka.count('events', { type: 'Z' })

      expect(count).toBe(0)
    })
  })
})
