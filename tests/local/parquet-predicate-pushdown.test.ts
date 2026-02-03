/**
 * Tests for predicate pushdown at the Parquet file level
 *
 * These tests verify that the ParquetTopicStorage.findWithFilter method
 * correctly integrates with hyparquet's filtering capabilities.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import * as fs from 'node:fs'
import * as path from 'node:path'
import { ParquetTopicStorage } from '../../src/local/parquet-topic.js'

describe('ParquetTopicStorage.findWithFilter', () => {
  const testBasePath = path.join(process.cwd(), '.kafkalake-test-predicate')
  let storage: ParquetTopicStorage

  beforeEach(() => {
    // Clean up test directory
    if (fs.existsSync(testBasePath)) {
      fs.rmSync(testBasePath, { recursive: true })
    }
    storage = new ParquetTopicStorage(testBasePath)
  })

  afterEach(() => {
    // Clean up
    if (fs.existsSync(testBasePath)) {
      fs.rmSync(testBasePath, { recursive: true })
    }
  })

  describe('basic filtering', () => {
    beforeEach(async () => {
      await storage.appendBatch('events', [
        { key: 'user-1', value: { action: 'click', count: 1 }, timestamp: 1000, headers: {} },
        { key: 'user-2', value: { action: 'purchase', count: 100 }, timestamp: 2000, headers: {} },
        { key: 'user-3', value: { action: 'click', count: 5 }, timestamp: 3000, headers: {} },
        { key: 'user-4', value: { action: 'view', count: 1 }, timestamp: 4000, headers: {} },
        { key: 'user-5', value: { action: 'purchase', count: 50 }, timestamp: 5000, headers: {} },
      ])
    })

    it('should return all messages without filter', async () => {
      const messages = await storage.findWithFilter('events', {})

      expect(messages).toHaveLength(5)
    })

    it('should filter by exact value match', async () => {
      const messages = await storage.findWithFilter('events', {
        filter: { action: 'click' },
      })

      expect(messages).toHaveLength(2)
      messages.forEach(msg => {
        expect((msg.value as { action: string }).action).toBe('click')
      })
    })

    it('should filter by comparison operator', async () => {
      const messages = await storage.findWithFilter('events', {
        filter: { count: { $gte: 50 } },
      })

      expect(messages).toHaveLength(2)
      messages.forEach(msg => {
        expect((msg.value as { count: number }).count).toBeGreaterThanOrEqual(50)
      })
    })

    it('should filter by $in operator', async () => {
      const messages = await storage.findWithFilter('events', {
        filter: { action: { $in: ['click', 'view'] } },
      })

      expect(messages).toHaveLength(3)
    })

    it('should combine multiple filter conditions', async () => {
      const messages = await storage.findWithFilter('events', {
        filter: {
          action: 'purchase',
          count: { $gte: 50 },
        },
      })

      expect(messages).toHaveLength(2)
    })
  })

  describe('offset range filtering', () => {
    beforeEach(async () => {
      await storage.appendBatch('events', [
        { key: null, value: { index: 0 }, timestamp: 1000, headers: {} },
        { key: null, value: { index: 1 }, timestamp: 2000, headers: {} },
        { key: null, value: { index: 2 }, timestamp: 3000, headers: {} },
        { key: null, value: { index: 3 }, timestamp: 4000, headers: {} },
        { key: null, value: { index: 4 }, timestamp: 5000, headers: {} },
      ])
    })

    it('should filter by start offset', async () => {
      const messages = await storage.findWithFilter('events', {
        startOffset: 2n,
      })

      expect(messages).toHaveLength(3)
      expect(messages[0].offset).toBe(2n)
    })

    it('should filter by end offset', async () => {
      const messages = await storage.findWithFilter('events', {
        endOffset: 3n,
      })

      expect(messages).toHaveLength(3)
      expect(messages[messages.length - 1].offset).toBe(2n)
    })

    it('should filter by offset range', async () => {
      const messages = await storage.findWithFilter('events', {
        startOffset: 1n,
        endOffset: 4n,
      })

      expect(messages).toHaveLength(3)
      expect(messages[0].offset).toBe(1n)
      expect(messages[messages.length - 1].offset).toBe(3n)
    })
  })

  describe('limit and skip', () => {
    beforeEach(async () => {
      await storage.appendBatch('events', [
        { key: null, value: { type: 'a' }, timestamp: 1000, headers: {} },
        { key: null, value: { type: 'a' }, timestamp: 2000, headers: {} },
        { key: null, value: { type: 'b' }, timestamp: 3000, headers: {} },
        { key: null, value: { type: 'a' }, timestamp: 4000, headers: {} },
        { key: null, value: { type: 'a' }, timestamp: 5000, headers: {} },
      ])
    })

    it('should respect limit option', async () => {
      const messages = await storage.findWithFilter('events', {
        filter: { type: 'a' },
        limit: 2,
      })

      expect(messages).toHaveLength(2)
    })

    it('should respect skip option', async () => {
      const messages = await storage.findWithFilter('events', {
        filter: { type: 'a' },
        skip: 2,
      })

      expect(messages).toHaveLength(2)
      // Should have skipped first 2 'a' type messages
    })

    it('should combine skip and limit', async () => {
      const messages = await storage.findWithFilter('events', {
        skip: 1,
        limit: 2,
      })

      expect(messages).toHaveLength(2)
      expect(messages[0].offset).toBe(1n)
      expect(messages[1].offset).toBe(2n)
    })
  })

  describe('combined filtering', () => {
    beforeEach(async () => {
      await storage.appendBatch('events', [
        { key: 'user-1', value: { action: 'click', priority: 'low' }, timestamp: 1000, headers: {} },
        { key: 'user-2', value: { action: 'purchase', priority: 'high' }, timestamp: 2000, headers: {} },
        { key: 'user-3', value: { action: 'click', priority: 'high' }, timestamp: 3000, headers: {} },
        { key: 'user-4', value: { action: 'view', priority: 'low' }, timestamp: 4000, headers: {} },
        { key: 'user-5', value: { action: 'click', priority: 'low' }, timestamp: 5000, headers: {} },
        { key: 'user-6', value: { action: 'purchase', priority: 'low' }, timestamp: 6000, headers: {} },
      ])
    })

    it('should filter with value filter and offset range', async () => {
      const messages = await storage.findWithFilter('events', {
        filter: { action: 'click' },
        startOffset: 1n,
        endOffset: 5n,
      })

      // Offsets 0-5 with action 'click': offset 0 (excluded), 2, 4
      // Between 1n (inclusive) and 5n (exclusive): offsets 2 and 4
      expect(messages).toHaveLength(2)
      expect(messages[0].offset).toBe(2n)
      expect(messages[1].offset).toBe(4n)
    })

    it('should filter with value filter, offset range, and limit', async () => {
      const messages = await storage.findWithFilter('events', {
        filter: { priority: 'low' },
        startOffset: 2n,
        limit: 1,
      })

      expect(messages).toHaveLength(1)
    })
  })

  describe('edge cases', () => {
    it('should return empty array for non-existent topic', async () => {
      const messages = await storage.findWithFilter('non-existent', {})

      expect(messages).toHaveLength(0)
    })

    it('should return empty array when no messages match filter', async () => {
      await storage.appendBatch('events', [
        { key: null, value: { type: 'a' }, timestamp: 1000, headers: {} },
        { key: null, value: { type: 'b' }, timestamp: 2000, headers: {} },
      ])

      const messages = await storage.findWithFilter('events', {
        filter: { type: 'z' },
      })

      expect(messages).toHaveLength(0)
    })

    it('should handle null values in messages', async () => {
      await storage.appendBatch('events', [
        { key: null, value: { name: 'test', extra: null }, timestamp: 1000, headers: {} },
        { key: null, value: { name: 'test2' }, timestamp: 2000, headers: {} },
      ])

      const messages = await storage.findWithFilter('events', {
        filter: { extra: null },
      })

      expect(messages).toHaveLength(1)
    })
  })

  describe('row group statistics', () => {
    beforeEach(async () => {
      await storage.appendBatch('events', [
        { key: null, value: { count: 10 }, timestamp: 1000, headers: {} },
        { key: null, value: { count: 20 }, timestamp: 2000, headers: {} },
        { key: null, value: { count: 30 }, timestamp: 3000, headers: {} },
      ])
    })

    it('should return row group statistics', async () => {
      const stats = await storage.getRowGroupStats('events')

      expect(stats).toHaveLength(1)
      expect(stats[0].numRows).toBe(3)
      expect(stats[0].columns).toBeDefined()
      expect(stats[0].columns['offset']).toBeDefined()
    })

    it('should return empty array for non-existent topic', async () => {
      const stats = await storage.getRowGroupStats('non-existent')

      expect(stats).toHaveLength(0)
    })
  })

  describe('countWithFilter', () => {
    beforeEach(async () => {
      await storage.appendBatch('events', [
        { key: null, value: { type: 'a' }, timestamp: 1000, headers: {} },
        { key: null, value: { type: 'b' }, timestamp: 2000, headers: {} },
        { key: null, value: { type: 'a' }, timestamp: 3000, headers: {} },
        { key: null, value: { type: 'c' }, timestamp: 4000, headers: {} },
      ])
    })

    it('should count all messages without filter', async () => {
      const count = await storage.countWithFilter('events')

      expect(count).toBe(4)
    })

    it('should count filtered messages', async () => {
      const count = await storage.countWithFilter('events', { type: 'a' })

      expect(count).toBe(2)
    })

    it('should return 0 for non-existent topic', async () => {
      const count = await storage.countWithFilter('non-existent')

      expect(count).toBe(0)
    })
  })
})
