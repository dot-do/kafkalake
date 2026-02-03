/**
 * Unit tests for local mode
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'

describe('LocalKafkaLake', () => {
  let kafka: LocalKafkaLake

  beforeEach(() => {
    // Clear all storage instances to ensure clean state between tests
    LocalStorage.clearAllInstances()
    kafka = new LocalKafkaLake({ persist: false })
  })

  describe('produce()', () => {
    it('should produce a message and return offset', async () => {
      const result = await kafka.produce('test-topic', { hello: 'world' })

      expect(result.offset).toBe(0n)
      expect(result.partition).toBe(0)
    })

    it('should increment offset for each message', async () => {
      const r1 = await kafka.produce('test-topic', { msg: 1 })
      const r2 = await kafka.produce('test-topic', { msg: 2 })
      const r3 = await kafka.produce('test-topic', { msg: 3 })

      expect(r1.offset).toBe(0n)
      expect(r2.offset).toBe(1n)
      expect(r3.offset).toBe(2n)
    })

    it('should support message keys', async () => {
      const result = await kafka.produce('test-topic', { data: 'value' }, 'my-key')

      expect(result.offset).toBe(0n)
    })
  })

  describe('produceMany()', () => {
    it('should produce multiple messages', async () => {
      const result = await kafka.produceMany('test-topic', [
        { msg: 1 },
        { msg: 2 },
        { msg: 3 },
      ])

      expect(result.offsets).toEqual([0n, 1n, 2n])
      expect(result.partition).toBe(0)
    })
  })

  describe('find()', () => {
    beforeEach(async () => {
      await kafka.produce('events', { action: 'click', user: 'alice' })
      await kafka.produce('events', { action: 'purchase', user: 'bob', amount: 100 })
      await kafka.produce('events', { action: 'click', user: 'charlie' })
      await kafka.produce('events', { action: 'purchase', user: 'alice', amount: 50 })
    })

    it('should find all messages without filter', async () => {
      const messages = []
      for await (const msg of kafka.find('events')) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(4)
    })

    it('should filter by exact match', async () => {
      const messages = []
      for await (const msg of kafka.find('events', { action: 'click' })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
    })

    it('should filter with $gte operator', async () => {
      const messages = []
      for await (const msg of kafka.find('events', { amount: { $gte: 75 } })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(1)
      expect((messages[0]._value as { amount: number }).amount).toBe(100)
    })

    it('should respect limit option', async () => {
      const messages = []
      for await (const msg of kafka.find('events', {}, { limit: 2 })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
    })

    it('should respect skip option', async () => {
      const messages = []
      for await (const msg of kafka.find('events', {}, { skip: 2 })) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
      expect(messages[0]._offset).toBe(2n)
    })
  })

  describe('findOne()', () => {
    beforeEach(async () => {
      await kafka.produce('events', { id: 1 })
      await kafka.produce('events', { id: 2 })
    })

    it('should return first matching message', async () => {
      const msg = await kafka.findOne('events', { id: 2 })

      expect(msg).not.toBeNull()
      expect((msg!._value as { id: number }).id).toBe(2)
    })

    it('should return null when no match', async () => {
      const msg = await kafka.findOne('events', { id: 999 })

      expect(msg).toBeNull()
    })
  })

  describe('count()', () => {
    beforeEach(async () => {
      await kafka.produce('events', { type: 'a' })
      await kafka.produce('events', { type: 'b' })
      await kafka.produce('events', { type: 'a' })
    })

    it('should count all messages', async () => {
      const count = await kafka.count('events')

      expect(count).toBe(3)
    })

    it('should count filtered messages', async () => {
      const count = await kafka.count('events', { type: 'a' })

      expect(count).toBe(2)
    })
  })

  describe('consume()', () => {
    beforeEach(async () => {
      await kafka.produce('events', { msg: 1 })
      await kafka.produce('events', { msg: 2 })
      await kafka.produce('events', { msg: 3 })
    })

    it('should consume all messages', async () => {
      const messages = []
      for await (const msg of kafka.consume('events')) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(3)
    })
  })
})
