/**
 * Tests for utility functions
 */

import { describe, it, expect, beforeEach } from 'vitest'
import {
  Mutex,
  LockManager,
  MutexManager,
  offsetToString,
  stringToOffset,
  partitionOffsetsToJson,
  jsonToPartitionOffsets,
  topicOffsetsToJson,
  jsonToTopicOffsets,
  bigintReplacer,
  bigintReviver,
  serializeWithBigint,
  parseWithBigint,
  toBigIntOffset,
  compareOffsets,
} from '../../src/utils/index.js'

describe('Lock Manager Utilities', () => {
  describe('Mutex', () => {
    it('should allow sequential access', async () => {
      const mutex = new Mutex()
      const results: number[] = []

      const release1 = await mutex.acquire()
      results.push(1)
      release1()

      const release2 = await mutex.acquire()
      results.push(2)
      release2()

      expect(results).toEqual([1, 2])
    })

    it('should block concurrent access', async () => {
      const mutex = new Mutex()
      const results: string[] = []

      const task1 = async () => {
        const release = await mutex.acquire()
        results.push('start1')
        await new Promise(r => setTimeout(r, 10))
        results.push('end1')
        release()
      }

      const task2 = async () => {
        const release = await mutex.acquire()
        results.push('start2')
        results.push('end2')
        release()
      }

      await Promise.all([task1(), task2()])

      // Task 2 should not start until task 1 finishes
      expect(results.indexOf('start2')).toBeGreaterThan(results.indexOf('end1'))
    })
  })

  describe('LockManager', () => {
    let lockManager: LockManager

    beforeEach(() => {
      lockManager = new LockManager()
    })

    it('should execute functions with exclusive access', async () => {
      const results: number[] = []

      await lockManager.withLock('test', async () => {
        results.push(1)
        await new Promise(r => setTimeout(r, 5))
        results.push(2)
      })

      expect(results).toEqual([1, 2])
    })

    it('should serialize access to the same key', async () => {
      const results: string[] = []

      const task1 = lockManager.withLock('shared', async () => {
        results.push('start1')
        await new Promise(r => setTimeout(r, 10))
        results.push('end1')
        return 'result1'
      })

      const task2 = lockManager.withLock('shared', async () => {
        results.push('start2')
        results.push('end2')
        return 'result2'
      })

      const [r1, r2] = await Promise.all([task1, task2])

      expect(r1).toBe('result1')
      expect(r2).toBe('result2')
      expect(results.indexOf('start2')).toBeGreaterThan(results.indexOf('end1'))
    })

    it('should allow parallel access to different keys', async () => {
      const results: string[] = []

      const task1 = lockManager.withLock('key1', async () => {
        results.push('start1')
        await new Promise(r => setTimeout(r, 10))
        results.push('end1')
      })

      const task2 = lockManager.withLock('key2', async () => {
        results.push('start2')
        await new Promise(r => setTimeout(r, 10))
        results.push('end2')
      })

      await Promise.all([task1, task2])

      // Both tasks should be able to start immediately
      const start1Idx = results.indexOf('start1')
      const start2Idx = results.indexOf('start2')
      expect(Math.abs(start1Idx - start2Idx)).toBeLessThanOrEqual(1)
    })

    it('should acquire and release lock manually', async () => {
      const release = await lockManager.acquireLock('manual')
      expect(lockManager.isLocked('manual')).toBe(true)

      release()
      expect(lockManager.isLocked('manual')).toBe(false)
    })
  })
})

describe('Offset Utilities', () => {
  describe('offsetToString / stringToOffset', () => {
    it('should convert bigint to string', () => {
      expect(offsetToString(123n)).toBe('123')
      expect(offsetToString(0n)).toBe('0')
      expect(offsetToString(9007199254740992n)).toBe('9007199254740992')
    })

    it('should convert string to bigint', () => {
      expect(stringToOffset('123')).toBe(123n)
      expect(stringToOffset('0')).toBe(0n)
      expect(stringToOffset('9007199254740992')).toBe(9007199254740992n)
    })

    it('should round-trip correctly', () => {
      const original = 12345678901234567890n
      expect(stringToOffset(offsetToString(original))).toBe(original)
    })
  })

  describe('partitionOffsetsToJson / jsonToPartitionOffsets', () => {
    it('should convert partition map to JSON format', () => {
      const map = new Map<number, bigint>([
        [0, 100n],
        [1, 200n],
        [2, 300n],
      ])

      const json = partitionOffsetsToJson(map)
      expect(json).toEqual({
        0: '100',
        1: '200',
        2: '300',
      })
    })

    it('should convert JSON to partition map', () => {
      const json = { 0: '100', 1: '200', 2: '300' }
      const map = jsonToPartitionOffsets(json)

      expect(map.size).toBe(3)
      expect(map.get(0)).toBe(100n)
      expect(map.get(1)).toBe(200n)
      expect(map.get(2)).toBe(300n)
    })

    it('should round-trip correctly', () => {
      const original = new Map<number, bigint>([
        [0, 12345678901234567890n],
        [5, 99999999999999999999n],
      ])

      const result = jsonToPartitionOffsets(partitionOffsetsToJson(original))
      expect(result.get(0)).toBe(original.get(0))
      expect(result.get(5)).toBe(original.get(5))
    })
  })

  describe('topicOffsetsToJson / jsonToTopicOffsets', () => {
    it('should convert topic-partition map to JSON format', () => {
      const map = new Map<string, Map<number, bigint>>([
        ['topic1', new Map([[0, 100n], [1, 200n]])],
        ['topic2', new Map([[0, 300n]])],
      ])

      const json = topicOffsetsToJson(map)
      expect(json).toEqual({
        topic1: { 0: '100', 1: '200' },
        topic2: { 0: '300' },
      })
    })

    it('should convert JSON to topic-partition map', () => {
      const json = {
        topic1: { 0: '100', 1: '200' },
        topic2: { 0: '300' },
      }
      const map = jsonToTopicOffsets(json)

      expect(map.size).toBe(2)
      expect(map.get('topic1')?.get(0)).toBe(100n)
      expect(map.get('topic1')?.get(1)).toBe(200n)
      expect(map.get('topic2')?.get(0)).toBe(300n)
    })
  })

  describe('bigintReplacer / bigintReviver', () => {
    it('should convert bigint to string with n suffix', () => {
      expect(bigintReplacer('key', 123n)).toBe('123n')
      expect(bigintReplacer('key', 0n)).toBe('0n')
      expect(bigintReplacer('key', -456n)).toBe('-456n')
    })

    it('should leave other values unchanged', () => {
      expect(bigintReplacer('key', 'hello')).toBe('hello')
      expect(bigintReplacer('key', 123)).toBe(123)
      expect(bigintReplacer('key', null)).toBe(null)
    })

    it('should revive strings with n suffix to bigint', () => {
      expect(bigintReviver('key', '123n')).toBe(123n)
      expect(bigintReviver('key', '0n')).toBe(0n)
      expect(bigintReviver('key', '-456n')).toBe(-456n)
    })

    it('should leave other strings unchanged', () => {
      expect(bigintReviver('key', 'hello')).toBe('hello')
      expect(bigintReviver('key', '123')).toBe('123')
    })
  })

  describe('serializeWithBigint / parseWithBigint', () => {
    it('should serialize object with bigint values', () => {
      const obj = { offset: 123n, name: 'test' }
      const json = serializeWithBigint(obj)
      expect(json).toBe('{"offset":"123n","name":"test"}')
    })

    it('should parse JSON with bigint strings', () => {
      const json = '{"offset":"123n","name":"test"}'
      const obj = parseWithBigint<{ offset: bigint; name: string }>(json)
      expect(obj.offset).toBe(123n)
      expect(obj.name).toBe('test')
    })

    it('should handle nested bigints', () => {
      const obj = {
        offsets: {
          topic1: { 0: 100n, 1: 200n },
          topic2: { 0: 300n },
        },
        timestamp: 1234567890n,
      }

      const json = serializeWithBigint(obj)
      const parsed = parseWithBigint<typeof obj>(json)

      expect(parsed.offsets.topic1[0]).toBe(100n)
      expect(parsed.offsets.topic1[1]).toBe(200n)
      expect(parsed.offsets.topic2[0]).toBe(300n)
      expect(parsed.timestamp).toBe(1234567890n)
    })
  })

  describe('toBigIntOffset', () => {
    it('should convert number to bigint', () => {
      expect(toBigIntOffset(123)).toBe(123n)
      expect(toBigIntOffset(0)).toBe(0n)
    })

    it('should pass through bigint', () => {
      expect(toBigIntOffset(123n)).toBe(123n)
    })

    it('should convert string to bigint', () => {
      expect(toBigIntOffset('123')).toBe(123n)
    })
  })

  describe('compareOffsets', () => {
    it('should return -1 when a < b', () => {
      expect(compareOffsets(100n, 200n)).toBe(-1)
      expect(compareOffsets(100, 200n)).toBe(-1)
      expect(compareOffsets(100n, 200)).toBe(-1)
    })

    it('should return 0 when a == b', () => {
      expect(compareOffsets(100n, 100n)).toBe(0)
      expect(compareOffsets(100, 100n)).toBe(0)
      expect(compareOffsets(100n, 100)).toBe(0)
    })

    it('should return 1 when a > b', () => {
      expect(compareOffsets(200n, 100n)).toBe(1)
      expect(compareOffsets(200, 100n)).toBe(1)
      expect(compareOffsets(200n, 100)).toBe(1)
    })
  })
})
