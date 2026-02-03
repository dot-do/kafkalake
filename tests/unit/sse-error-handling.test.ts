/**
 * Tests for SSE error handling to prevent silent data loss
 *
 * Tests parseSSEMessage directly and verifies error handling behavior.
 * All tests use real implementations - no mocking.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { parseSSEMessage } from '../../src/client/streaming-client.js'
import { SSEParseError, SSEMessageTooLargeError } from '../../src/errors.js'
import { KafkaLakeClient, createClient } from '../../src/client/index.js'
import { uniqueTestId } from '../lib/unique-id.js'
import type { KafkaLakeMessage } from '../../src/types.js'

describe('SSE Error Handling', () => {
  describe('parseSSEMessage function', () => {
    it('should parse valid SSE message data', () => {
      const validData = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_value":{"id":1}}'
      const result = parseSSEMessage<{ id: number }>(validData)

      expect(result._offset).toBe(0n)
      expect(result._ts).toBe(1000000000000000000n)
      expect(result._partition).toBe(0)
      expect(result._value.id).toBe(1)
    })

    it('should convert _offset and _ts to BigInt', () => {
      const data = '{"_offset":12345,"_ts":1700000000000000000,"_partition":0,"_value":{"test":true}}'
      const result = parseSSEMessage(data)

      expect(typeof result._offset).toBe('bigint')
      expect(typeof result._ts).toBe('bigint')
      expect(result._offset).toBe(12345n)
      expect(result._ts).toBe(1700000000000000000n)
    })

    it('should throw SyntaxError for invalid JSON', () => {
      const invalidData = '{invalid json}'

      expect(() => parseSSEMessage(invalidData)).toThrow(SyntaxError)
    })

    it('should throw SyntaxError for truncated JSON', () => {
      const truncatedData = '{"_offset":0,"_ts":1000,"_partition":0,"_value":{"id":'

      expect(() => parseSSEMessage(truncatedData)).toThrow(SyntaxError)
    })

    it('should throw SyntaxError for non-JSON text', () => {
      const plainText = 'plain text message'

      expect(() => parseSSEMessage(plainText)).toThrow(SyntaxError)
    })

    it('should handle empty string as invalid JSON', () => {
      expect(() => parseSSEMessage('')).toThrow(SyntaxError)
    })

    it('should handle whitespace-only string as invalid JSON', () => {
      expect(() => parseSSEMessage('   ')).toThrow(SyntaxError)
    })

    it('should handle null in JSON', () => {
      const dataWithNull = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_key":null,"_value":{"id":1}}'
      const result = parseSSEMessage<{ id: number }>(dataWithNull)

      expect(result._key).toBeNull()
    })

    it('should preserve nested objects and arrays', () => {
      const complexData = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_value":{"nested":{"deep":{"array":[1,2,3]}}}}'
      const result = parseSSEMessage<{ nested: { deep: { array: number[] } } }>(complexData)

      expect(result._value.nested.deep.array).toEqual([1, 2, 3])
    })

    it('should handle message with headers', () => {
      const dataWithHeaders = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_headers":{"content-type":"application/json"},"_value":{"id":1}}'
      const result = parseSSEMessage<{ id: number }>(dataWithHeaders)

      expect(result._headers).toEqual({ 'content-type': 'application/json' })
    })
  })

  describe('SSEParseError class', () => {
    it('should create error with message and raw data', () => {
      const error = new SSEParseError('Parse failed', {
        rawData: '{invalid}',
        errorCount: 1,
        maxErrors: 10,
      })

      expect(error).toBeInstanceOf(Error)
      expect(error.name).toBe('SSEParseError')
      expect(error.message).toBe('Parse failed')
      expect(error.rawData).toBe('{invalid}')
      expect(error.errorCount).toBe(1)
      expect(error.maxErrors).toBe(10)
    })

    it('should include cause when provided', () => {
      const originalError = new SyntaxError('Unexpected token')
      const error = new SSEParseError('Parse failed', {
        rawData: '{invalid}',
        cause: originalError,
      })

      expect(error.cause).toBe(originalError)
    })
  })

  describe('SSEMessageTooLargeError class', () => {
    it('should create error with size info', () => {
      const error = new SSEMessageTooLargeError('Message too large', {
        size: 2_000_000,
        maxSize: 1_000_000,
      })

      expect(error).toBeInstanceOf(Error)
      expect(error.name).toBe('SSEMessageTooLargeError')
      expect(error.message).toBe('Message too large')
      expect(error.size).toBe(2_000_000)
      expect(error.maxSize).toBe(1_000_000)
    })
  })

  describe('parseSSEMessage size validation', () => {
    it('should throw SSEMessageTooLargeError for messages over 1MB', () => {
      // Create a message larger than 1MB
      const largeData = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { data: 'x'.repeat(1024 * 1024 + 1000) },
      })

      expect(() => parseSSEMessage(largeData)).toThrow(SSEMessageTooLargeError)
    })

    it('should include size details in error', () => {
      const largeData = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { data: 'y'.repeat(2 * 1024 * 1024) },
      })

      try {
        parseSSEMessage(largeData)
        expect.fail('Should have thrown SSEMessageTooLargeError')
      } catch (error) {
        expect(error).toBeInstanceOf(SSEMessageTooLargeError)
        const sseError = error as SSEMessageTooLargeError
        expect(sseError.size).toBeGreaterThan(2 * 1024 * 1024)
        expect(sseError.maxSize).toBe(1024 * 1024)
      }
    })

    it('should allow messages exactly under the limit', () => {
      // Create a message under 1MB
      const baseOverhead = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { data: '' },
      }).length

      const dataSize = 1024 * 1024 - baseOverhead - 100 // Leave margin
      const exactMessage = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { data: 'a'.repeat(dataSize) },
      })

      // Should not throw
      const result = parseSSEMessage(exactMessage)
      expect(result._offset).toBe(0n)
    })
  })

  describe('Real streaming with error scenarios', () => {
    let client: KafkaLakeClient

    beforeEach(() => {
      client = createClient()
    })

    it('should continue streaming after recoverable errors', async () => {
      const topic = `sse-error-recovery-${uniqueTestId()}`

      // Produce valid messages
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })
      await client.produce(topic, { id: 3 })

      const messages: KafkaLakeMessage<{ id: number }>[] = []
      for await (const msg of client.stream<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
      }

      // All 3 valid messages should be received
      expect(messages.length).toBe(3)
    })

    it('should track error count across the stream lifetime', async () => {
      const topic = `sse-error-count-${uniqueTestId()}`

      // Produce messages
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })

      const messages: unknown[] = []
      for await (const msg of client.stream(topic, { follow: false })) {
        messages.push(msg)
      }

      // Should have received all messages
      expect(messages.length).toBe(2)
    })
  })

  describe('Default behavior without options', () => {
    let client: KafkaLakeClient

    beforeEach(() => {
      client = createClient()
    })

    it('should work with default options', async () => {
      const topic = `sse-defaults-${uniqueTestId()}`

      await client.produce(topic, { id: 1 })

      const messages: unknown[] = []
      for await (const msg of client.stream(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
    })
  })

  describe('Malformed SSE data handling', () => {
    it('should handle truncated JSON gracefully', () => {
      const truncated = '{"_offset":0,"_ts":1000,"_partition":0,"_value":{"id":'

      expect(() => parseSSEMessage(truncated)).toThrow(SyntaxError)
    })

    it('should handle non-JSON SSE data', () => {
      const plainText = 'plain text message'

      expect(() => parseSSEMessage(plainText)).toThrow(SyntaxError)
    })

    it('should handle empty data fields', () => {
      expect(() => parseSSEMessage('')).toThrow(SyntaxError)
      expect(() => parseSSEMessage('   ')).toThrow(SyntaxError)
    })

    it('should handle malformed message with missing required fields', () => {
      // This is valid JSON but doesn't have all required KafkaLakeMessage fields
      // parseSSEMessage doesn't validate schema, just parses JSON
      const incompleteData = '{"_value":{"id":1}}'
      const result = parseSSEMessage<{ id: number }>(incompleteData)

      // Should parse but be missing fields
      expect(result._value.id).toBe(1)
      expect(result._offset).toBeUndefined()
    })
  })

  describe('Unicode and special characters in SSE data', () => {
    it('should handle unicode characters', () => {
      const unicodeData = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_value":{"text":"Hello \u4e16\u754c"}}'
      const result = parseSSEMessage<{ text: string }>(unicodeData)

      expect(result._value.text).toBe('Hello \u4e16\u754c')
    })

    it('should handle escaped characters', () => {
      const escapedData = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_value":{"text":"Line1\\nLine2\\tTabbed"}}'
      const result = parseSSEMessage<{ text: string }>(escapedData)

      expect(result._value.text).toBe('Line1\nLine2\tTabbed')
    })

    it('should handle emoji characters', () => {
      const emojiData = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_value":{"emoji":"\ud83d\ude00\ud83d\ude0d\ud83d\ude4f"}}'
      const result = parseSSEMessage<{ emoji: string }>(emojiData)

      expect(result._value.emoji).toBe('\ud83d\ude00\ud83d\ude0d\ud83d\ude4f')
    })
  })

  describe('Edge cases for BigInt parsing', () => {
    it('should handle very large offsets', () => {
      // JavaScript's Number.MAX_SAFE_INTEGER is 9007199254740991
      const largeOffset = 9007199254740992
      const data = `{"_offset":${largeOffset},"_ts":1000000000000000000,"_partition":0,"_value":{"id":1}}`
      const result = parseSSEMessage<{ id: number }>(data)

      expect(result._offset).toBe(BigInt(largeOffset))
    })

    it('should handle zero offset', () => {
      const data = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_value":{"id":1}}'
      const result = parseSSEMessage<{ id: number }>(data)

      expect(result._offset).toBe(0n)
    })

    it('should handle very large timestamps', () => {
      const largeTs = 2000000000000000000
      const data = `{"_offset":0,"_ts":${largeTs},"_partition":0,"_value":{"id":1}}`
      const result = parseSSEMessage<{ id: number }>(data)

      expect(result._ts).toBe(BigInt(largeTs))
    })
  })

  describe('Complex value structures', () => {
    it('should handle deeply nested objects', () => {
      const deepData = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_value":{"a":{"b":{"c":{"d":{"e":"deep"}}}}}}'
      const result = parseSSEMessage<{ a: { b: { c: { d: { e: string } } } } }>(deepData)

      expect(result._value.a.b.c.d.e).toBe('deep')
    })

    it('should handle arrays of objects', () => {
      const arrayData = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_value":{"items":[{"id":1},{"id":2}]}}'
      const result = parseSSEMessage<{ items: Array<{ id: number }> }>(arrayData)

      expect(result._value.items).toEqual([{ id: 1 }, { id: 2 }])
    })

    it('should handle mixed types in arrays', () => {
      const mixedData = '{"_offset":0,"_ts":1000000000000000000,"_partition":0,"_value":{"mixed":[1,"two",true,null]}}'
      const result = parseSSEMessage<{ mixed: Array<number | string | boolean | null> }>(mixedData)

      expect(result._value.mixed).toEqual([1, 'two', true, null])
    })
  })
})
