/**
 * Unit tests for SSE message size limits
 *
 * Tests that SSE data is size-checked before JSON.parse to prevent
 * memory exhaustion attacks from malicious servers.
 *
 * All tests use real implementations - no mocking.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { SSEMessageTooLargeError } from '../../src/errors.js'
import { DEFAULT_LIMITS } from '../../src/validation.js'
import { MAX_SSE_MESSAGE_SIZE, parseSSEMessage } from '../../src/client/streaming-client.js'
import { KafkaLakeClient, createClient } from '../../src/client/index.js'
import { uniqueTestId } from '../lib/unique-id.js'

describe('SSE Message Size Limits', () => {
  describe('SSEMessageTooLargeError', () => {
    it('should create error with message and size info', () => {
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

    it('should include size details in error for debugging', () => {
      const error = new SSEMessageTooLargeError('SSE message exceeds size limit', {
        size: 5_242_880,
        maxSize: 1_048_576,
      })

      expect(error.size).toBe(5_242_880)
      expect(error.maxSize).toBe(1_048_576)
      // The error should have enough info for debugging
      expect(error.message).toContain('size limit')
    })
  })

  describe('MAX_SSE_MESSAGE_SIZE constant', () => {
    it('should match MAX_MESSAGE_SIZE default (1MB)', () => {
      expect(MAX_SSE_MESSAGE_SIZE).toBe(DEFAULT_LIMITS.MAX_MESSAGE_SIZE)
      expect(MAX_SSE_MESSAGE_SIZE).toBe(1024 * 1024)
    })
  })

  describe('parseSSEMessage size validation', () => {
    it('should parse messages under MAX_SSE_MESSAGE_SIZE normally', () => {
      const smallMessage = JSON.stringify({
        _offset: 0,
        _ts: Date.now() * 1_000_000,
        _partition: 0,
        _value: { foo: 'bar' },
      })

      const result = parseSSEMessage<{ foo: string }>(smallMessage)

      expect(result._value.foo).toBe('bar')
    })

    it('should throw SSEMessageTooLargeError for messages over limit', () => {
      // Create a message larger than 1MB
      const largeData = 'x'.repeat(1024 * 1024 + 1000) // Just over 1MB
      const largeMessage = JSON.stringify({
        _offset: 0,
        _ts: Date.now() * 1_000_000,
        _partition: 0,
        _value: { data: largeData },
      })

      expect(() => parseSSEMessage(largeMessage)).toThrow(SSEMessageTooLargeError)
    })

    it('should check size before JSON.parse to prevent memory exhaustion', () => {
      // Create a very large message that would be expensive to parse
      const hugeData = 'x'.repeat(5 * 1024 * 1024) // 5MB
      const hugeMessage = JSON.stringify({
        _offset: 0,
        _ts: Date.now() * 1_000_000,
        _partition: 0,
        _value: { data: hugeData },
      })

      // parseSSEMessage should check size first and throw without attempting full parse
      expect(() => parseSSEMessage(hugeMessage)).toThrow(SSEMessageTooLargeError)
    })

    it('should include message size in error details', () => {
      const largeData = 'y'.repeat(2 * 1024 * 1024) // 2MB
      const largeMessage = JSON.stringify({
        _offset: 0,
        _ts: Date.now() * 1_000_000,
        _partition: 0,
        _value: { data: largeData },
      })

      try {
        parseSSEMessage(largeMessage)
        expect.fail('Should have thrown SSEMessageTooLargeError')
      } catch (error) {
        expect(error).toBeInstanceOf(SSEMessageTooLargeError)
        const sseError = error as SSEMessageTooLargeError
        // Size should be approximately 2MB (the JSON string length)
        expect(sseError.size).toBeGreaterThan(2 * 1024 * 1024)
        expect(sseError.maxSize).toBe(1024 * 1024)
      }
    })

    it('should allow messages exactly at the limit', () => {
      // Create a message exactly at the limit (need to account for JSON overhead)
      // The message structure adds some overhead, so we need to calculate
      const baseOverhead = JSON.stringify({
        _offset: 0,
        _ts: Date.now() * 1_000_000,
        _partition: 0,
        _value: { data: '' },
      }).length

      const dataSize = 1024 * 1024 - baseOverhead - 10 // Leave a bit of margin
      const exactMessage = JSON.stringify({
        _offset: 0,
        _ts: Date.now() * 1_000_000,
        _partition: 0,
        _value: { data: 'a'.repeat(dataSize) },
      })

      // Verify the message is under the limit
      expect(exactMessage.length).toBeLessThanOrEqual(1024 * 1024)

      // Should not throw
      const result = parseSSEMessage(exactMessage)
      expect(result._offset).toBe(0n)
    })
  })

  describe('Real streaming with size limits', () => {
    let client: KafkaLakeClient

    beforeEach(() => {
      client = createClient()
    })

    it('should stream normal-sized messages successfully', async () => {
      const topic = `size-test-normal-${uniqueTestId()}`

      // Produce normal-sized messages
      await client.produce(topic, { id: 1, data: 'hello' })
      await client.produce(topic, { id: 2, data: 'world' })

      const messages: unknown[] = []
      for await (const msg of client.stream(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
    })

    it('should stream medium-sized messages successfully', async () => {
      const topic = `size-test-medium-${uniqueTestId()}`

      // Produce medium-sized messages (100KB each)
      const mediumData = 'x'.repeat(100_000)
      await client.produce(topic, { id: 1, data: mediumData })
      await client.produce(topic, { id: 2, data: mediumData })

      const messages: unknown[] = []
      for await (const msg of client.stream(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
    })

    it('should stream large messages under the limit', async () => {
      const topic = `size-test-large-${uniqueTestId()}`

      // Produce a message close to but under 1MB
      // Account for JSON structure overhead and leave margin
      const largeData = 'x'.repeat(900_000) // ~900KB
      await client.produce(topic, { id: 1, data: largeData })

      const messages: unknown[] = []
      for await (const msg of client.stream(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
    })
  })

  describe('Edge cases for size limits', () => {
    it('should handle empty message', () => {
      const emptyValue = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: {},
      })

      const result = parseSSEMessage(emptyValue)
      expect(result._offset).toBe(0n)
      expect(result._value).toEqual({})
    })

    it('should handle message with null value', () => {
      const nullValue = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: null,
      })

      const result = parseSSEMessage(nullValue)
      expect(result._value).toBeNull()
    })

    it('should handle message with empty string value', () => {
      const emptyStringValue = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { data: '' },
      })

      const result = parseSSEMessage<{ data: string }>(emptyStringValue)
      expect(result._value.data).toBe('')
    })

    it('should accurately report size for non-ASCII characters', () => {
      // Unicode characters may have different byte sizes
      // We measure by string length (character count) not byte count
      const unicodeData = '\u4e16\u754c'.repeat(500_000) // Chinese characters
      const message = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { text: unicodeData },
      })

      // This may or may not exceed the limit depending on character count
      // The point is that size is measured consistently
      if (message.length > 1024 * 1024) {
        expect(() => parseSSEMessage(message)).toThrow(SSEMessageTooLargeError)
      } else {
        const result = parseSSEMessage(message)
        expect(result._offset).toBe(0n)
      }
    })

    it('should handle messages with many small fields', () => {
      // Create a message with many small fields instead of one large field
      const manyFields: Record<string, number> = {}
      for (let i = 0; i < 1000; i++) {
        manyFields[`field_${i}`] = i
      }

      const message = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: manyFields,
      })

      // Should work as long as total size is under limit
      const result = parseSSEMessage<Record<string, number>>(message)
      expect(result._value.field_0).toBe(0)
      expect(result._value.field_999).toBe(999)
    })

    it('should handle deeply nested structure within size limit', () => {
      // Create a deeply nested but small structure
      let nested: unknown = { value: 'leaf' }
      for (let i = 0; i < 20; i++) {
        nested = { nested }
      }

      const message = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: nested,
      })

      const result = parseSSEMessage(message)
      expect(result._offset).toBe(0n)
    })
  })

  describe('Size limit boundary conditions', () => {
    it('should reject message exactly 1 byte over limit', () => {
      // Calculate exact size needed to be 1 byte over
      const overhead = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { d: '' },
      }).length

      const dataSize = 1024 * 1024 - overhead + 1 // Exactly 1 byte over
      const overLimitMessage = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { d: 'a'.repeat(dataSize) },
      })

      expect(overLimitMessage.length).toBeGreaterThan(1024 * 1024)
      expect(() => parseSSEMessage(overLimitMessage)).toThrow(SSEMessageTooLargeError)
    })

    it('should accept message exactly at limit', () => {
      // Calculate exact size needed to be at limit
      const overhead = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { d: '' },
      }).length

      const dataSize = 1024 * 1024 - overhead // Exactly at limit
      const atLimitMessage = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { d: 'a'.repeat(dataSize) },
      })

      expect(atLimitMessage.length).toBe(1024 * 1024)

      // Should not throw
      const result = parseSSEMessage(atLimitMessage)
      expect(result._offset).toBe(0n)
    })

    it('should accept message exactly 1 byte under limit', () => {
      const overhead = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { d: '' },
      }).length

      const dataSize = 1024 * 1024 - overhead - 1 // 1 byte under
      const underLimitMessage = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { d: 'a'.repeat(dataSize) },
      })

      expect(underLimitMessage.length).toBe(1024 * 1024 - 1)

      // Should not throw
      const result = parseSSEMessage(underLimitMessage)
      expect(result._offset).toBe(0n)
    })
  })

  describe('Performance considerations', () => {
    it('should reject large messages quickly without parsing JSON', () => {
      // Create a 10MB message
      const hugeData = 'x'.repeat(10 * 1024 * 1024)
      const hugeMessage = JSON.stringify({
        _offset: 0,
        _ts: 1000000000000000000,
        _partition: 0,
        _value: { data: hugeData },
      })

      const startTime = performance.now()
      expect(() => parseSSEMessage(hugeMessage)).toThrow(SSEMessageTooLargeError)
      const elapsed = performance.now() - startTime

      // Should be very fast since it checks size before parsing
      // Allow generous time for test stability but should be well under 100ms
      expect(elapsed).toBeLessThan(100)
    })

    it('should efficiently process many small messages', () => {
      const messages: string[] = []
      for (let i = 0; i < 1000; i++) {
        messages.push(
          JSON.stringify({
            _offset: i,
            _ts: 1000000000000000000 + i,
            _partition: 0,
            _value: { id: i },
          })
        )
      }

      const startTime = performance.now()
      for (const msg of messages) {
        parseSSEMessage(msg)
      }
      const elapsed = performance.now() - startTime

      // 1000 small message parses should be fast
      // Allow generous time for test stability
      expect(elapsed).toBeLessThan(500)
    })
  })
})
