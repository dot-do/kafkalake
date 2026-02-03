/**
 * BigInt Serialization Safety Tests
 *
 * Tests for safe BigInt serialization that prevents data corruption
 * when messages contain strings that look like the serialization markers.
 */

import { describe, it, expect } from 'vitest'
import {
  serializeBigInt,
  deserializeBigInt,
  serializeBigIntAsNumber,
  bigintReplacer,
  bigintReviver,
} from '../../src/utils/bigint-serialization.js'

describe('BigInt Serialization Safety', () => {
  describe('serializeBigInt / deserializeBigInt', () => {
    it('should round-trip simple BigInt values', () => {
      const original = { offset: 123n, count: 456n }
      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized)

      expect(deserialized).toEqual(original)
      expect((deserialized as typeof original).offset).toBe(123n)
      expect((deserialized as typeof original).count).toBe(456n)
    })

    it('should round-trip very large BigInt values', () => {
      // Test BigInt values larger than Number.MAX_SAFE_INTEGER
      const largeValue = BigInt('9007199254740993') // MAX_SAFE_INTEGER + 2
      const veryLargeValue = BigInt('12345678901234567890123456789')
      const original = { small: 123n, large: largeValue, veryLarge: veryLargeValue }

      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      expect(deserialized.small).toBe(123n)
      expect(deserialized.large).toBe(largeValue)
      expect(deserialized.veryLarge).toBe(veryLargeValue)
    })

    it('should round-trip negative BigInt values', () => {
      const original = { negative: -123n, veryNegative: BigInt('-9007199254740993') }
      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      expect(deserialized.negative).toBe(-123n)
      expect(deserialized.veryNegative).toBe(BigInt('-9007199254740993'))
    })

    it('should round-trip zero BigInt', () => {
      const original = { zero: 0n }
      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      expect(deserialized.zero).toBe(0n)
    })

    it('should NOT corrupt messages containing "__BIGINT__" strings', () => {
      // This is the critical test - the old pattern would corrupt this
      const original = {
        message: 'Some text with __BIGINT__123__BIGINT__ in it',
        description: '__BIGINT__456__BIGINT__',
        nested: {
          text: 'Another __BIGINT__789__BIGINT__ example',
        },
      }

      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      // The strings should be preserved exactly as-is, not converted to BigInt
      expect(deserialized.message).toBe('Some text with __BIGINT__123__BIGINT__ in it')
      expect(deserialized.description).toBe('__BIGINT__456__BIGINT__')
      expect(deserialized.nested.text).toBe('Another __BIGINT__789__BIGINT__ example')
    })

    it('should NOT corrupt messages containing "__bigint__" marker strings', () => {
      // Test that the new object-based encoding marker doesn't corrupt data either
      const original = {
        message: 'Text with {"__bigint__": "123"} in it',
        data: '{"__bigint__":"456"}',
      }

      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      expect(deserialized.message).toBe('Text with {"__bigint__": "123"} in it')
      expect(deserialized.data).toBe('{"__bigint__":"456"}')
    })

    it('should handle nested objects with BigInt values', () => {
      const original = {
        level1: {
          offset: 100n,
          level2: {
            timestamp: 200n,
            level3: {
              id: 300n,
            },
          },
        },
      }

      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      expect(deserialized.level1.offset).toBe(100n)
      expect(deserialized.level1.level2.timestamp).toBe(200n)
      expect(deserialized.level1.level2.level3.id).toBe(300n)
    })

    it('should handle arrays with BigInt values', () => {
      const original = {
        offsets: [1n, 2n, 3n],
        mixed: [1n, 'text', 2n, 123, 3n],
      }

      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      expect(deserialized.offsets).toEqual([1n, 2n, 3n])
      expect(deserialized.mixed).toEqual([1n, 'text', 2n, 123, 3n])
    })

    it('should handle arrays of objects with BigInt values', () => {
      const original = {
        messages: [
          { _offset: 0n, _ts: 1000n, value: 'first' },
          { _offset: 1n, _ts: 1001n, value: 'second' },
          { _offset: 2n, _ts: 1002n, value: 'third' },
        ],
      }

      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      expect(deserialized.messages[0]._offset).toBe(0n)
      expect(deserialized.messages[1]._offset).toBe(1n)
      expect(deserialized.messages[2]._offset).toBe(2n)
      expect(deserialized.messages[0].value).toBe('first')
    })

    it('should handle mixed primitive types correctly', () => {
      const original = {
        bigint: 123n,
        number: 456,
        string: 'hello',
        boolean: true,
        null: null,
        undefined: undefined,
      }

      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as Record<string, unknown>

      expect(deserialized.bigint).toBe(123n)
      expect(deserialized.number).toBe(456)
      expect(deserialized.string).toBe('hello')
      expect(deserialized.boolean).toBe(true)
      expect(deserialized.null).toBe(null)
      // undefined is not serialized in JSON
      expect(deserialized.undefined).toBeUndefined()
    })

    it('should not convert numeric strings to BigInt', () => {
      const original = {
        numericString: '12345',
        phoneNumber: '555-1234',
        zipCode: '90210',
      }

      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      expect(deserialized.numericString).toBe('12345')
      expect(typeof deserialized.numericString).toBe('string')
      expect(deserialized.phoneNumber).toBe('555-1234')
      expect(deserialized.zipCode).toBe('90210')
    })

    it('should handle empty objects and arrays', () => {
      const original = {
        emptyObj: {},
        emptyArr: [],
        nested: { empty: {} },
      }

      const serialized = serializeBigInt(original)
      const deserialized = deserializeBigInt(serialized) as typeof original

      expect(deserialized.emptyObj).toEqual({})
      expect(deserialized.emptyArr).toEqual([])
      expect(deserialized.nested.empty).toEqual({})
    })
  })

  describe('bigintReplacer', () => {
    it('should convert BigInt to object-based encoding', () => {
      const result = JSON.stringify({ value: 123n }, bigintReplacer)
      // Should use object-based encoding, not string markers
      expect(result).toContain('__bigint__')
      expect(result).not.toContain('__BIGINT__123__BIGINT__')
    })

    it('should handle negative BigInt', () => {
      const result = JSON.stringify({ value: -456n }, bigintReplacer)
      expect(result).toContain('-456')
    })
  })

  describe('bigintReviver', () => {
    it('should convert object-based encoding back to BigInt', () => {
      const json = '{"value":{"__bigint__":"123"}}'
      const result = JSON.parse(json, bigintReviver) as { value: bigint }
      expect(result.value).toBe(123n)
    })

    it('should handle negative BigInt', () => {
      const json = '{"value":{"__bigint__":"-456"}}'
      const result = JSON.parse(json, bigintReviver) as { value: bigint }
      expect(result.value).toBe(-456n)
    })

    it('should not convert regular objects with __bigint__ key if they have extra properties', () => {
      const json = '{"value":{"__bigint__":"123","extra":"data"}}'
      const result = JSON.parse(json, bigintReviver) as { value: Record<string, string> }
      // Should NOT be converted to BigInt because it has extra properties
      expect(typeof result.value).toBe('object')
      expect(result.value.__bigint__).toBe('123')
    })
  })

  describe('serializeBigIntAsNumber', () => {
    it('should serialize BigInt as raw JSON numbers', () => {
      const result = serializeBigIntAsNumber({ offset: 123n })
      // Should produce raw number, not quoted string
      expect(result).toBe('{"offset":123}')
    })

    it('should handle negative BigInt as raw numbers', () => {
      const result = serializeBigIntAsNumber({ offset: -456n })
      expect(result).toBe('{"offset":-456}')
    })

    it('should handle very large BigInt', () => {
      const result = serializeBigIntAsNumber({ offset: BigInt('9007199254740993') })
      expect(result).toBe('{"offset":9007199254740993}')
    })

    it('should NOT corrupt strings containing marker patterns', () => {
      const result = serializeBigIntAsNumber({
        data: '__BIGINT__123__BIGINT__',
        value: '{"__bigint__":"456"}',
      })
      // Strings should be preserved as-is
      expect(result).toContain('"__BIGINT__123__BIGINT__"')
      expect(result).toContain('"{\\"__bigint__\\":\\"456\\"}"')
    })

    it('should produce valid JSON that can be parsed (BigInt becomes number)', () => {
      const original = { offset: 123n, data: 'hello' }
      const serialized = serializeBigIntAsNumber(original)
      const parsed = JSON.parse(serialized) as { offset: number; data: string }

      // Note: BigInt becomes number when parsed (this is output-only format)
      expect(parsed.offset).toBe(123)
      expect(parsed.data).toBe('hello')
    })
  })

  describe('KafkaLakeMessage simulation', () => {
    it('should correctly serialize a typical KafkaLakeMessage', () => {
      const message = {
        _offset: 12345n,
        _ts: BigInt(Date.now()) * 1_000_000n,
        _partition: 0,
        _key: 'user-123',
        _value: { action: 'click', count: 42 },
      }

      const serialized = serializeBigInt(message)
      const deserialized = deserializeBigInt(serialized) as typeof message

      expect(deserialized._offset).toBe(12345n)
      expect(typeof deserialized._ts).toBe('bigint')
      expect(deserialized._partition).toBe(0)
      expect(deserialized._key).toBe('user-123')
      expect(deserialized._value).toEqual({ action: 'click', count: 42 })
    })

    it('should handle message value containing potential marker strings', () => {
      const message = {
        _offset: 1n,
        _ts: 1000n,
        _partition: 0,
        _value: {
          text: '__BIGINT__999__BIGINT__',
          code: '{"__bigint__":"test"}',
        },
      }

      const serialized = serializeBigInt(message)
      const deserialized = deserializeBigInt(serialized) as typeof message

      // BigInt fields should be BigInt
      expect(deserialized._offset).toBe(1n)
      expect(deserialized._ts).toBe(1000n)

      // String values should be preserved exactly
      expect(deserialized._value.text).toBe('__BIGINT__999__BIGINT__')
      expect(deserialized._value.code).toBe('{"__bigint__":"test"}')
    })
  })
})
