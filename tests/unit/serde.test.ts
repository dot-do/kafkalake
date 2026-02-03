/**
 * Unit tests for SerDe (Serializer/Deserializer) interface and built-in implementations
 */

import { describe, it, expect } from 'vitest'
import { jsonSerDe, stringSerDe, binarySerDe } from '../../src/serde/index.js'
import type { Serializer, Deserializer, SerDe } from '../../src/types.js'

// =============================================================================
// JSON SerDe Tests
// =============================================================================

describe('jsonSerDe', () => {
  it('should have application/json content type', () => {
    expect(jsonSerDe.contentType).toBe('application/json')
  })

  it('should serialize objects to JSON strings', () => {
    const result = jsonSerDe.serialize({ action: 'click', count: 42 })
    expect(result).toBe('{"action":"click","count":42}')
  })

  it('should serialize primitive values', () => {
    expect(jsonSerDe.serialize('hello')).toBe('"hello"')
    expect(jsonSerDe.serialize(42)).toBe('42')
    expect(jsonSerDe.serialize(true)).toBe('true')
    expect(jsonSerDe.serialize(null)).toBe('null')
  })

  it('should serialize arrays', () => {
    const result = jsonSerDe.serialize([1, 2, 3])
    expect(result).toBe('[1,2,3]')
  })

  it('should serialize nested objects', () => {
    const value = { user: { name: 'Alice', roles: ['admin', 'user'] } }
    const result = jsonSerDe.serialize(value)
    expect(result).toBe('{"user":{"name":"Alice","roles":["admin","user"]}}')
  })

  it('should deserialize JSON strings back to objects', () => {
    const result = jsonSerDe.deserialize('{"action":"click","count":42}')
    expect(result).toEqual({ action: 'click', count: 42 })
  })

  it('should deserialize JSON primitives', () => {
    expect(jsonSerDe.deserialize('"hello"')).toBe('hello')
    expect(jsonSerDe.deserialize('42')).toBe(42)
    expect(jsonSerDe.deserialize('true')).toBe(true)
    expect(jsonSerDe.deserialize('null')).toBeNull()
  })

  it('should deserialize Uint8Array input (UTF-8 encoded JSON)', () => {
    const encoded = new TextEncoder().encode('{"key":"value"}')
    const result = jsonSerDe.deserialize(encoded)
    expect(result).toEqual({ key: 'value' })
  })

  it('should round-trip objects through serialize/deserialize', () => {
    const original = {
      id: 'msg-001',
      type: 'purchase',
      amount: 99.99,
      tags: ['electronics', 'sale'],
      metadata: { source: 'web' },
    }

    const serialized = jsonSerDe.serialize(original)
    const deserialized = jsonSerDe.deserialize(serialized)
    expect(deserialized).toEqual(original)
  })

  it('should throw on invalid JSON during deserialization', () => {
    expect(() => jsonSerDe.deserialize('not valid json')).toThrow(SyntaxError)
  })

  it('should throw on empty string during deserialization', () => {
    expect(() => jsonSerDe.deserialize('')).toThrow(SyntaxError)
  })
})

// =============================================================================
// String SerDe Tests
// =============================================================================

describe('stringSerDe', () => {
  it('should have text/plain content type', () => {
    expect(stringSerDe.contentType).toBe('text/plain')
  })

  it('should serialize strings as-is', () => {
    const result = stringSerDe.serialize('hello world')
    expect(result).toBe('hello world')
  })

  it('should convert non-string values via String()', () => {
    // TypeScript enforces string type, but at runtime values may be coerced
    const serializeAny = stringSerDe.serialize as (value: unknown) => string
    expect(serializeAny(42)).toBe('42')
    expect(serializeAny(true)).toBe('true')
  })

  it('should deserialize string input as-is', () => {
    const result = stringSerDe.deserialize('hello world')
    expect(result).toBe('hello world')
  })

  it('should deserialize Uint8Array input as UTF-8 string', () => {
    const encoded = new TextEncoder().encode('hello world')
    const result = stringSerDe.deserialize(encoded)
    expect(result).toBe('hello world')
  })

  it('should round-trip strings through serialize/deserialize', () => {
    const original = 'ERROR: connection timeout at 2024-01-01T00:00:00Z'
    const serialized = stringSerDe.serialize(original)
    const deserialized = stringSerDe.deserialize(serialized)
    expect(deserialized).toBe(original)
  })

  it('should handle empty strings', () => {
    expect(stringSerDe.serialize('')).toBe('')
    expect(stringSerDe.deserialize('')).toBe('')
  })

  it('should handle unicode strings', () => {
    const unicode = 'Hello \u4e16\u754c \ud83c\udf0d'
    const serialized = stringSerDe.serialize(unicode)
    const deserialized = stringSerDe.deserialize(serialized)
    expect(deserialized).toBe(unicode)
  })

  it('should handle unicode via Uint8Array round-trip', () => {
    const unicode = 'Hello \u4e16\u754c'
    const serialized = stringSerDe.serialize(unicode)
    const bytes = new TextEncoder().encode(serialized as string)
    const deserialized = stringSerDe.deserialize(bytes)
    expect(deserialized).toBe(unicode)
  })
})

// =============================================================================
// Binary SerDe Tests
// =============================================================================

describe('binarySerDe', () => {
  it('should have application/octet-stream content type', () => {
    expect(binarySerDe.contentType).toBe('application/octet-stream')
  })

  it('should serialize Uint8Array as-is', () => {
    const input = new Uint8Array([0x01, 0x02, 0x03])
    const result = binarySerDe.serialize(input)
    expect(result).toBeInstanceOf(Uint8Array)
    expect(result).toEqual(input)
  })

  it('should deserialize Uint8Array as-is', () => {
    const input = new Uint8Array([0xDE, 0xAD, 0xBE, 0xEF])
    const result = binarySerDe.deserialize(input)
    expect(result).toBeInstanceOf(Uint8Array)
    expect(result).toEqual(input)
  })

  it('should deserialize string input to UTF-8 Uint8Array', () => {
    const result = binarySerDe.deserialize('hello')
    expect(result).toBeInstanceOf(Uint8Array)
    expect(new TextDecoder().decode(result)).toBe('hello')
  })

  it('should round-trip binary data through serialize/deserialize', () => {
    const original = new Uint8Array([0x00, 0xFF, 0x42, 0x7F, 0x80])
    const serialized = binarySerDe.serialize(original)
    const deserialized = binarySerDe.deserialize(serialized)
    expect(deserialized).toEqual(original)
  })

  it('should handle empty Uint8Array', () => {
    const empty = new Uint8Array([])
    const serialized = binarySerDe.serialize(empty)
    const deserialized = binarySerDe.deserialize(serialized)
    expect(deserialized).toEqual(empty)
  })
})

// =============================================================================
// SerDe Interface / Type Tests
// =============================================================================

describe('SerDe interface', () => {
  it('should allow implementing a custom SerDe', () => {
    // Verify the interface can be implemented
    const csvSerDe: SerDe<string[]> = {
      serialize(value: string[]): string {
        return value.join(',')
      },
      deserialize(data: Uint8Array | string): string[] {
        const str = typeof data === 'string' ? data : new TextDecoder().decode(data)
        return str.split(',')
      },
      contentType: 'text/csv',
    }

    const original = ['Alice', 'Bob', 'Charlie']
    const serialized = csvSerDe.serialize(original)
    expect(serialized).toBe('Alice,Bob,Charlie')

    const deserialized = csvSerDe.deserialize(serialized)
    expect(deserialized).toEqual(original)
    expect(csvSerDe.contentType).toBe('text/csv')
  })

  it('should allow separate serializer and deserializer', () => {
    // Serializer only
    const serializer: Serializer<number> = {
      serialize(value: number): string {
        return value.toString(16)  // hex encoding
      },
      contentType: 'application/x-hex',
    }

    // Deserializer only
    const deserializer: Deserializer<number> = {
      deserialize(data: Uint8Array | string): number {
        const str = typeof data === 'string' ? data : new TextDecoder().decode(data)
        return parseInt(str, 16)
      },
    }

    const serialized = serializer.serialize(255)
    expect(serialized).toBe('ff')

    const deserialized = deserializer.deserialize('ff')
    expect(deserialized).toBe(255)
  })

  it('should allow SerDe without contentType', () => {
    const serde: SerDe<string> = {
      serialize(value: string): string { return value.toUpperCase() },
      deserialize(data: Uint8Array | string): string {
        const str = typeof data === 'string' ? data : new TextDecoder().decode(data)
        return str.toLowerCase()
      },
    }

    expect(serde.contentType).toBeUndefined()
    expect(serde.serialize('hello')).toBe('HELLO')
    expect(serde.deserialize('HELLO')).toBe('hello')
  })

  it('should be assignable to KafkaLakeOptions serializer/deserializer fields', () => {
    // Type-level test: this should compile without errors
    const options: import('../../src/types.js').KafkaLakeOptions = {
      serializer: jsonSerDe,
      deserializer: jsonSerDe,
    }

    expect(options.serializer).toBeDefined()
    expect(options.deserializer).toBeDefined()
  })

  it('should allow using different serializer and deserializer types', () => {
    // A common pattern: serialize as JSON string, deserialize into typed objects
    const options: import('../../src/types.js').KafkaLakeOptions = {
      serializer: jsonSerDe,
      deserializer: {
        deserialize(data: Uint8Array | string): Record<string, unknown> {
          const str = typeof data === 'string' ? data : new TextDecoder().decode(data)
          return JSON.parse(str) as Record<string, unknown>
        },
      },
    }

    expect(options.serializer).toBeDefined()
    expect(options.deserializer).toBeDefined()
  })
})

// =============================================================================
// Cross-SerDe Compatibility Tests
// =============================================================================

describe('cross-SerDe compatibility', () => {
  it('jsonSerDe output can be consumed by stringSerDe (as raw JSON text)', () => {
    const value = { key: 'value' }
    const jsonStr = jsonSerDe.serialize(value) as string

    // stringSerDe just passes through the raw JSON string
    const asString = stringSerDe.deserialize(jsonStr)
    expect(asString).toBe('{"key":"value"}')
  })

  it('stringSerDe output can be consumed by jsonSerDe (if valid JSON)', () => {
    const jsonText = '{"action":"click"}'
    const serialized = stringSerDe.serialize(jsonText) as string

    // jsonSerDe can parse it back
    const parsed = jsonSerDe.deserialize(serialized)
    expect(parsed).toEqual({ action: 'click' })
  })

  it('all built-in SerDes implement both serialize and deserialize', () => {
    const serdes = [jsonSerDe, stringSerDe, binarySerDe]

    for (const serde of serdes) {
      expect(typeof serde.serialize).toBe('function')
      expect(typeof serde.deserialize).toBe('function')
      expect(typeof serde.contentType).toBe('string')
    }
  })
})
