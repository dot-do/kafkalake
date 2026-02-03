/**
 * Built-in SerDe (Serializer/Deserializer) implementations for KafkaLake.
 *
 * Provides ready-to-use serializers for common formats:
 * - `jsonSerDe` - JSON serialization (default behavior, explicit opt-in)
 * - `stringSerDe` - Raw UTF-8 string passthrough
 * - `binarySerDe` - Raw binary (Uint8Array) passthrough
 *
 * @module serde
 */

import type { SerDe } from '../types.js'

/**
 * JSON SerDe - serializes values with JSON.stringify, deserializes with JSON.parse.
 *
 * This is the default serialization format for KafkaLake. Use this explicitly
 * when you want to be clear about the format, or when configuring a client
 * alongside a custom key serializer.
 *
 * @example
 * ```typescript
 * import { createClient, jsonSerDe } from '@dotdo/kafkalake'
 *
 * const client = createClient({
 *   serializer: jsonSerDe,
 *   deserializer: jsonSerDe,
 * })
 *
 * await client.produce('events', { action: 'click', count: 42 })
 * // Stored as: '{"action":"click","count":42}'
 * ```
 */
export const jsonSerDe: SerDe = {
  serialize(value: unknown): string {
    return JSON.stringify(value)
  },

  deserialize(data: Uint8Array | string): unknown {
    const str = typeof data === 'string' ? data : new TextDecoder().decode(data)
    return JSON.parse(str) as unknown
  },

  contentType: 'application/json',
}

/**
 * String SerDe - passes string values through without transformation.
 *
 * Useful when message payloads are already plain strings (e.g., log lines,
 * CSV rows, pre-serialized data). Non-string values are converted via
 * `String()` during serialization.
 *
 * @example
 * ```typescript
 * import { createClient, stringSerDe } from '@dotdo/kafkalake'
 *
 * const client = createClient({
 *   serializer: stringSerDe,
 *   deserializer: stringSerDe,
 * })
 *
 * await client.produce('logs', 'ERROR: connection timeout at 12:34:56')
 * ```
 */
export const stringSerDe: SerDe<string> = {
  serialize(value: string): string {
    return String(value)
  },

  deserialize(data: Uint8Array | string): string {
    if (typeof data === 'string') {
      return data
    }
    return new TextDecoder().decode(data)
  },

  contentType: 'text/plain',
}

/**
 * Binary SerDe - passes Uint8Array values through without transformation.
 *
 * Useful when message payloads are already binary (e.g., Protocol Buffers,
 * Avro, MessagePack, or any custom binary format). String inputs are
 * encoded to UTF-8 bytes during deserialization.
 *
 * @example
 * ```typescript
 * import { createClient, binarySerDe } from '@dotdo/kafkalake'
 *
 * const client = createClient({
 *   serializer: binarySerDe,
 *   deserializer: binarySerDe,
 * })
 *
 * const payload = new Uint8Array([0x01, 0x02, 0x03])
 * await client.produce('binary-topic', payload)
 * ```
 */
export const binarySerDe: SerDe<Uint8Array> = {
  serialize(value: Uint8Array): Uint8Array {
    if (value instanceof Uint8Array) {
      return value
    }
    // Fallback: encode string-like values to bytes
    return new TextEncoder().encode(String(value))
  },

  deserialize(data: Uint8Array | string): Uint8Array {
    if (data instanceof Uint8Array) {
      return data
    }
    return new TextEncoder().encode(data)
  },

  contentType: 'application/octet-stream',
}
