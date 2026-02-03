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
import type { SerDe } from '../types.js';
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
export declare const jsonSerDe: SerDe;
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
export declare const stringSerDe: SerDe<string>;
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
export declare const binarySerDe: SerDe<Uint8Array>;
//# sourceMappingURL=index.d.ts.map