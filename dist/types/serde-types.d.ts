/**
 * SerDe (Serializer/Deserializer) types for KafkaLake
 */
/**
 * Serializer interface for converting typed values to wire format.
 *
 * Implementations convert application-level types to `Uint8Array` or `string`
 * for storage in the underlying Parquet/Delta Lake files.
 *
 * @typeParam T - The application-level type to serialize. Defaults to `unknown`.
 *
 * @example Custom Avro serializer
 * ```typescript
 * const avroSerializer: Serializer<MyEvent> = {
 *   serialize(value) {
 *     return avroSchema.toBuffer(value)
 *   },
 *   contentType: 'application/avro',
 * }
 * ```
 */
export interface Serializer<T = unknown> {
    /** Convert a typed value to wire format (Uint8Array or string) */
    serialize(value: T): Uint8Array | string;
    /**
     * Optional MIME content type hint (e.g., 'application/json', 'application/avro').
     * Stored in message headers when present, allowing consumers to auto-detect format.
     */
    contentType?: string;
}
/**
 * Deserializer interface for converting wire format back to typed values.
 *
 * Implementations convert `Uint8Array` or `string` data from storage
 * back into application-level types.
 *
 * @typeParam T - The application-level type to deserialize to. Defaults to `unknown`.
 *
 * @example Custom Avro deserializer
 * ```typescript
 * const avroDeserializer: Deserializer<MyEvent> = {
 *   deserialize(data) {
 *     return avroSchema.fromBuffer(data as Uint8Array)
 *   },
 * }
 * ```
 */
export interface Deserializer<T = unknown> {
    /** Convert wire format data back to a typed value */
    deserialize(data: Uint8Array | string): T;
}
/**
 * Combined Serializer and Deserializer interface.
 *
 * A SerDe provides both serialization and deserialization in a single object,
 * ensuring consistent encoding/decoding for a given data format.
 *
 * @typeParam T - The application-level type. Defaults to `unknown`.
 *
 * @example Using the built-in JSON SerDe
 * ```typescript
 * import { jsonSerDe } from '@dotdo/kafkalake'
 *
 * const client = createClient({
 *   serializer: jsonSerDe,
 *   deserializer: jsonSerDe,
 * })
 * ```
 *
 * @example Custom MessagePack SerDe
 * ```typescript
 * import { encode, decode } from '@msgpack/msgpack'
 *
 * const msgpackSerDe: SerDe<MyEvent> = {
 *   serialize(value) { return encode(value) },
 *   deserialize(data) { return decode(data as Uint8Array) as MyEvent },
 *   contentType: 'application/x-msgpack',
 * }
 *
 * const client = createClient({
 *   serializer: msgpackSerDe,
 *   deserializer: msgpackSerDe,
 * })
 * ```
 */
export interface SerDe<T = unknown> extends Serializer<T>, Deserializer<T> {
}
//# sourceMappingURL=serde-types.d.ts.map