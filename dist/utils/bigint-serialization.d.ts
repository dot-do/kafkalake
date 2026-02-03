/**
 * Safe BigInt Serialization
 *
 * Provides safe JSON serialization/deserialization for BigInt values.
 * Uses object-based encoding { "__bigint__": "123" } instead of string markers
 * to prevent data corruption when messages contain marker-like strings.
 *
 * @example
 * // Serialize
 * const json = serializeBigInt({ offset: 123n, data: "hello" })
 * // '{"offset":{"__bigint__":"123"},"data":"hello"}'
 *
 * // Deserialize
 * const obj = deserializeBigInt(json)
 * // { offset: 123n, data: "hello" }
 */
/**
 * JSON replacer function for BigInt serialization.
 *
 * Converts BigInt values to object-based encoding: { "__bigint__": "123" }
 * This is safe because the object structure cannot be accidentally
 * created by string content in user data.
 *
 * @param _key - JSON key (unused)
 * @param value - Value to potentially transform
 * @returns Transformed value with BigInt encoded as marker objects
 *
 * @example
 * JSON.stringify({ offset: 123n }, bigintReplacer)
 * // '{"offset":{"__bigint__":"123"}}'
 */
export declare function bigintReplacer(_key: string, value: unknown): unknown;
/**
 * JSON reviver function for BigInt deserialization.
 *
 * Converts object-based BigInt encoding back to actual BigInt values.
 * Only transforms objects that have exactly one property: __bigint__
 *
 * @param _key - JSON key (unused)
 * @param value - Value to potentially transform
 * @returns Transformed value with marker objects converted to BigInt
 *
 * @example
 * JSON.parse('{"offset":{"__bigint__":"123"}}', bigintReviver)
 * // { offset: 123n }
 */
export declare function bigintReviver(_key: string, value: unknown): unknown;
/**
 * Serialize an object containing BigInt values to a JSON string.
 *
 * BigInt values are encoded as { "__bigint__": "value" } objects,
 * which prevents data corruption when serialized strings contain
 * marker-like text.
 *
 * @param obj - Object to serialize (may contain BigInt values)
 * @returns JSON string with BigInt values safely encoded
 *
 * @example
 * const json = serializeBigInt({ offset: 123n, message: "hello" })
 * // '{"offset":{"__bigint__":"123"},"message":"hello"}'
 */
export declare function serializeBigInt(obj: unknown): string;
/**
 * Deserialize a JSON string that may contain encoded BigInt values.
 *
 * Converts { "__bigint__": "value" } objects back to actual BigInt values.
 *
 * @param json - JSON string to parse
 * @returns Parsed object with BigInt values restored
 *
 * @example
 * const obj = deserializeBigInt('{"offset":{"__bigint__":"123"}}')
 * // { offset: 123n }
 */
export declare function deserializeBigInt(json: string): unknown;
/**
 * Serialize an object with BigInt for use in SSE or WebSocket messages.
 *
 * This function produces JSON where BigInt values appear as raw numbers
 * (not quoted strings). This is achieved by:
 * 1. First serializing with marker objects
 * 2. Then post-processing to convert markers to raw numbers
 *
 * Note: This format is for output only (like SSE streams) and cannot be
 * parsed back with standard JSON.parse. Use serializeBigInt/deserializeBigInt
 * for round-trip serialization.
 *
 * @param obj - Object to serialize
 * @returns JSON string with BigInt as raw numbers
 *
 * @example
 * serializeBigIntAsNumber({ offset: 123n })
 * // '{"offset":123}'
 */
export declare function serializeBigIntAsNumber(obj: unknown): string;
//# sourceMappingURL=bigint-serialization.d.ts.map