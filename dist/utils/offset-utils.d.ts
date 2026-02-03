/**
 * Offset Utilities - Helpers for bigint offset serialization
 *
 * Handles conversion between bigint offsets and string representations
 * for storage in JSON, durable objects, and parquet metadata.
 */
/**
 * Convert a bigint offset to a string for storage
 *
 * @param offset - The bigint offset
 * @returns String representation of the offset
 */
export declare function offsetToString(offset: bigint): string;
/**
 * Convert a string offset to bigint
 *
 * @param offset - The string offset
 * @returns BigInt representation of the offset
 */
export declare function stringToOffset(offset: string): bigint;
/**
 * Convert a map of partition offsets to a JSON-serializable format
 *
 * @param offsets - Map of partition -> offset (bigint)
 * @returns Record of partition -> offset (string)
 */
export declare function partitionOffsetsToJson(offsets: Map<number, bigint>): Record<number, string>;
/**
 * Convert JSON partition offsets to a Map with bigint values
 *
 * @param json - Record of partition -> offset (string)
 * @returns Map of partition -> offset (bigint)
 */
export declare function jsonToPartitionOffsets(json: Record<number | string, string>): Map<number, bigint>;
/**
 * Convert topic offsets (topic -> partition -> offset) to JSON format
 *
 * @param offsets - Map of topic -> Map<partition, offset>
 * @returns Record of topic -> partition -> offset (string)
 */
export declare function topicOffsetsToJson(offsets: Map<string, Map<number, bigint>>): Record<string, Record<number, string>>;
/**
 * Convert JSON topic offsets to Maps with bigint values
 *
 * @param json - Record of topic -> partition -> offset (string)
 * @returns Map of topic -> Map<partition, offset>
 */
export declare function jsonToTopicOffsets(json: Record<string, Record<number | string, string>>): Map<string, Map<number, bigint>>;
/**
 * JSON replacer function for bigint serialization
 *
 * Converts bigint values to strings with 'n' suffix for safe JSON serialization.
 * Used with JSON.stringify().
 *
 * @example
 * JSON.stringify({ offset: 123n }, bigintReplacer)
 * // '{"offset":"123n"}'
 */
export declare function bigintReplacer(_key: string, value: unknown): unknown;
/**
 * JSON reviver function for bigint deserialization
 *
 * Converts strings with 'n' suffix back to bigint values.
 * Used with JSON.parse().
 *
 * @example
 * JSON.parse('{"offset":"123n"}', bigintReviver)
 * // { offset: 123n }
 */
export declare function bigintReviver(_key: string, value: unknown): unknown;
/**
 * Serialize an object with bigint values to JSON string
 *
 * @param obj - Object potentially containing bigint values
 * @param pretty - Whether to format with indentation
 * @returns JSON string with bigints represented as "123n"
 */
export declare function serializeWithBigint(obj: unknown, pretty?: boolean): string;
/**
 * Parse a JSON string that may contain bigint values (as "123n" strings)
 *
 * @param json - JSON string to parse
 * @returns Parsed object with bigint values restored
 */
export declare function parseWithBigint<T>(json: string): T;
/**
 * Safely convert an offset that might be number or bigint to bigint
 *
 * @param offset - The offset value (number, bigint, or string)
 * @returns BigInt representation
 */
export declare function toBigIntOffset(offset: number | bigint | string): bigint;
/**
 * Compare two offsets (handles mixed number/bigint types)
 *
 * @param a - First offset
 * @param b - Second offset
 * @returns -1 if a < b, 0 if a == b, 1 if a > b
 */
export declare function compareOffsets(a: number | bigint, b: number | bigint): -1 | 0 | 1;
//# sourceMappingURL=offset-utils.d.ts.map