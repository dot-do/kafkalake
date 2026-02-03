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
export function offsetToString(offset: bigint): string {
  return offset.toString()
}

/**
 * Convert a string offset to bigint
 *
 * @param offset - The string offset
 * @returns BigInt representation of the offset
 */
export function stringToOffset(offset: string): bigint {
  return BigInt(offset)
}

/**
 * Convert a map of partition offsets to a JSON-serializable format
 *
 * @param offsets - Map of partition -> offset (bigint)
 * @returns Record of partition -> offset (string)
 */
export function partitionOffsetsToJson(
  offsets: Map<number, bigint>
): Record<number, string> {
  const result: Record<number, string> = {}
  offsets.forEach((offset, partition) => {
    result[partition] = offsetToString(offset)
  })
  return result
}

/**
 * Convert JSON partition offsets to a Map with bigint values
 *
 * @param json - Record of partition -> offset (string)
 * @returns Map of partition -> offset (bigint)
 */
export function jsonToPartitionOffsets(
  json: Record<number | string, string>
): Map<number, bigint> {
  const result = new Map<number, bigint>()
  for (const [partition, offset] of Object.entries(json)) {
    result.set(parseInt(partition), stringToOffset(offset))
  }
  return result
}

/**
 * Convert topic offsets (topic -> partition -> offset) to JSON format
 *
 * @param offsets - Map of topic -> Map<partition, offset>
 * @returns Record of topic -> partition -> offset (string)
 */
export function topicOffsetsToJson(
  offsets: Map<string, Map<number, bigint>>
): Record<string, Record<number, string>> {
  const result: Record<string, Record<number, string>> = {}
  offsets.forEach((partitions, topic) => {
    result[topic] = partitionOffsetsToJson(partitions)
  })
  return result
}

/**
 * Convert JSON topic offsets to Maps with bigint values
 *
 * @param json - Record of topic -> partition -> offset (string)
 * @returns Map of topic -> Map<partition, offset>
 */
export function jsonToTopicOffsets(
  json: Record<string, Record<number | string, string>>
): Map<string, Map<number, bigint>> {
  const result = new Map<string, Map<number, bigint>>()
  for (const [topic, partitions] of Object.entries(json)) {
    result.set(topic, jsonToPartitionOffsets(partitions))
  }
  return result
}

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
export function bigintReplacer(_key: string, value: unknown): unknown {
  if (typeof value === 'bigint') {
    return value.toString() + 'n'
  }
  return value
}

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
export function bigintReviver(_key: string, value: unknown): unknown {
  if (typeof value === 'string' && /^-?\d+n$/.test(value)) {
    return BigInt(value.slice(0, -1))
  }
  return value
}

/**
 * Serialize an object with bigint values to JSON string
 *
 * @param obj - Object potentially containing bigint values
 * @param pretty - Whether to format with indentation
 * @returns JSON string with bigints represented as "123n"
 */
export function serializeWithBigint(obj: unknown, pretty = false): string {
  return JSON.stringify(obj, bigintReplacer, pretty ? 2 : undefined)
}

/**
 * Parse a JSON string that may contain bigint values (as "123n" strings)
 *
 * @param json - JSON string to parse
 * @returns Parsed object with bigint values restored
 */
export function parseWithBigint<T>(json: string): T {
  return JSON.parse(json, bigintReviver) as T
}

/**
 * Safely convert an offset that might be number or bigint to bigint
 *
 * @param offset - The offset value (number, bigint, or string)
 * @returns BigInt representation
 */
export function toBigIntOffset(offset: number | bigint | string): bigint {
  if (typeof offset === 'bigint') {
    return offset
  }
  return BigInt(offset)
}

/**
 * Compare two offsets (handles mixed number/bigint types)
 *
 * @param a - First offset
 * @param b - Second offset
 * @returns -1 if a < b, 0 if a == b, 1 if a > b
 */
export function compareOffsets(
  a: number | bigint,
  b: number | bigint
): -1 | 0 | 1 {
  const aBig = toBigIntOffset(a)
  const bBig = toBigIntOffset(b)
  if (aBig < bBig) return -1
  if (aBig > bBig) return 1
  return 0
}
