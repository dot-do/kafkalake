/**
 * BigInt-aware JSON parsing utilities for KafkaLake tests.
 *
 * KafkaLake API serializes BigInt values as raw numbers for JSON interoperability.
 * These utilities convert known BigInt fields back to BigInt when parsing responses.
 *
 * This file has no Node.js dependencies and can be used in Cloudflare Workers tests.
 */

/**
 * Known BigInt field names in KafkaLake API responses.
 *
 * These fields are serialized as numbers in JSON but should be BigInt
 * in JavaScript. The API uses raw numeric serialization for interoperability.
 */
const BIGINT_FIELDS = new Set([
  'offsets',           // produce response
  '_offset',           // message offset
  '_ts',               // message timestamp (nanoseconds)
  'highWatermark',     // partition metadata
  'lowWatermark',      // partition metadata
  'startOffset',       // range queries
  'endOffset',         // range queries
  'offset',            // consumer offset
  'committedOffset',   // consumer group
  'lastOffset',        // various
])

/**
 * Recursively converts known BigInt fields from number to BigInt.
 *
 * @param obj - Object to transform
 * @returns Object with BigInt fields converted
 */
function convertBigIntFields(obj: unknown): unknown {
  if (obj === null || obj === undefined) {
    return obj
  }

  if (Array.isArray(obj)) {
    return obj.map(item => convertBigIntFields(item))
  }

  if (typeof obj === 'object') {
    const result: Record<string, unknown> = {}
    for (const [key, value] of Object.entries(obj)) {
      if (BIGINT_FIELDS.has(key)) {
        if (Array.isArray(value)) {
          result[key] = value.map(v => typeof v === 'number' ? BigInt(v) : v)
        } else if (typeof value === 'number') {
          result[key] = BigInt(value)
        } else {
          result[key] = value
        }
      } else {
        result[key] = convertBigIntFields(value)
      }
    }
    return result
  }

  return obj
}

/**
 * Parse a Response as JSON with BigInt field conversion.
 *
 * KafkaLake API serializes BigInt values as raw numbers for JSON interoperability.
 * This function parses the JSON and converts known BigInt fields back to BigInt.
 *
 * @param response - Response to parse
 * @returns Parsed object with BigInt fields converted
 *
 * @example
 * ```typescript
 * const response = await stub.fetch('/produce', { ... })
 * const result = await parseJsonWithBigInt<{ offsets: bigint[] }>(response)
 * expect(result.offsets[0]).toBe(0n) // BigInt, not number
 * ```
 */
export async function parseJsonWithBigInt<T>(response: Response): Promise<T> {
  const json = await response.json()
  return convertBigIntFields(json) as T
}

/**
 * Parse a JSON string with BigInt field conversion.
 *
 * @param jsonString - JSON string to parse
 * @returns Parsed object with BigInt fields converted
 */
export function parseJsonStringWithBigInt<T>(jsonString: string): T {
  const json = JSON.parse(jsonString)
  return convertBigIntFields(json) as T
}
