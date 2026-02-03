/**
 * Branded types for type-safe offsets, timestamps, topics, and partitions
 */
import { ValidationError } from '../errors.js';
// ============================================================================
// Conversion Functions
// ============================================================================
/**
 * Convert a value to a branded Offset type.
 *
 * Accepts bigint, number, or string and returns a branded Offset.
 * Throws an error if the value is negative.
 *
 * @param value - The value to convert (bigint, number, or string)
 * @returns A branded Offset value
 * @throws Error if the value is negative
 *
 * @example
 * ```typescript
 * const offset1 = toOffset(100n)     // from bigint
 * const offset2 = toOffset(100)      // from number
 * const offset3 = toOffset('100')    // from string
 * ```
 */
export function toOffset(value) {
    if (typeof value === 'number') {
        if (!Number.isFinite(value)) {
            throw new ValidationError('Offset must be a finite number');
        }
        if (!Number.isInteger(value)) {
            throw new ValidationError('Offset must be an integer');
        }
    }
    let offset;
    try {
        offset = typeof value === 'bigint' ? value : BigInt(value);
    }
    catch {
        throw new ValidationError(`Invalid offset value: cannot convert "${value}" to bigint`);
    }
    if (offset < 0n) {
        throw new ValidationError('Offset cannot be negative');
    }
    return offset;
}
/**
 * Convert a value to a branded TimestampNs type.
 *
 * Accepts bigint, number, or string and returns a branded TimestampNs.
 * Throws an error if the value is negative.
 *
 * @param value - The value to convert (bigint, number, or string)
 * @returns A branded TimestampNs value
 * @throws Error if the value is negative
 *
 * @example
 * ```typescript
 * const ts1 = toTimestampNs(1704067200000000000n)  // from bigint
 * const ts2 = toTimestampNs(1704067200000)         // from number (ms)
 * const ts3 = toTimestampNs('1704067200000000000') // from string
 * ```
 */
export function toTimestampNs(value) {
    if (typeof value === 'number') {
        if (!Number.isFinite(value)) {
            throw new ValidationError('Timestamp must be a finite number');
        }
        if (!Number.isInteger(value)) {
            throw new ValidationError('Timestamp must be an integer');
        }
    }
    let timestamp;
    try {
        timestamp = typeof value === 'bigint' ? value : BigInt(value);
    }
    catch {
        throw new ValidationError(`Invalid timestamp value: cannot convert "${value}" to bigint`);
    }
    if (timestamp < 0n) {
        throw new ValidationError('Timestamp cannot be negative');
    }
    return timestamp;
}
/**
 * Valid topic name pattern (matches validation.ts).
 * Alphanumeric start, followed by alphanumeric, dots, hyphens, or underscores.
 * 1-255 characters total.
 * @internal
 */
const TOPIC_NAME_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,254}$/;
/**
 * Disallowed patterns in topic names (path traversal attempts).
 * @internal
 */
const TOPIC_DISALLOWED = ['..', '//', '\\'];
/**
 * Convert a string to a branded TopicName type.
 *
 * Validates the topic name against Kafka-style naming conventions:
 * - Must start with alphanumeric character
 * - Can contain alphanumeric, dots, hyphens, or underscores
 * - 1-255 characters
 * - No path traversal sequences (`..`, `//`, `\\`)
 *
 * @param name - The topic name string to validate and brand
 * @returns A branded TopicName value
 * @throws ValidationError if the topic name is invalid
 *
 * @example
 * ```typescript
 * const topic = toTopicName('user-events')
 * const dotted = toTopicName('analytics.clicks')
 *
 * // Throws ValidationError:
 * // toTopicName('')           // empty
 * // toTopicName('../secret')  // path traversal
 * // toTopicName('-invalid')   // starts with hyphen
 * ```
 */
export function toTopicName(name) {
    if (!name || typeof name !== 'string') {
        throw new ValidationError('Topic name is required and must be a non-empty string');
    }
    for (const pattern of TOPIC_DISALLOWED) {
        if (name.includes(pattern)) {
            throw new ValidationError(`Topic name contains invalid pattern: "${pattern}"`);
        }
    }
    if (!TOPIC_NAME_PATTERN.test(name)) {
        throw new ValidationError(`Invalid topic name "${name}". Topic names must be 1-255 characters, ` +
            'start with alphanumeric, and contain only alphanumeric, dots, hyphens, or underscores.');
    }
    return name;
}
/**
 * Convert a number to a branded PartitionId type.
 *
 * Validates that the value is a non-negative integer.
 *
 * @param id - The partition ID number to validate and brand
 * @returns A branded PartitionId value
 * @throws ValidationError if the partition ID is invalid
 *
 * @example
 * ```typescript
 * const p0 = toPartitionId(0)
 * const p3 = toPartitionId(3)
 *
 * // Throws ValidationError:
 * // toPartitionId(-1)    // negative
 * // toPartitionId(1.5)   // not integer
 * // toPartitionId(NaN)   // not a number
 * ```
 */
export function toPartitionId(id) {
    if (!Number.isInteger(id) || id < 0) {
        throw new ValidationError('Invalid partition ID: must be a non-negative integer');
    }
    return id;
}
// ============================================================================
// Type Guard Functions
// ============================================================================
/**
 * Check if a value is a valid Offset (non-negative bigint).
 *
 * Note: At runtime, this only checks if the value is a non-negative bigint.
 * The brand exists only at compile time for type safety.
 *
 * @param value - The value to check
 * @returns true if the value is a valid offset
 */
export function isOffset(value) {
    return typeof value === 'bigint' && value >= 0n;
}
/**
 * Check if a value is a valid TimestampNs (non-negative bigint).
 *
 * Note: At runtime, this only checks if the value is a non-negative bigint.
 * The brand exists only at compile time for type safety.
 *
 * @param value - The value to check
 * @returns true if the value is a valid timestamp
 */
export function isTimestampNs(value) {
    return typeof value === 'bigint' && value >= 0n;
}
/**
 * Check if a value is a valid TopicName (non-empty string matching topic name rules).
 *
 * Note: At runtime, this performs a full validation check including the
 * naming pattern and disallowed sequences.
 *
 * @param value - The value to check
 * @returns true if the value is a valid topic name
 *
 * @example
 * ```typescript
 * isTopicName('user-events')  // true
 * isTopicName('analytics.v2') // true
 * isTopicName('')             // false
 * isTopicName(42)             // false
 * isTopicName('../secret')    // false
 * ```
 */
export function isTopicName(value) {
    if (typeof value !== 'string' || value.length === 0) {
        return false;
    }
    for (const pattern of TOPIC_DISALLOWED) {
        if (value.includes(pattern)) {
            return false;
        }
    }
    return TOPIC_NAME_PATTERN.test(value);
}
/**
 * Check if a value is a valid PartitionId (non-negative integer).
 *
 * Note: At runtime, this checks if the value is a non-negative integer.
 * The brand exists only at compile time for type safety.
 *
 * @param value - The value to check
 * @returns true if the value is a valid partition ID
 *
 * @example
 * ```typescript
 * isPartitionId(0)     // true
 * isPartitionId(5)     // true
 * isPartitionId(-1)    // false
 * isPartitionId(1.5)   // false
 * isPartitionId('0')   // false
 * ```
 */
export function isPartitionId(value) {
    return typeof value === 'number' && Number.isInteger(value) && value >= 0;
}
// ============================================================================
// Timestamp Conversion Utilities
// ============================================================================
/**
 * Convert a TimestampNs to a JavaScript Date.
 *
 * Note: JavaScript Date has millisecond precision, so nanosecond
 * precision will be lost in the conversion.
 *
 * @param ts - The nanosecond timestamp
 * @returns A JavaScript Date object
 *
 * @example
 * ```typescript
 * const ts = toTimestampNs(1704067200000000000n) // Jan 1, 2024 00:00:00 UTC
 * const date = timestampNsToDate(ts)
 * console.log(date.toISOString()) // '2024-01-01T00:00:00.000Z'
 * ```
 */
export function timestampNsToDate(ts) {
    const ms = Number(ts / 1000000n);
    return new Date(ms);
}
/**
 * Convert a JavaScript Date to a TimestampNs.
 *
 * @param date - The Date to convert
 * @returns A branded TimestampNs value
 *
 * @example
 * ```typescript
 * const date = new Date('2024-01-01T00:00:00.000Z')
 * const ts = dateToTimestampNs(date)
 * // ts === 1704067200000000000n
 * ```
 */
export function dateToTimestampNs(date) {
    return toTimestampNs(BigInt(date.getTime()) * 1000000n);
}
/**
 * Convert a TimestampNs to milliseconds (bigint).
 *
 * Truncates nanoseconds to milliseconds.
 *
 * @param ts - The nanosecond timestamp
 * @returns The timestamp in milliseconds as bigint
 *
 * @example
 * ```typescript
 * const ts = toTimestampNs(1704067200123456789n)
 * const ms = timestampNsToMs(ts)
 * // ms === 1704067200123n
 * ```
 */
export function timestampNsToMs(ts) {
    return ts / 1000000n;
}
/**
 * Convert milliseconds (bigint) to a TimestampNs.
 *
 * @param ms - The milliseconds value as bigint
 * @returns A branded TimestampNs value
 *
 * @example
 * ```typescript
 * const ms = 1704067200123n
 * const ts = msToTimestampNs(ms)
 * // ts === 1704067200123000000n
 * ```
 */
export function msToTimestampNs(ms) {
    return toTimestampNs(ms * 1000000n);
}
//# sourceMappingURL=branded-types.js.map