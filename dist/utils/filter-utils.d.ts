/**
 * Shared filter matching utilities for KafkaLake
 *
 * These functions implement MongoDB-style query filter matching used across:
 * - local/index.ts - for in-memory filtering
 * - webhook/index.ts - for message filtering before delivery
 * - partition/index.ts - for real-time message filtering
 *
 * Supports all comparison operators:
 * - $eq, $ne: Equality comparisons
 * - $gt, $gte, $lt, $lte: Numeric/bigint comparisons
 * - $in, $nin: Array membership tests
 * - $exists: Field existence check
 * - $regex: Regular expression matching
 */
import type { KafkaLakeMessage, QueryFilter } from '../types.js';
/**
 * Check if a value matches a MongoDB-style filter
 *
 * Filters on the value object's fields. Returns false for non-object values.
 *
 * Note: Only true system fields (_offset, _ts, _partition, _key) are skipped.
 * CDC fields like _op and _seq are value fields and should be matched.
 *
 * @param value - The value to check (typically a message _value)
 * @param filter - MongoDB-style filter to apply
 * @returns True if the value matches all filter conditions
 *
 * @example
 * ```typescript
 * matchesValueFilter({ action: 'click', count: 5 }, { action: 'click' }) // true
 * matchesValueFilter({ count: 10 }, { count: { $gt: 5 } }) // true
 * matchesValueFilter({ status: 'active' }, { status: { $in: ['active', 'pending'] } }) // true
 * matchesValueFilter({ _op: 'insert' }, { _op: 'insert' }) // true (CDC field)
 * ```
 */
export declare function matchesValueFilter(value: unknown, filter: QueryFilter): boolean;
/**
 * Check if a message matches a MongoDB-style filter
 *
 * Supports filtering on both:
 * - System fields: _offset, _ts, _partition, _key
 * - Value fields: any field in message._value
 *
 * @param message - KafkaLake message to check
 * @param filter - Optional MongoDB-style filter (returns true if undefined)
 * @returns True if the message matches all filter conditions
 *
 * @example
 * ```typescript
 * matchesMessageFilter(message, { _offset: { $gte: 100n } }) // true if offset >= 100
 * matchesMessageFilter(message, { _partition: 0, action: 'click' }) // filter on both
 * matchesMessageFilter(message, undefined) // always true
 * ```
 */
export declare function matchesMessageFilter<T>(message: KafkaLakeMessage<T>, filter?: QueryFilter): boolean;
//# sourceMappingURL=filter-utils.d.ts.map