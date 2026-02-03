/**
 * Core message types for KafkaLake
 */
import type { Offset, TimestampNs, PartitionId } from './branded-types.js';
/**
 * KafkaLake message shape - every message has these fields.
 *
 * The generic parameter `T` represents the type of the message payload (`_value`).
 * All messages include system metadata fields prefixed with underscore.
 *
 * @typeParam T - The type of the message payload. Defaults to `unknown`.
 *
 * @example Basic usage with typed payload
 * ```typescript
 * // Define your event type
 * interface ClickEvent {
 *   userId: string
 *   action: 'click' | 'scroll' | 'hover'
 *   elementId: string
 *   timestamp: number
 * }
 *
 * // Messages from find() or consume() will be typed
 * const message: KafkaLakeMessage<ClickEvent> = {
 *   _offset: 42n,
 *   _ts: 1704067200000000000n, // nanoseconds
 *   _partition: 0,
 *   _key: 'user-123',
 *   _value: {
 *     userId: 'user-123',
 *     action: 'click',
 *     elementId: 'submit-btn',
 *     timestamp: 1704067200000
 *   }
 * }
 * ```
 *
 * @example Accessing message fields
 * ```typescript
 * // When consuming messages
 * for await (const msg of topic.consume()) {
 *   console.log(`Offset: ${msg._offset}`)
 *   console.log(`Partition: ${msg._partition}`)
 *   console.log(`Timestamp: ${msg._ts}`)
 *   console.log(`Value: ${JSON.stringify(msg._value)}`)
 * }
 * ```
 *
 * @example Using headers for metadata
 * ```typescript
 * const message: KafkaLakeMessage<string> = {
 *   _offset: 1n,
 *   _ts: 1704067200000000000n,
 *   _partition: 0,
 *   _headers: {
 *     'content-type': 'application/json',
 *     'correlation-id': 'abc-123'
 *   },
 *   _value: 'Hello, World!'
 * }
 * ```
 */
export interface KafkaLakeMessage<T = unknown> {
    /** Auto-increment offset within partition */
    _offset: Offset;
    /** Nanosecond timestamp */
    _ts: TimestampNs;
    /** Partition ID */
    _partition: PartitionId;
    /** Optional message key for partitioning */
    _key?: string | number | Uint8Array;
    /** Optional message headers */
    _headers?: Record<string, string>;
    /** Message payload */
    _value: T;
}
/**
 * Raw message before offset/timestamp assignment
 */
export interface ProduceMessage<T = unknown> {
    /** Optional key for partition routing */
    key?: string | number | Uint8Array;
    /** Message payload */
    value: T;
    /** Optional headers */
    headers?: Record<string, string>;
}
/**
 * CDC (Change Data Capture) operation types for Delta Lake compatibility.
 *
 * These operation types align with Delta Lake CDC format:
 * - `insert`: A new record was inserted
 * - `update`: An existing record was modified
 * - `delete`: A record was deleted (tombstone)
 *
 * @example Using CDC operations
 * ```typescript
 * const insertEvent: CDCOperation = 'insert'
 * const updateEvent: CDCOperation = 'update'
 * const deleteEvent: CDCOperation = 'delete'
 * ```
 */
export type CDCOperation = 'insert' | 'update' | 'delete';
/**
 * CDC (Change Data Capture) event fields for Delta Lake compatibility.
 *
 * Include these fields in your message payload to enable CDC tracking.
 * The fields are stored in the message value (`_value`) and can be
 * used for filtering and aggregation.
 *
 * **Note**: `_seq` values of type bigint are serialized as strings when stored in JSON.
 * Use string comparison or convert to BigInt/number when comparing.
 *
 * @typeParam T - The base data type for the event payload
 *
 * @example Basic CDC event
 * ```typescript
 * interface UserEvent extends CDCEvent<{ userId: string; name: string }> {}
 *
 * await kafka.produce('users-cdc', {
 *   userId: 'user-123',
 *   name: 'John Doe',
 *   _op: 'insert',
 *   _seq: 0,
 * })
 * ```
 *
 * @example Tracking changes in a transaction
 * ```typescript
 * // All changes in a transaction share the same _id and incrementing _seq
 * await kafka.produce('orders-cdc', { orderId: 'ord-1', status: 'pending', _op: 'insert', _seq: 0 })
 * await kafka.produce('orders-cdc', { orderId: 'ord-1', status: 'processing', _op: 'update', _seq: 1 })
 * await kafka.produce('orders-cdc', { orderId: 'ord-1', status: 'completed', _op: 'update', _seq: 2 })
 * ```
 *
 * @example Filtering by operation type
 * ```typescript
 * // Get all delete operations (tombstones)
 * const deletes = kafka.find('users-cdc', { _op: 'delete' })
 *
 * // Get all non-delete operations
 * const active = kafka.find('users-cdc', { _op: { $ne: 'delete' } })
 *
 * // Get inserts and updates only
 * const writes = kafka.find('users-cdc', { _op: { $in: ['insert', 'update'] } })
 * ```
 *
 * @example Aggregating by operation type
 * ```typescript
 * const results = await kafka.aggregate('users-cdc', [
 *   { $group: { _id: '$_op', count: { $count: {} } } },
 *   { $sort: { count: -1 } }
 * ])
 * // [{ _id: 'insert', count: 100 }, { _id: 'update', count: 50 }, ...]
 * ```
 */
export interface CDCEvent<T = unknown> extends Record<string, unknown> {
    /**
     * CDC operation type: 'insert', 'update', or 'delete'
     *
     * - `insert`: A new record was created
     * - `update`: An existing record was modified
     * - `delete`: A record was removed (tombstone message)
     */
    _op?: CDCOperation;
    /**
     * Sequence number within a transaction or batch.
     *
     * Used to maintain ordering of changes within a single transaction.
     * Can be a number or bigint; bigint values are serialized as strings
     * when stored in JSON format.
     *
     * @example
     * ```typescript
     * // Changes within a transaction
     * { _op: 'insert', _seq: 0 }
     * { _op: 'update', _seq: 1 }
     * { _op: 'delete', _seq: 2 }
     * ```
     */
    _seq?: number | bigint | string;
}
//# sourceMappingURL=message-types.d.ts.map