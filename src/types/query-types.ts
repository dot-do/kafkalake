/**
 * Query and aggregation types for KafkaLake
 */

/**
 * Comparison operators for a specific type.
 * Provides type-safe operators based on the field type.
 *
 * This type uses conditional types to ensure that:
 * - `$gt`, `$gte`, `$lt`, `$lte` only work on `number`, `bigint`, or `Date` types
 * - `$regex` only works on `string` types
 * - `$eq`, `$ne`, `$in`, `$nin`, `$exists` work on all types
 *
 * @typeParam T - The type of the field being filtered.
 *
 * @example Numeric comparison operators
 * ```typescript
 * // For number fields, range operators are available
 * interface Product { price: number; stock: number }
 *
 * const priceFilter: ComparisonOps<number> = {
 *   $gte: 10,    // price >= 10
 *   $lt: 100     // price < 100
 * }
 *
 * // TypeScript error: $gt not valid for strings
 * // const badFilter: ComparisonOps<string> = { $gt: 'abc' }
 * ```
 *
 * @example BigInt comparison for offsets
 * ```typescript
 * // For bigint fields like _offset and _ts
 * const offsetFilter: ComparisonOps<bigint> = {
 *   $gte: 1000n,          // offset >= 1000
 *   $lt: 2000n            // offset < 2000
 * }
 *
 * // Timestamp range (nanoseconds)
 * const timeFilter: ComparisonOps<bigint> = {
 *   $gte: 1704067200000000000n,  // after Jan 1, 2024
 *   $lte: 1704153600000000000n   // before Jan 2, 2024
 * }
 * ```
 *
 * @example String comparison with $regex
 * ```typescript
 * // $regex is only available for string fields
 * const emailFilter: ComparisonOps<string> = {
 *   $regex: /@company\\.com$/   // emails ending with @company.com
 * }
 *
 * const pathFilter: ComparisonOps<string> = {
 *   $regex: /^\/api\/v[0-9]+/   // paths starting with /api/v{number}
 * }
 *
 * // TypeScript error: $regex not valid for numbers
 * // const badFilter: ComparisonOps<number> = { $regex: /test/ }
 * ```
 *
 * @example Equality and membership operators
 * ```typescript
 * // $eq and $ne work on all types
 * const exactMatch: ComparisonOps<string> = {
 *   $eq: 'active'
 * }
 *
 * // $in and $nin for checking membership
 * const statusFilter: ComparisonOps<string> = {
 *   $in: ['pending', 'processing', 'completed']
 * }
 *
 * const excludeFilter: ComparisonOps<number> = {
 *   $nin: [0, -1]  // exclude 0 and -1
 * }
 * ```
 *
 * @example Existence check
 * ```typescript
 * // Check if optional field exists
 * const hasEmail: ComparisonOps<string | undefined> = {
 *   $exists: true
 * }
 * ```
 *
 * @example Date comparisons
 * ```typescript
 * // Date fields support range operators
 * const dateFilter: ComparisonOps<Date> = {
 *   $gte: new Date('2024-01-01'),
 *   $lt: new Date('2024-02-01')
 * }
 * ```
 */
export type ComparisonOps<T> = {
  /** Equality comparison */
  $eq?: T
  /** Not equal comparison */
  $ne?: T
  /** Greater than - only valid for numeric and date types */
  $gt?: T extends number | bigint | Date ? T : never
  /** Greater than or equal - only valid for numeric and date types */
  $gte?: T extends number | bigint | Date ? T : never
  /** Less than - only valid for numeric and date types */
  $lt?: T extends number | bigint | Date ? T : never
  /** Less than or equal - only valid for numeric and date types */
  $lte?: T extends number | bigint | Date ? T : never
  /** Value is in array */
  $in?: T[]
  /** Value is not in array */
  $nin?: T[]
  /** Field exists or not */
  $exists?: boolean
  /** Regex match - only valid for string types */
  $regex?: T extends string ? string | RegExp : never
}

/**
 * Filter value can be either a direct value or comparison operators.
 *
 * @typeParam T - The type of the field being filtered.
 *
 * @example Direct value vs operators
 * ```typescript
 * // Direct value (implicit $eq)
 * const direct: FilterValue<string> = 'active'
 *
 * // Using comparison operators
 * const operators: FilterValue<number> = { $gte: 10, $lt: 100 }
 * ```
 */
export type FilterValue<T> = T | ComparisonOps<T>

/**
 * System metadata fields available on all KafkaLake messages.
 *
 * These fields can be used in any QueryFilter regardless of the message type.
 * They correspond to the system columns in the underlying Parquet storage.
 */
export type SystemFields = {
  /** Filter by message offset (auto-incrementing per partition) */
  _offset?: bigint | ComparisonOps<bigint>
  /** Filter by nanosecond timestamp */
  _ts?: bigint | ComparisonOps<bigint>
  /** Filter by partition ID */
  _partition?: number | ComparisonOps<number>
  /** Filter by message key */
  _key?: string | number | Uint8Array | ComparisonOps<string | number | Uint8Array>
}

/**
 * Logical operators for combining query filters.
 *
 * Supports MongoDB-style logical composition of filters.
 *
 * @typeParam T - The message value type being filtered.
 *
 * @example Combining filters with $or
 * ```typescript
 * const filter: QueryFilter<Event> = {
 *   $or: [
 *     { action: 'click' },
 *     { action: 'scroll' }
 *   ]
 * }
 * ```
 *
 * @example Negating a filter with $not
 * ```typescript
 * const filter: QueryFilter<Event> = {
 *   $not: { status: 'deleted' }
 * }
 * ```
 */
export type LogicalOps<T> = {
  /** Match all of the given filters (logical AND) */
  $and?: QueryFilter<T>[]
  /** Match any of the given filters (logical OR) */
  $or?: QueryFilter<T>[]
  /** Negate a filter (logical NOT) */
  $not?: QueryFilter<T>
}

/**
 * MongoDB-style query filter for find() operations.
 *
 * Generic type `T` represents the message value type being filtered.
 * When `T` is provided, filter keys and values are type-checked against `T`.
 *
 * **Important:** The default type parameter `Record<string, unknown>` allows any
 * string keys with `unknown` values, which provides no compile-time validation
 * of field names or value types. For type-safe filters, always provide an explicit
 * type parameter matching your message schema:
 *
 * ```typescript
 * // Prefer this (type-safe):
 * const filter: QueryFilter<MyEvent> = { action: 'click' }
 *
 * // Over this (unchecked):
 * const filter: QueryFilter = { action: 'click' }
 * ```
 *
 * The filter supports:
 * - Direct value matching (implicit `$eq`)
 * - Comparison operators via {@link ComparisonOps}
 * - System metadata fields (`_offset`, `_ts`, `_partition`, `_key`) via {@link SystemFields}
 * - Logical operators (`$and`, `$or`, `$not`) via {@link LogicalOps}
 *
 * @typeParam T - The type of the message value. Defaults to `Record<string, unknown>`,
 * which is permissive and allows any field names. Provide an explicit type for
 * compile-time validation of filter keys and value types.
 *
 * @example Type-safe field access
 * ```typescript
 * interface UserEvent {
 *   userId: string
 *   action: 'login' | 'logout' | 'signup'
 *   duration: number
 *   metadata?: { browser: string }
 * }
 *
 * // TypeScript validates field names and value types
 * const filter: QueryFilter<UserEvent> = {
 *   userId: 'user-123',              // direct match
 *   action: { $in: ['login', 'logout'] },
 *   duration: { $gte: 1000 }         // only accepts numbers
 * }
 *
 * // TypeScript error: 'invalidField' doesn't exist on UserEvent
 * // const bad: QueryFilter<UserEvent> = { invalidField: 'x' }
 * ```
 *
 * @example System field filters (_offset, _ts)
 * ```typescript
 * interface Event { type: string }
 *
 * // Filter by offset range
 * const offsetFilter: QueryFilter<Event> = {
 *   _offset: { $gte: 1000n, $lt: 2000n }
 * }
 *
 * // Filter by timestamp (nanoseconds since epoch)
 * const timeFilter: QueryFilter<Event> = {
 *   _ts: { $gte: 1704067200000000000n }  // After Jan 1, 2024
 * }
 *
 * // Filter by partition
 * const partitionFilter: QueryFilter<Event> = {
 *   _partition: { $in: [0, 1, 2] }
 * }
 *
 * // Filter by message key
 * const keyFilter: QueryFilter<Event> = {
 *   _key: 'user-123'
 * }
 * ```
 *
 * @example Mixed filters (value fields + system fields)
 * ```typescript
 * interface OrderEvent {
 *   orderId: string
 *   status: 'pending' | 'shipped' | 'delivered'
 *   total: number
 * }
 *
 * // Combine value and system field filters
 * const filter: QueryFilter<OrderEvent> = {
 *   status: 'shipped',
 *   total: { $gte: 100 },
 *   _partition: 0,
 *   _offset: { $gte: 5000n }
 * }
 * ```
 *
 * @example Flexible filter (untyped)
 * ```typescript
 * // When T is Record<string, unknown> (default), any keys are allowed
 * const flexibleFilter: QueryFilter = {
 *   anyField: 'value',
 *   someNumber: { $gt: 10 },
 *   _offset: { $gte: 0n }
 * }
 * ```
 *
 * @example Logical operators
 * ```typescript
 * interface Event { action: string; count: number }
 *
 * // $or: match either condition
 * const orFilter: QueryFilter<Event> = {
 *   $or: [
 *     { action: 'click' },
 *     { count: { $gte: 100 } }
 *   ]
 * }
 *
 * // $and: match all conditions (explicit, equivalent to top-level)
 * const andFilter: QueryFilter<Event> = {
 *   $and: [
 *     { action: 'click' },
 *     { count: { $gte: 5 } }
 *   ]
 * }
 *
 * // $not: negate a condition
 * const notFilter: QueryFilter<Event> = {
 *   $not: { action: 'scroll' }
 * }
 * ```
 *
 * @example Using with find()
 * ```typescript
 * interface ClickEvent { elementId: string; count: number }
 *
 * // find() uses QueryFilter for filtering
 * const results = kafka.topic<ClickEvent>('clicks')
 *   .find({
 *     elementId: { $regex: /^btn-/ },
 *     count: { $gte: 5 }
 *   })
 *
 * for await (const msg of results) {
 *   console.log(msg._value.elementId, msg._value.count)
 * }
 * ```
 */
export type QueryFilter<T = Record<string, unknown>> =
  SystemFields & LogicalOps<T> & {
    [K in keyof T]?: T[K] | ComparisonOps<T[K]>
  }

/**
 * A stricter variant of {@link QueryFilter} that requires an explicit message type.
 *
 * Unlike `QueryFilter`, which defaults to `Record<string, unknown>` and allows
 * any field names, `StrictQueryFilter` has no default type parameter and forces
 * callers to specify their message schema. This provides full compile-time
 * validation of filter keys and value types.
 *
 * Use this type in application code where you know the message shape and want
 * maximum type safety. Use {@link QueryFilter} (with its permissive default)
 * in library/infrastructure code that must handle arbitrary message types.
 *
 * @typeParam T - The message value type. Must be provided explicitly.
 *
 * @example Type-safe filter with explicit schema
 * ```typescript
 * interface OrderEvent {
 *   orderId: string
 *   status: 'pending' | 'shipped' | 'delivered'
 *   total: number
 * }
 *
 * // Compile-time validation: only OrderEvent fields are allowed
 * const filter: StrictQueryFilter<OrderEvent> = {
 *   status: 'shipped',
 *   total: { $gte: 100 }
 * }
 *
 * // TypeScript error: 'invalidField' doesn't exist on OrderEvent
 * // const bad: StrictQueryFilter<OrderEvent> = { invalidField: 'x' }
 * ```
 *
 * @see {@link QueryFilter} for the permissive variant with a default type parameter.
 */
type StrictQueryFilter<T extends Record<string, unknown>> = QueryFilter<T>

/**
 * Options for find() operations.
 *
 * Controls pagination, sorting, and field projection for query results.
 *
 * @example Basic pagination
 * ```typescript
 * // Get the first 10 messages
 * const options: FindOptions = {
 *   limit: 10
 * }
 *
 * // Skip first 100, get next 50
 * const pageOptions: FindOptions = {
 *   skip: 100,
 *   limit: 50
 * }
 * ```
 *
 * @example Sorting results
 * ```typescript
 * // Sort by offset descending (newest first)
 * const sortDesc: FindOptions = {
 *   sort: { _offset: -1 },
 *   limit: 100
 * }
 *
 * // Sort by multiple fields
 * const multiSort: FindOptions = {
 *   sort: {
 *     _partition: 1,    // partition ascending
 *     _offset: -1       // offset descending
 *   }
 * }
 * ```
 *
 * @example Field projection
 * ```typescript
 * // Include only specific fields
 * const includeFields: FindOptions = {
 *   projection: {
 *     _offset: 1,
 *     _value: 1
 *   }
 * }
 *
 * // Exclude specific fields
 * const excludeFields: FindOptions = {
 *   projection: {
 *     _headers: 0  // exclude headers from results
 *   }
 * }
 * ```
 *
 * @example Combined usage with find()
 * ```typescript
 * const messages = topic.find(
 *   { status: 'active' },
 *   {
 *     sort: { _ts: -1 },  // newest first
 *     skip: 0,
 *     limit: 25
 *   }
 * )
 * ```
 */
export interface FindOptions {
  /** Maximum number of messages to return */
  limit?: number
  /** Number of messages to skip */
  skip?: number
  /** Sort order */
  sort?: Record<string, 1 | -1>
  /** Fields to include/exclude */
  projection?: Record<string, 0 | 1>
}

// ============================================================================
// Aggregation Pipeline Types
// ============================================================================

/**
 * Aggregation accumulator operators for `$group` stage.
 *
 * These operators compute values across grouped documents.
 * Field references use `$fieldName` syntax.
 *
 * @example Sum and average
 * ```typescript
 * const accumulators: AccumulatorOperators = {
 *   totalAmount: { $sum: '$amount' },
 *   avgAmount: { $avg: '$amount' }
 * }
 * ```
 *
 * @example Min, max, and count
 * ```typescript
 * const accumulators = {
 *   minPrice: { $min: '$price' },
 *   maxPrice: { $max: '$price' },
 *   count: { $count: {} }
 * }
 * ```
 *
 * @example Collecting values
 * ```typescript
 * const accumulators = {
 *   allIds: { $push: '$id' },       // array with duplicates
 *   uniqueIds: { $addToSet: '$id' } // array without duplicates
 * }
 * ```
 *
 * @example First and last values
 * ```typescript
 * const accumulators = {
 *   firstEvent: { $first: '$event' },
 *   lastEvent: { $last: '$event' }
 * }
 * ```
 */
export interface AccumulatorOperators {
  /** Sum of numeric values */
  $sum?: string | number
  /** Average of numeric values */
  $avg?: string
  /** Minimum value */
  $min?: string
  /** Maximum value */
  $max?: string
  /** Count of documents */
  $count?: Record<string, never>
  /** First value in group */
  $first?: string
  /** Last value in group */
  $last?: string
  /** Push values into array */
  $push?: string
  /** Add unique values to set */
  $addToSet?: string
}

/**
 * `$match` stage - filters documents using query filter.
 *
 * @example Filter by field value
 * ```typescript
 * const stage: AggregateMatchStage = {
 *   $match: { status: 'active' }
 * }
 * ```
 *
 * @example Filter with comparison operators
 * ```typescript
 * const stage: AggregateMatchStage = {
 *   $match: {
 *     amount: { $gte: 100 },
 *     _ts: { $gte: 1704067200000000000n }
 *   }
 * }
 * ```
 */
export interface AggregateMatchStage {
  $match: QueryFilter
}

/**
 * `$group` stage - groups documents and applies accumulators.
 *
 * @example Group by single field
 * ```typescript
 * const stage: AggregateGroupStage = {
 *   $group: {
 *     _id: '$category',
 *     total: { $sum: '$amount' },
 *     count: { $count: {} }
 *   }
 * }
 * ```
 *
 * @example Group all documents (no grouping key)
 * ```typescript
 * const stage: AggregateGroupStage = {
 *   $group: {
 *     _id: null,
 *     totalRevenue: { $sum: '$revenue' },
 *     avgOrderValue: { $avg: '$orderValue' }
 *   }
 * }
 * ```
 *
 * @example Compound group key
 * ```typescript
 * const stage: AggregateGroupStage = {
 *   $group: {
 *     _id: { year: '$year', month: '$month' },
 *     monthlyTotal: { $sum: '$amount' }
 *   }
 * }
 * ```
 */
export interface AggregateGroupStage {
  $group: {
    /** Group key: null for all, "$field" for single field, or object for compound */
    _id: null | string | Record<string, string>
    /** Accumulator fields */
    [key: string]: unknown
  }
}

/**
 * `$sort` stage - sorts documents.
 *
 * @example Sort ascending
 * ```typescript
 * const stage: AggregateSortStage = {
 *   $sort: { createdAt: 1 }
 * }
 * ```
 *
 * @example Sort descending by multiple fields
 * ```typescript
 * const stage: AggregateSortStage = {
 *   $sort: { priority: -1, createdAt: 1 }
 * }
 * ```
 */
export interface AggregateSortStage {
  $sort: Record<string, 1 | -1>
}

/**
 * `$limit` stage - limits number of documents.
 *
 * @example Limit to top 10
 * ```typescript
 * const stage: AggregateLimitStage = {
 *   $limit: 10
 * }
 * ```
 */
export interface AggregateLimitStage {
  $limit: number
}

/**
 * `$skip` stage - skips documents.
 *
 * @example Skip first 100 documents
 * ```typescript
 * const stage: AggregateSkipStage = {
 *   $skip: 100
 * }
 * ```
 */
export interface AggregateSkipStage {
  $skip: number
}

/**
 * `$project` stage - reshapes documents.
 *
 * @example Include specific fields
 * ```typescript
 * const stage: AggregateProjectStage = {
 *   $project: {
 *     name: 1,
 *     email: 1,
 *     _id: 0  // exclude _id
 *   }
 * }
 * ```
 *
 * @example Rename and compute fields
 * ```typescript
 * const stage: AggregateProjectStage = {
 *   $project: {
 *     userName: '$name',
 *     fullName: { $concat: ['$firstName', ' ', '$lastName'] }
 *   }
 * }
 * ```
 */
export interface AggregateProjectStage {
  $project: Record<string, 0 | 1 | string | unknown>
}

/**
 * `$unwind` stage - deconstructs array field.
 *
 * @example Simple unwind
 * ```typescript
 * const stage: AggregateUnwindStage = {
 *   $unwind: '$tags'
 * }
 * ```
 *
 * @example Preserve null and empty arrays
 * ```typescript
 * const stage: AggregateUnwindStage = {
 *   $unwind: {
 *     path: '$items',
 *     preserveNullAndEmptyArrays: true
 *   }
 * }
 * ```
 */
export interface AggregateUnwindStage {
  $unwind: string | {
    path: string
    preserveNullAndEmptyArrays?: boolean
  }
}

/**
 * `$count` stage - counts documents.
 *
 * @example Count all documents
 * ```typescript
 * const stage: AggregateCountStage = {
 *   $count: 'totalDocuments'
 * }
 * // Output: { totalDocuments: 42 }
 * ```
 */
export interface AggregateCountStage {
  $count: string
}

/**
 * Union of all aggregation pipeline stage types.
 *
 * Aggregation pipelines process documents through a sequence of stages.
 * Each stage transforms the documents as they pass through.
 *
 * @example Complete aggregation pipeline
 * ```typescript
 * const pipeline: AggregatePipelineStage[] = [
 *   // Stage 1: Filter to active orders
 *   { $match: { status: 'completed' } },
 *
 *   // Stage 2: Group by customer
 *   {
 *     $group: {
 *       _id: '$customerId',
 *       totalSpent: { $sum: '$amount' },
 *       orderCount: { $count: {} }
 *     }
 *   },
 *
 *   // Stage 3: Sort by total spent
 *   { $sort: { totalSpent: -1 } },
 *
 *   // Stage 4: Limit to top 10
 *   { $limit: 10 },
 *
 *   // Stage 5: Reshape output
 *   {
 *     $project: {
 *       customerId: '$_id',
 *       totalSpent: 1,
 *       orderCount: 1,
 *       _id: 0
 *     }
 *   }
 * ]
 *
 * // Execute pipeline
 * const results = await topic.aggregate(pipeline)
 * ```
 *
 * @example Daily message counts
 * ```typescript
 * const pipeline: AggregatePipelineStage[] = [
 *   { $match: { _ts: { $gte: oneDayAgoNs } } },
 *   {
 *     $group: {
 *       _id: '$eventType',
 *       count: { $count: {} }
 *     }
 *   },
 *   { $sort: { count: -1 } }
 * ]
 * ```
 */
export type AggregatePipelineStage =
  | AggregateMatchStage
  | AggregateGroupStage
  | AggregateSortStage
  | AggregateLimitStage
  | AggregateSkipStage
  | AggregateProjectStage
  | AggregateUnwindStage
  | AggregateCountStage

/**
 * Result document from aggregation pipeline.
 *
 * The shape depends on the pipeline stages, particularly `$group` and `$project`.
 *
 * @example Typical aggregation result
 * ```typescript
 * const results: AggregateResult[] = [
 *   { _id: 'electronics', total: 15000, count: 42 },
 *   { _id: 'clothing', total: 8500, count: 128 }
 * ]
 * ```
 */
export type AggregateResult = Record<string, unknown>
