/**
 * Predicate Pushdown
 *
 * Converts KafkaLake MongoDB-style filters to hyparquet-compatible filters
 * and provides utilities for row group skipping.
 */

import type { QueryFilter } from '../types.js'

// Re-export types from deltalake for convenience
export {
  matchesFilter,
  filterToParquetPredicate,
  canSkipZoneMap,
  type Filter,
  type ComparisonOperators,
  type ZoneMapFilter,
} from '@dotdo/deltalake'

/**
 * Zone map statistics for a column within a row group.
 * Used for predicate pushdown to skip row groups that don't match filter.
 */
export interface ZoneMap {
  column: string
  min: unknown
  max: unknown
  nullCount: number
}

/**
 * hyparquet's filter format (MongoDB-style operators)
 */
export type ParquetQueryFilter =
  | ParquetQueryColumnsFilter
  | { $and: ParquetQueryFilter[] }
  | { $or: ParquetQueryFilter[] }
  | { $nor: ParquetQueryFilter[] }

type ParquetQueryColumnsFilter = { [key: string]: ParquetQueryOperator }

export type ParquetQueryValue = string | number | bigint | boolean | object | null | undefined

export type ParquetQueryOperator = {
  $gt?: ParquetQueryValue
  $gte?: ParquetQueryValue
  $lt?: ParquetQueryValue
  $lte?: ParquetQueryValue
  $eq?: ParquetQueryValue
  $ne?: ParquetQueryValue
  $in?: ParquetQueryValue[]
  $nin?: ParquetQueryValue[]
  $not?: ParquetQueryOperator
}

/**
 * Options for reading with predicate pushdown
 */
export interface PredicatePushdownOptions {
  /** Filter to apply to messages */
  filter?: QueryFilter
  /** Columns to project (read) */
  columns?: string[]
  /** Start offset for range filtering */
  startOffset?: bigint
  /** End offset for range filtering */
  endOffset?: bigint
  /** Maximum messages to return */
  limit?: number
  /** Number of messages to skip */
  skip?: number
}

/**
 * Parquet read options with predicate pushdown
 */
export interface ParquetReadWithFilterOptions {
  /** Filter for hyparquet read */
  filter?: ParquetQueryFilter
  /** Columns to read */
  columns?: string[]
  /** Row start index */
  rowStart?: number
  /** Row end index */
  rowEnd?: number
}

/**
 * Convert a KafkaLake QueryFilter to hyparquet ParquetQueryFilter.
 *
 * Since KafkaLake messages are stored as:
 *   { offset, key, value (JSON string), timestamp, headers }
 *
 * And the user's filter applies to the _value payload, we need to:
 * 1. Extract filters on system fields (offset, timestamp, key)
 * 2. Pass value filters as-is for post-deserialization filtering
 *
 * @param filter - KafkaLake query filter
 * @param options - Additional options for offset/timestamp filtering
 * @returns hyparquet-compatible filter
 */
export function convertToParquetFilter(
  filter?: QueryFilter,
  options?: { startOffset?: bigint; endOffset?: bigint }
): ParquetQueryFilter | undefined {
  const conditions: ParquetQueryFilter[] = []

  // Add offset range filter if specified
  if (options?.startOffset !== undefined) {
    conditions.push({
      offset: { $gte: options.startOffset }
    })
  }

  if (options?.endOffset !== undefined) {
    conditions.push({
      offset: { $lt: options.endOffset }
    })
  }

  // Extract system field filters from the user filter
  if (filter) {
    const systemFieldFilters = extractSystemFieldFilters(filter)
    if (systemFieldFilters) {
      conditions.push(systemFieldFilters)
    }
  }

  if (conditions.length === 0) {
    return undefined
  }

  if (conditions.length === 1) {
    return conditions[0]
  }

  return { $and: conditions }
}

/**
 * Extract filters on system fields (_offset, _ts, _partition, _key) from user filter.
 * These can be pushed directly to Parquet as they map to typed columns.
 */
function extractSystemFieldFilters(filter: QueryFilter): ParquetQueryFilter | undefined {
  const systemFields: ParquetQueryColumnsFilter = {}

  for (const [key, condition] of Object.entries(filter)) {
    // Map KafkaLake system fields to Parquet column names
    const columnName = mapSystemFieldToColumn(key)
    if (columnName) {
      systemFields[columnName] = convertCondition(condition)
    }
  }

  if (Object.keys(systemFields).length === 0) {
    return undefined
  }

  return systemFields
}

/**
 * Map KafkaLake system field names to Parquet column names.
 * Returns undefined for value fields that can't be pushed down.
 */
function mapSystemFieldToColumn(fieldName: string): string | undefined {
  const mapping: Record<string, string> = {
    '_offset': 'offset',
    '_ts': 'timestamp',
    '_partition': 'partition',
    '_key': 'key',
  }
  return mapping[fieldName]
}

/**
 * Convert a filter condition to hyparquet format.
 */
function convertCondition(condition: unknown): ParquetQueryOperator {
  if (typeof condition === 'object' && condition !== null && !Array.isArray(condition)) {
    const ops = condition as Record<string, unknown>
    const result: ParquetQueryOperator = {}

    if ('$eq' in ops) result.$eq = ops.$eq as ParquetQueryValue
    if ('$ne' in ops) result.$ne = ops.$ne as ParquetQueryValue
    if ('$gt' in ops) result.$gt = ops.$gt as ParquetQueryValue
    if ('$gte' in ops) result.$gte = ops.$gte as ParquetQueryValue
    if ('$lt' in ops) result.$lt = ops.$lt as ParquetQueryValue
    if ('$lte' in ops) result.$lte = ops.$lte as ParquetQueryValue
    if ('$in' in ops) result.$in = ops.$in as ParquetQueryValue[]
    if ('$nin' in ops) result.$nin = ops.$nin as ParquetQueryValue[]

    return result
  }

  // Direct equality
  return { $eq: condition as ParquetQueryValue }
}

/**
 * Known system fields that are stored as typed columns in Parquet.
 * These are handled by predicate pushdown, not value filtering.
 */
const SYSTEM_FIELDS = new Set(['_offset', '_ts', '_partition', '_key'])

/**
 * Extract value-based filters that can't be pushed to Parquet.
 * These need to be applied after deserialization.
 *
 * Note: Only true system fields (_offset, _ts, _partition, _key) are skipped.
 * CDC fields like _op and _seq are value fields and should be included.
 */
export function extractValueFilters(filter?: QueryFilter): QueryFilter | undefined {
  if (!filter) return undefined

  const valueFilters: QueryFilter = {}

  for (const [key, condition] of Object.entries(filter)) {
    // Skip only known system fields (they're handled by pushdown)
    // CDC fields like _op and _seq are value fields and should be filtered
    if (SYSTEM_FIELDS.has(key)) {
      continue
    }

    // Keep value filters for post-deserialization filtering
    valueFilters[key] = condition
  }

  if (Object.keys(valueFilters).length === 0) {
    return undefined
  }

  return valueFilters
}

/**
 * Check if a filter can be fully pushed down to Parquet.
 * Returns true if all filter conditions are on system fields.
 */
export function canFullyPushDown(filter?: QueryFilter): boolean {
  if (!filter) return true

  for (const key of Object.keys(filter)) {
    if (!key.startsWith('_')) {
      return false
    }
  }

  return true
}

/**
 * Estimate selectivity of a filter for query planning.
 * Returns a number between 0 and 1 where:
 * - 0 means no rows match
 * - 1 means all rows match
 * - Values in between represent estimated fraction of rows
 *
 * This is a heuristic used for optimization decisions.
 */
export function estimateSelectivity(filter?: QueryFilter): number {
  if (!filter) return 1

  const filterKeys = Object.keys(filter)
  if (filterKeys.length === 0) return 1

  // Simple heuristic: each equality filter reduces selectivity
  let selectivity = 1

  for (const condition of Object.values(filter)) {
    if (typeof condition !== 'object' || condition === null) {
      // Direct equality: typically high selectivity
      selectivity *= 0.1
    } else {
      const ops = condition as Record<string, unknown>

      if ('$eq' in ops) selectivity *= 0.1
      if ('$ne' in ops) selectivity *= 0.9
      if ('$gt' in ops || '$lt' in ops) selectivity *= 0.5
      if ('$gte' in ops || '$lte' in ops) selectivity *= 0.5
      if ('$in' in ops) {
        const values = ops.$in as unknown[]
        selectivity *= Math.min(values.length * 0.1, 0.8)
      }
      if ('$nin' in ops) {
        const values = ops.$nin as unknown[]
        selectivity *= Math.max(1 - values.length * 0.1, 0.2)
      }
    }
  }

  return Math.max(selectivity, 0.001)
}

// Re-export shared filter matching utility
// Previously duplicated here; now consolidated in utils/filter-utils.ts
export { matchesValueFilter } from '../utils/filter-utils.js'
