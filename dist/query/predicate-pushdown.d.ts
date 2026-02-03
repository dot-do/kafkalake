/**
 * Predicate Pushdown
 *
 * Converts KafkaLake MongoDB-style filters to hyparquet-compatible filters
 * and provides utilities for row group skipping.
 */
import type { QueryFilter } from '../types.js';
export { matchesFilter, filterToParquetPredicate, canSkipZoneMap, type Filter, type ComparisonOperators, type ZoneMapFilter, } from '@dotdo/deltalake';
/**
 * Zone map statistics for a column within a row group.
 * Used for predicate pushdown to skip row groups that don't match filter.
 */
export interface ZoneMap {
    column: string;
    min: unknown;
    max: unknown;
    nullCount: number;
}
/**
 * hyparquet's filter format (MongoDB-style operators)
 */
export type ParquetQueryFilter = ParquetQueryColumnsFilter | {
    $and: ParquetQueryFilter[];
} | {
    $or: ParquetQueryFilter[];
} | {
    $nor: ParquetQueryFilter[];
};
type ParquetQueryColumnsFilter = {
    [key: string]: ParquetQueryOperator;
};
export type ParquetQueryValue = string | number | bigint | boolean | object | null | undefined;
export type ParquetQueryOperator = {
    $gt?: ParquetQueryValue;
    $gte?: ParquetQueryValue;
    $lt?: ParquetQueryValue;
    $lte?: ParquetQueryValue;
    $eq?: ParquetQueryValue;
    $ne?: ParquetQueryValue;
    $in?: ParquetQueryValue[];
    $nin?: ParquetQueryValue[];
    $not?: ParquetQueryOperator;
};
/**
 * Options for reading with predicate pushdown
 */
export interface PredicatePushdownOptions {
    /** Filter to apply to messages */
    filter?: QueryFilter;
    /** Columns to project (read) */
    columns?: string[];
    /** Start offset for range filtering */
    startOffset?: bigint;
    /** End offset for range filtering */
    endOffset?: bigint;
    /** Maximum messages to return */
    limit?: number;
    /** Number of messages to skip */
    skip?: number;
}
/**
 * Parquet read options with predicate pushdown
 */
export interface ParquetReadWithFilterOptions {
    /** Filter for hyparquet read */
    filter?: ParquetQueryFilter;
    /** Columns to read */
    columns?: string[];
    /** Row start index */
    rowStart?: number;
    /** Row end index */
    rowEnd?: number;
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
export declare function convertToParquetFilter(filter?: QueryFilter, options?: {
    startOffset?: bigint;
    endOffset?: bigint;
}): ParquetQueryFilter | undefined;
/**
 * Extract value-based filters that can't be pushed to Parquet.
 * These need to be applied after deserialization.
 *
 * Note: Only true system fields (_offset, _ts, _partition, _key) are skipped.
 * CDC fields like _op and _seq are value fields and should be included.
 */
export declare function extractValueFilters(filter?: QueryFilter): QueryFilter | undefined;
/**
 * Check if a filter can be fully pushed down to Parquet.
 * Returns true if all filter conditions are on system fields.
 */
export declare function canFullyPushDown(filter?: QueryFilter): boolean;
/**
 * Estimate selectivity of a filter for query planning.
 * Returns a number between 0 and 1 where:
 * - 0 means no rows match
 * - 1 means all rows match
 * - Values in between represent estimated fraction of rows
 *
 * This is a heuristic used for optimization decisions.
 */
export declare function estimateSelectivity(filter?: QueryFilter): number;
export { matchesValueFilter } from '../utils/filter-utils.js';
//# sourceMappingURL=predicate-pushdown.d.ts.map