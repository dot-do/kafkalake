/**
 * Query Module
 *
 * Provides MongoDB-style query capabilities with Parquet predicate pushdown.
 */

export {
  // Filter conversion
  convertToParquetFilter,
  extractValueFilters,
  canFullyPushDown,
  estimateSelectivity,
  matchesValueFilter,

  // Re-exports from deltalake
  matchesFilter,
  filterToParquetPredicate,
  canSkipZoneMap,

  // Types
  type ParquetQueryFilter,
  type ParquetQueryOperator,
  type ParquetQueryValue,
  type PredicatePushdownOptions,
  type ParquetReadWithFilterOptions,
  type Filter,
  type ComparisonOperators,
  type ZoneMapFilter,
  type ZoneMap,
} from './predicate-pushdown.js'
