/**
 * Query Module
 *
 * Provides MongoDB-style query capabilities with Parquet predicate pushdown.
 */
export { convertToParquetFilter, extractValueFilters, canFullyPushDown, estimateSelectivity, matchesValueFilter, matchesFilter, filterToParquetPredicate, canSkipZoneMap, type ParquetQueryFilter, type ParquetQueryOperator, type ParquetQueryValue, type PredicatePushdownOptions, type ParquetReadWithFilterOptions, type Filter, type ComparisonOperators, type ZoneMapFilter, type ZoneMap, } from './predicate-pushdown.js';
//# sourceMappingURL=index.d.ts.map