/**
 * Query Module
 *
 * Provides MongoDB-style query capabilities with Parquet predicate pushdown.
 */
export { 
// Filter conversion
convertToParquetFilter, extractValueFilters, canFullyPushDown, estimateSelectivity, matchesValueFilter, 
// Re-exports from deltalake
matchesFilter, filterToParquetPredicate, canSkipZoneMap, } from './predicate-pushdown.js';
//# sourceMappingURL=index.js.map