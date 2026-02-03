/**
 * Aggregation Module
 *
 * MongoDB-style aggregation pipeline for KafkaLake.
 * Supports $match, $group, $sort, $limit, $skip, $project, $unwind, $count stages.
 */
// Pipeline exports
export { AggregationPipeline, createPipeline, executePipeline, extractInitialMatch, messageToDocument, } from './pipeline.js';
// Stage exports
export { executeMatch, executeGroup, executeSort, executeLimit, executeSkip, executeProject, executeUnwind, executeCount, createStageExecutor, } from './stages.js';
// Accumulator exports
export { getAccumulator, evaluateExpression, extractFieldPath, getFieldValue, sumAccumulator, avgAccumulator, minAccumulator, maxAccumulator, countAccumulator, firstAccumulator, lastAccumulator, pushAccumulator, addToSetAccumulator, } from './accumulators.js';
//# sourceMappingURL=index.js.map