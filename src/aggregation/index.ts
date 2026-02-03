/**
 * Aggregation Module
 *
 * MongoDB-style aggregation pipeline for KafkaLake.
 * Supports $match, $group, $sort, $limit, $skip, $project, $unwind, $count stages.
 */

// Pipeline exports
export {
  AggregationPipeline,
  createPipeline,
  executePipeline,
  extractInitialMatch,
  messageToDocument,
  type PipelineOptions,
} from './pipeline.js'

// Stage exports
export {
  executeMatch,
  executeGroup,
  executeSort,
  executeLimit,
  executeSkip,
  executeProject,
  executeUnwind,
  executeCount,
  createStageExecutor,
  type PipelineStage,
  type MatchStage,
  type GroupStage,
  type SortStage,
  type LimitStage,
  type SkipStage,
  type ProjectStage,
  type UnwindStage,
  type CountStage,
  type AggregateDocument,
  type StageExecutor,
} from './stages.js'

// Accumulator exports
export {
  getAccumulator,
  evaluateExpression,
  extractFieldPath,
  getFieldValue,
  sumAccumulator,
  avgAccumulator,
  minAccumulator,
  maxAccumulator,
  countAccumulator,
  firstAccumulator,
  lastAccumulator,
  pushAccumulator,
  addToSetAccumulator,
  type AccumulatorState,
  type AccumulatorFactory,
} from './accumulators.js'
