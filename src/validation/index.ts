/**
 * Validation module for KafkaLake
 *
 * Provides runtime validation for API request bodies and other inputs.
 */

export * from './request-validators.js'
export { validateQueryFilter } from './filter-validator.js'
export { validatePipeline } from './pipeline-validator.js'

// Re-export from parent validation.ts for backwards compatibility
export {
  validateTopicName,
  encodeTopicForUrl,
  buildR2Path,
  validateMessageSize,
  validateBatchSize,
  validateRequestSize,
  validateRequestBody,
  validateConsumerGroupState,
  ConsumerGroupValidationError,
  DEFAULT_LIMITS,
  type ValidationOptions,
} from '../validation.js'
