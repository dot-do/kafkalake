/**
 * KafkaLake Utilities
 *
 * Reusable utility functions and classes for:
 * - Lock management (Mutex, LockManager)
 * - HTTP fetch with error handling and retry
 * - BigInt offset serialization
 * - Circuit breaker pattern
 */

export { Mutex, LockManager, MutexManager } from './lock-manager.js'

export {
  fetchJson,
  fetchJsonForConsumer,
  fetchJsonWithRetry,
  fetchJsonOrNull,
  sendJson,
  type FetchJsonOptions,
} from './fetch-helpers.js'

export {
  offsetToString,
  stringToOffset,
  partitionOffsetsToJson,
  jsonToPartitionOffsets,
  topicOffsetsToJson,
  jsonToTopicOffsets,
  bigintReplacer,
  bigintReviver,
  serializeWithBigint,
  parseWithBigint,
  toBigIntOffset,
  compareOffsets,
} from './offset-utils.js'

export {
  fetchWithRetry,
  calculateBackoff,
  sleep,
  extractErrorMessage,
  CircuitBreaker,
  getPartitionCircuitBreaker,
  resetAllCircuitBreakers,
  getRemoteCircuitBreaker,
  resetAllRemoteCircuitBreakers,
  DEFAULT_RETRY_CONFIG,
  DEFAULT_CIRCUIT_BREAKER_CONFIG,
  type RetryConfig,
  type CircuitBreakerConfig,
  type CircuitState,
} from './retry.js'

export {
  matchesValueFilter,
  matchesMessageFilter,
} from './filter-utils.js'

export {
  serializeBigInt,
  deserializeBigInt,
  serializeBigIntAsNumber,
  bigintReplacer as safeBigintReplacer,
  bigintReviver as safeBigintReviver,
} from './bigint-serialization.js'

export {
  isNumber,
  isString,
  isBigInt,
  isDate,
  isArray,
  isRecord,
  isComparable,
  compareValues,
  safeGreaterThan,
  safeGreaterThanOrEqual,
  safeLessThan,
  safeLessThanOrEqual,
} from './type-guards.js'

export {
  topicMatchesPattern,
  matchTopicPattern,
  patternToRegex,
  hasWildcards,
  getPatternPrefix,
} from './topic-patterns.js'
