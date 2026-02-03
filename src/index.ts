/**
 * @dotdo/kafkalake
 *
 * Kafka reimagined for the lakehouse era.
 * Built on Delta Lake and Cloudflare primitives.
 */

// Main client exports
export {
  KafkaLakeClient,
  createClient,
  kafka,
} from './client/index.js'

// Idempotent producer
export {
  IdempotentProducer,
  createIdempotentProducer,
} from './client/idempotent-producer.js'

// Local mode
export { LocalKafkaLake, LocalStorage } from './local/index.js'

// Iceberg Catalog Integration (optional - requires @dotdo/iceberg)
export {
  createIcebergCatalog,
  isIcebergAvailable,
  createKafkaLakeTableSchema,
  createKafkaLakePartitionSpec,
  createKafkaLakeSortOrder,
  type KafkaLakeIcebergCatalog,
  type IcebergCatalogConfig as IcebergCatalogOptions,
} from './local/iceberg-catalog.js'

// Durable Objects for Cloudflare Workers
export { PartitionDO } from './partition/index.js'
export { ConsumerGroupDO, Consumer, ShareGroup } from './consumer/index.js'
export type { ConsumerGroupEnv, ConsumerEnv, ShareGroupEnv } from './consumer/index.js'
export { WebhookDO } from './webhook/webhook-do.js'
export type { WebhookEnv } from './webhook/webhook-do.js'
export { MetadataDO } from './metadata/index.js'
export type { MetadataEnv, TopicMetadata as MetadataTopicMetadata, TopicConfig as MetadataTopicConfig } from './metadata/index.js'

// Share group client
export { ShareGroupClient, createShareGroup } from './share/index.js'

// Dead Letter Queue (DLQ)
export { DLQRouter, consumeWithDLQ } from './dlq/index.js'
export type { ProduceFn as DLQProduceFn, ConsumeWithDLQOptions } from './dlq/index.js'

// Webhook support
export {
  WebhookManager,
  deliverWebhook,
  generateSignature,
  verifySignature,
  calculateDelay,
  filterMessages,
  matchesFilter as matchesWebhookFilter,
  DEFAULT_RETRY_POLICY,
  WebhookDeliveryError,
} from './webhook/index.js'

// Logging (structured logger)
export {
  noopLogger,
  consoleLogger,
  createNoopLogger,
  createConsoleLogger,
} from './logging/index.js'

// Interceptor pattern for cross-cutting concerns
export {
  InterceptorChain,
} from './interceptor/index.js'
export type {
  ProduceInterceptor,
  ConsumeInterceptor,
  ProduceContext,
  ProduceResult as InterceptorProduceResult,
  ConsumeContext,
  ProduceBatchContext,
  ProduceBatchResult,
} from './interceptor/index.js'

// Observability (metrics and tracing)
export {
  noopMetrics,
  noopTracer,
  noopSpan,
  InstrumentedCircuitBreaker,
  getInstrumentedPartitionCircuitBreaker,
  getInstrumentedRemoteCircuitBreaker,
  resetAllInstrumentedCircuitBreakers,
  METRIC_NAMES,
  SPAN_NAMES,
} from './observability/index.js'

// Query utilities (predicate pushdown)
export {
  convertToParquetFilter,
  extractValueFilters,
  matchesValueFilter,
  canFullyPushDown,
  estimateSelectivity,
  matchesFilter,
  filterToParquetPredicate,
  canSkipZoneMap,
  type ParquetQueryFilter,
  type ZoneMapFilter,
  type ZoneMap,
} from './query/index.js'

// Aggregation pipeline
export {
  AggregationPipeline,
  createPipeline,
  executePipeline,
  extractInitialMatch,
  messageToDocument,
  executeMatch,
  executeGroup,
  executeSort,
  executeLimit,
  executeSkip,
  executeProject,
  executeUnwind,
  executeCount,
  createStageExecutor,
  getAccumulator,
  evaluateExpression,
  getFieldValue,
  type PipelineStage,
  type AggregateDocument,
  type StageExecutor,
  type AccumulatorFactory,
} from './aggregation/index.js'

// Branded types and utilities
export {
  // Type conversion functions
  toOffset,
  toTimestampNs,
  toTopicName,
  toPartitionId,
  isOffset,
  isTimestampNs,
  isTopicName,
  isPartitionId,
  // Timestamp conversion utilities
  timestampNsToDate,
  dateToTimestampNs,
  timestampNsToMs,
  msToTimestampNs,
} from './types.js'

// Partitioner exports
export {
  hashPartitioner,
  roundRobinPartitioner,
} from './partitioner.js'

// SerDe (Serializer/Deserializer) built-in implementations
export {
  jsonSerDe,
  stringSerDe,
  binarySerDe,
} from './serde/index.js'

// Compression codecs
export {
  noneCodec,
  snappyCodec,
  gzipCodec,
  resolveCompression,
} from './compression/index.js'
export type {
  CompressionCodec,
  CompressionConfig,
} from './compression/index.js'

// Schema Registry
export {
  InMemorySchemaRegistry,
  SchemaRegistryError,
  SchemaValidationError,
  validateJsonSchema,
  deriveSubject,
  validateWithRegistry,
} from './schema-registry/index.js'

// Types
export type {
  // Utility types
  DeepReadonly,
  // Branded types for type-safe identifiers
  Offset,
  TimestampNs,
  TopicName,
  PartitionId,
  KafkaLakeMessage,
  ProduceMessage,
  // Partitioner type
  Partitioner,
  // SerDe types
  Serializer,
  Deserializer,
  SerDe,
  // CDC types for Delta Lake compatibility
  CDCOperation,
  CDCEvent,
  // Query types
  QueryFilter,
  SystemFields,
  LogicalOps,
  ComparisonOps,
  FilterValue,
  FindOptions,
  ConsumerConfig,
  ConsumerGroupState,
  ShareGroupConfig,
  ShareMessageState,
  AcquiredMessage,
  TopicConfig,
  PartitionState,
  StorageBackend,
  KafkaLakeOptions,
  IcebergCatalogConfig,
  TimeoutConfig,
  Topic,
  // Streaming types
  StreamOptions,
  // Webhook types
  WebhookConfig,
  WebhookRetryPolicy,
  WebhookPayload,
  WebhookDeliveryResult,
  WebhookSubscriptionState,
  // Logging types
  Logger,
  // Observability types
  Metrics,
  Span,
  Tracer,
  ObservabilityConfig,
  // DLQ types
  DLQConfig,
  DLQMessage,
  // Schema Registry types
  SchemaRegistry,
  SchemaRegistryConfig,
  SchemaType,
  CompatibilityMode,
  RegisteredSchema,
  // Idempotent producer types
  IdempotentProducerOptions,
  ProduceRecordWithSequence,
  InitProducerIdResponse,
  ProducerSequenceState,
  IdempotentProducerErrorCode,
  DeduplicationResult,
  IdempotentBatchProduceRequest,
  ProducerSequenceCleanupConfig,
  // Aggregation types
  AccumulatorOperators,
  AggregateMatchStage,
  AggregateGroupStage,
  AggregateSortStage,
  AggregateLimitStage,
  AggregateSkipStage,
  AggregateProjectStage,
  AggregateUnwindStage,
  AggregateCountStage,
  AggregatePipelineStage,
  AggregateResult,
} from './types.js'

// KafkaJS compatibility layer
export {
  Kafka as KafkaJS,
  Producer as KafkaJSProducer,
  Consumer as KafkaJSConsumer,
} from './compat/index.js'

// Default export is the kafka object for simple usage
export { kafka as default } from './client/index.js'
