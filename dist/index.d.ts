/**
 * @dotdo/kafkalake
 *
 * Kafka reimagined for the lakehouse era.
 * Built on Delta Lake and Cloudflare primitives.
 */
export { KafkaLakeClient, createClient, kafka, } from './client/index.js';
export { LocalKafkaLake, LocalStorage } from './local/index.js';
export { createIcebergCatalog, isIcebergAvailable, createKafkaLakeTableSchema, createKafkaLakePartitionSpec, createKafkaLakeSortOrder, type KafkaLakeIcebergCatalog, type IcebergCatalogConfig as IcebergCatalogOptions, } from './local/iceberg-catalog.js';
export { PartitionDO } from './partition/index.js';
export { ConsumerGroupDO, Consumer, ShareGroup } from './consumer/index.js';
export type { ConsumerGroupEnv, ConsumerEnv, ShareGroupEnv } from './consumer/index.js';
export { WebhookDO } from './webhook/webhook-do.js';
export type { WebhookEnv } from './webhook/webhook-do.js';
export { ShareGroupClient, createShareGroup } from './share/index.js';
export { DLQRouter, consumeWithDLQ } from './dlq/index.js';
export type { ProduceFn as DLQProduceFn, ConsumeWithDLQOptions } from './dlq/index.js';
export { WebhookManager, deliverWebhook, generateSignature, verifySignature, calculateDelay, filterMessages, matchesFilter as matchesWebhookFilter, DEFAULT_RETRY_POLICY, WebhookDeliveryError, } from './webhook/index.js';
export { noopLogger, consoleLogger, createNoopLogger, createConsoleLogger, } from './logging/index.js';
export { InterceptorChain, } from './interceptor/index.js';
export type { ProduceInterceptor, ConsumeInterceptor, ProduceContext, ProduceResult as InterceptorProduceResult, ConsumeContext, ProduceBatchContext, ProduceBatchResult, } from './interceptor/index.js';
export { noopMetrics, noopTracer, noopSpan, InstrumentedCircuitBreaker, getInstrumentedPartitionCircuitBreaker, getInstrumentedRemoteCircuitBreaker, resetAllInstrumentedCircuitBreakers, METRIC_NAMES, SPAN_NAMES, } from './observability/index.js';
export { convertToParquetFilter, extractValueFilters, matchesValueFilter, canFullyPushDown, estimateSelectivity, matchesFilter, filterToParquetPredicate, canSkipZoneMap, type ParquetQueryFilter, type ZoneMapFilter, type ZoneMap, } from './query/index.js';
export { AggregationPipeline, createPipeline, executePipeline, extractInitialMatch, messageToDocument, executeMatch, executeGroup, executeSort, executeLimit, executeSkip, executeProject, executeUnwind, executeCount, createStageExecutor, getAccumulator, evaluateExpression, getFieldValue, type PipelineStage, type AggregateDocument, type StageExecutor, type AccumulatorFactory, } from './aggregation/index.js';
export { toOffset, toTimestampNs, toTopicName, toPartitionId, isOffset, isTimestampNs, isTopicName, isPartitionId, timestampNsToDate, dateToTimestampNs, timestampNsToMs, msToTimestampNs, } from './types.js';
export { hashPartitioner, roundRobinPartitioner, } from './partitioner.js';
export { jsonSerDe, stringSerDe, binarySerDe, } from './serde/index.js';
export { noneCodec, snappyCodec, gzipCodec, resolveCompression, } from './compression/index.js';
export type { CompressionCodec, CompressionConfig, } from './compression/index.js';
export { InMemorySchemaRegistry, SchemaRegistryError, SchemaValidationError, validateJsonSchema, deriveSubject, validateWithRegistry, } from './schema-registry/index.js';
export type { DeepReadonly, Offset, TimestampNs, TopicName, PartitionId, KafkaLakeMessage, ProduceMessage, Partitioner, Serializer, Deserializer, SerDe, CDCOperation, CDCEvent, QueryFilter, SystemFields, LogicalOps, ComparisonOps, FilterValue, FindOptions, ConsumerConfig, ConsumerGroupState, ShareGroupConfig, ShareMessageState, AcquiredMessage, TopicConfig, PartitionState, StorageBackend, KafkaLakeOptions, IcebergCatalogConfig, TimeoutConfig, Topic, StreamOptions, WebhookConfig, WebhookRetryPolicy, WebhookPayload, WebhookDeliveryResult, WebhookSubscriptionState, Logger, Metrics, Span, Tracer, ObservabilityConfig, DLQConfig, DLQMessage, SchemaRegistry, SchemaRegistryConfig, SchemaType, CompatibilityMode, RegisteredSchema, AccumulatorOperators, AggregateMatchStage, AggregateGroupStage, AggregateSortStage, AggregateLimitStage, AggregateSkipStage, AggregateProjectStage, AggregateUnwindStage, AggregateCountStage, AggregatePipelineStage, AggregateResult, } from './types.js';
export { Kafka as KafkaJS, Producer as KafkaJSProducer, Consumer as KafkaJSConsumer, } from './compat/index.js';
export { kafka as default } from './client/index.js';
//# sourceMappingURL=index.d.ts.map