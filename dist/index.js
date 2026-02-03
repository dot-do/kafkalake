/**
 * @dotdo/kafkalake
 *
 * Kafka reimagined for the lakehouse era.
 * Built on Delta Lake and Cloudflare primitives.
 */
// Main client exports
export { KafkaLakeClient, createClient, kafka, } from './client/index.js';
// Local mode
export { LocalKafkaLake, LocalStorage } from './local/index.js';
// Iceberg Catalog Integration (optional - requires @dotdo/iceberg)
export { createIcebergCatalog, isIcebergAvailable, createKafkaLakeTableSchema, createKafkaLakePartitionSpec, createKafkaLakeSortOrder, } from './local/iceberg-catalog.js';
// Durable Objects for Cloudflare Workers
export { PartitionDO } from './partition/index.js';
export { ConsumerGroupDO, Consumer, ShareGroup } from './consumer/index.js';
export { WebhookDO } from './webhook/webhook-do.js';
// Share group client
export { ShareGroupClient, createShareGroup } from './share/index.js';
// Dead Letter Queue (DLQ)
export { DLQRouter, consumeWithDLQ } from './dlq/index.js';
// Webhook support
export { WebhookManager, deliverWebhook, generateSignature, verifySignature, calculateDelay, filterMessages, matchesFilter as matchesWebhookFilter, DEFAULT_RETRY_POLICY, WebhookDeliveryError, } from './webhook/index.js';
// Logging (structured logger)
export { noopLogger, consoleLogger, createNoopLogger, createConsoleLogger, } from './logging/index.js';
// Interceptor pattern for cross-cutting concerns
export { InterceptorChain, } from './interceptor/index.js';
// Observability (metrics and tracing)
export { noopMetrics, noopTracer, noopSpan, InstrumentedCircuitBreaker, getInstrumentedPartitionCircuitBreaker, getInstrumentedRemoteCircuitBreaker, resetAllInstrumentedCircuitBreakers, METRIC_NAMES, SPAN_NAMES, } from './observability/index.js';
// Query utilities (predicate pushdown)
export { convertToParquetFilter, extractValueFilters, matchesValueFilter, canFullyPushDown, estimateSelectivity, matchesFilter, filterToParquetPredicate, canSkipZoneMap, } from './query/index.js';
// Aggregation pipeline
export { AggregationPipeline, createPipeline, executePipeline, extractInitialMatch, messageToDocument, executeMatch, executeGroup, executeSort, executeLimit, executeSkip, executeProject, executeUnwind, executeCount, createStageExecutor, getAccumulator, evaluateExpression, getFieldValue, } from './aggregation/index.js';
// Branded types and utilities
export { 
// Type conversion functions
toOffset, toTimestampNs, toTopicName, toPartitionId, isOffset, isTimestampNs, isTopicName, isPartitionId, 
// Timestamp conversion utilities
timestampNsToDate, dateToTimestampNs, timestampNsToMs, msToTimestampNs, } from './types.js';
// Partitioner exports
export { hashPartitioner, roundRobinPartitioner, } from './partitioner.js';
// SerDe (Serializer/Deserializer) built-in implementations
export { jsonSerDe, stringSerDe, binarySerDe, } from './serde/index.js';
// Compression codecs
export { noneCodec, snappyCodec, gzipCodec, resolveCompression, } from './compression/index.js';
// Schema Registry
export { InMemorySchemaRegistry, SchemaRegistryError, SchemaValidationError, validateJsonSchema, deriveSubject, validateWithRegistry, } from './schema-registry/index.js';
// KafkaJS compatibility layer
export { Kafka as KafkaJS, Producer as KafkaJSProducer, Consumer as KafkaJSConsumer, } from './compat/index.js';
// Default export is the kafka object for simple usage
export { kafka as default } from './client/index.js';
//# sourceMappingURL=index.js.map