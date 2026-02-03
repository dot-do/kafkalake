/**
 * Barrel re-export for all KafkaLake types.
 *
 * Domain-specific type files:
 * - utility-types.ts: DeepReadonly and other utility types
 * - branded-types.ts: Offset, TimestampNs, TopicName, PartitionId + converters/guards
 * - message-types.ts: KafkaLakeMessage, ProduceMessage, CDCOperation, CDCEvent
 * - serde-types.ts: Serializer, Deserializer, SerDe
 * - query-types.ts: ComparisonOps, QueryFilter, FindOptions, aggregation pipeline types
 * - consumer-types.ts: ConsumerConfig, ConsumerGroupState, ShareGroupConfig, etc.
 * - config-types.ts: KafkaLakeOptions, TimeoutConfig, Logger, Topic, etc.
 * - webhook-types.ts: WebhookConfig, WebhookPayload, etc.
 * - partitioner-types.ts: Partitioner
 * - pattern-types.ts: PatternMessage, PatternSubscription, PatternSubscribeOptions
 * - dlq-types.ts: DLQConfig, DLQMessage
 */
export * from './utility-types.js';
export * from './branded-types.js';
export * from './message-types.js';
export * from './serde-types.js';
export * from './query-types.js';
export * from './consumer-types.js';
export * from './config-types.js';
export * from './webhook-types.js';
export * from './partitioner-types.js';
export * from './pattern-types.js';
export * from './dlq-types.js';
export * from './schema-registry-types.js';
//# sourceMappingURL=index.d.ts.map