/**
 * Kafka Wire Protocol Module
 *
 * Provides translation between Kafka binary protocol and KafkaLake HTTP API,
 * as well as TCP server infrastructure for the Kafka wire protocol proxy.
 *
 * @module wire-protocol
 *
 * @example Using the translator
 * ```typescript
 * import { createTranslator, KafkaApiKey } from '@dotdo/kafkalake/wire-protocol'
 *
 * const translator = createTranslator({
 *   endpoint: 'https://kafkalake.example.com',
 *   brokerHost: 'localhost',
 *   brokerPort: 9092,
 * })
 *
 * // Handle a Kafka produce request
 * const response = await translator.handleProduce({
 *   acks: 1,
 *   timeoutMs: 5000,
 *   topics: [{
 *     name: 'my-topic',
 *     partitions: [{
 *       index: 0,
 *       records: [{ value: new TextEncoder().encode('hello') }]
 *     }]
 *   }]
 * })
 * ```
 */
export { createServer, main, SocketStateManager, type TcpServer, type TcpServerOptions, type TlsOptions, type BackpressureConfig, type BufferPoolConfig, type ShutdownConfig, type ConnectionStats, type BufferPoolStats, type MessageHandler, } from './tcp-server.js';
export { KafkaProtocolTranslator, createTranslator, KafkaApiKey, KafkaErrorCode, SUPPORTED_API_VERSIONS, isApiSupported, getApiVersionRange, mapKafkaLakeErrorToKafka, mapKafkaErrorToHttpStatus, type TranslatorConfig, type ApiVersionRange, type KafkaRequestHeader, type KafkaResponseHeader, type ApiVersionsRequest, type ApiVersionsResponse, type MetadataRequest, type MetadataKafkaResponse, type BrokerMetadata, type TopicMetadata, type PartitionMetadata, type ProduceKafkaRequest, type ProduceKafkaResponse, type ProduceRequestTopic, type ProduceRequestPartition, type ProduceRequestRecord, type ProduceResponseTopic, type ProduceResponsePartition, type FetchKafkaRequest, type FetchKafkaResponse, type FetchRequestTopic, type FetchRequestPartition, type FetchResponseTopic, type FetchResponsePartition, type FetchResponseRecord, type FindCoordinatorRequest, type FindCoordinatorResponse, type Coordinator, type OffsetFetchRequest, type OffsetFetchResponse, type OffsetFetchRequestTopic, type OffsetFetchRequestGroup, type OffsetFetchResponseTopic, type OffsetFetchResponsePartition, type OffsetFetchResponseGroup, type OffsetCommitRequest, type OffsetCommitResponse, type OffsetCommitRequestTopic, type OffsetCommitRequestPartition, type OffsetCommitResponseTopic, type OffsetCommitResponsePartition, } from './translator.js';
export * from './generated/index.js';
//# sourceMappingURL=index.d.ts.map