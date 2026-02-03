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

// TCP Server exports
export {
  createServer,
  main,
  SocketStateManager,
  type TcpServer,
  type TcpServerOptions,
  type TlsOptions,
  type BackpressureConfig,
  type BufferPoolConfig,
  type ShutdownConfig,
  type ConnectionStats,
  type BufferPoolStats,
  type MessageHandler,
} from './tcp-server.js'

// Protocol Translator exports
export {
  // Main translator class
  KafkaProtocolTranslator,
  createTranslator,

  // API Keys enum
  KafkaApiKey,

  // Error codes enum
  KafkaErrorCode,

  // API version support
  SUPPORTED_API_VERSIONS,
  isApiSupported,
  getApiVersionRange,

  // Error mapping utilities
  mapKafkaLakeErrorToKafka,
  mapKafkaErrorToHttpStatus,

  // Types - Config
  type TranslatorConfig,
  type TranslatorSaslConfig,
  type ApiVersionRange,

  // Types - Request/Response headers
  type KafkaRequestHeader,
  type KafkaResponseHeader,

  // Types - ApiVersions
  type ApiVersionsRequest,
  type ApiVersionsResponse,

  // Types - Metadata
  type MetadataRequest,
  type MetadataKafkaResponse,
  type BrokerMetadata,
  type TopicMetadata,
  type PartitionMetadata,

  // Types - Produce
  type ProduceKafkaRequest,
  type ProduceKafkaResponse,
  type ProduceRequestTopic,
  type ProduceRequestPartition,
  type ProduceRequestRecord,
  type ProduceResponseTopic,
  type ProduceResponsePartition,

  // Types - Fetch
  type FetchKafkaRequest,
  type FetchKafkaResponse,
  type FetchRequestTopic,
  type FetchRequestPartition,
  type FetchResponseTopic,
  type FetchResponsePartition,
  type FetchResponseRecord,

  // Types - FindCoordinator
  type FindCoordinatorRequest,
  type FindCoordinatorResponse,
  type Coordinator,

  // Types - OffsetFetch
  type OffsetFetchRequest,
  type OffsetFetchResponse,
  type OffsetFetchRequestTopic,
  type OffsetFetchRequestGroup,
  type OffsetFetchResponseTopic,
  type OffsetFetchResponsePartition,
  type OffsetFetchResponseGroup,

  // Types - OffsetCommit
  type OffsetCommitRequest,
  type OffsetCommitResponse,
  type OffsetCommitRequestTopic,
  type OffsetCommitRequestPartition,
  type OffsetCommitResponseTopic,
  type OffsetCommitResponsePartition,
} from './translator.js'

// SASL Authentication exports
export {
  SaslHandler,
  createSaslHandler,
  createAuthenticationState,
  encodePlainCredentials,
  type SaslConfig,
  type SaslMechanism,
  type SaslHandshakeRequest,
  type SaslHandshakeResponse,
  type SaslAuthenticateRequest,
  type SaslAuthenticateResponse,
  type AuthenticationState,
} from './sasl-handler.js'

// Wire Protocol Logger exports
export {
  WireProtocolLogger,
  createWireProtocolLogger,
  createRequestTimer,
  logWireProtocol,
  getApiKeyName,
  type WireProtocolLog,
  type WireProtocolLogType,
  type ConnectionEventType,
  type WireProtocolLoggerOptions,
  type RequestTimer,
} from './logger.js'

// Connection Pool exports
export {
  ConnectionPool,
  createConnectionPool,
  type ConnectionPoolOptions,
  type ConnectionPoolStats,
  type PooledConnection,
} from './connection-pool.js'

// Generated protocol types (from official Kafka message definitions)
export * from './generated/index.js'
