/**
 * Configuration, infrastructure, and topic types for KafkaLake
 */

import type { KafkaLakeMessage } from './message-types.js'
import type { Serializer, Deserializer } from './serde-types.js'
import type { QueryFilter, FindOptions } from './query-types.js'
import type { ConsumerConfig } from './consumer-types.js'
import type { Partitioner } from './partitioner-types.js'
import type { SchemaRegistryConfig } from './schema-registry-types.js'
import type { InterceptorChain } from '../interceptor/index.js'
import type { CompressionConfig } from '../compression/index.js'

/**
 * Topic configuration
 */
export interface TopicConfig {
  /** Topic name */
  name: string
  /** Number of partitions (default: 1) */
  partitions?: number
  /** Replication factor (ignored in local mode) */
  replicationFactor?: number
  /** Retention period in ms */
  retentionMs?: number
  /**
   * Cleanup policy for the topic:
   * - 'delete': Remove old segments based on retention time/size
   * - 'compact': Keep only the latest value per key
   * - 'compact,delete': Apply both compaction and deletion
   */
  cleanupPolicy?: 'delete' | 'compact' | 'compact,delete'
  /**
   * Minimum interval between compaction runs in ms.
   * Only relevant when cleanupPolicy includes 'compact'.
   */
  compactionIntervalMs?: number
}

/**
 * Result of a topic compaction operation
 */
export interface CompactionResult {
  /** Number of messages removed during compaction */
  messagesRemoved: number
  /** Space reclaimed in bytes (estimated) */
  spaceReclaimed: number
  /** Number of unique keys retained */
  uniqueKeysRetained: number
  /** Time taken for compaction in ms */
  durationMs: number
  /** Timestamp of the compaction */
  completedAt: number
}

/**
 * Partition configuration for topic creation
 */
export interface PartitionConfig {
  /** Number of partitions */
  partitions: number
}

/**
 * Topic metadata including partition info
 */
export interface TopicMetadata {
  /** Topic name */
  name: string
  /** Number of partitions */
  partitionCount: number
  /** Partition metadata */
  partitions: PartitionMetadata[]
}

/**
 * Partition metadata
 */
interface PartitionMetadata {
  /** Partition ID */
  partition: number
  /** High watermark (next offset to assign) */
  highWatermark: bigint
  /** Low watermark (earliest available offset) */
  lowWatermark: bigint
}

/**
 * Partition state stored in Durable Object
 */
export interface PartitionState {
  /** Topic name */
  topic: string
  /** Partition ID */
  partition: number
  /** Current high watermark (next offset to assign) */
  highWatermark: bigint
  /** Low watermark (earliest available offset) */
  lowWatermark: bigint
  /** Buffered messages pending flush */
  buffer: KafkaLakeMessage[]
  /** Last flush timestamp */
  lastFlushAt: number
}

/**
 * Storage backend interface
 */
export interface StorageBackend {
  /** Read messages from storage */
  read(topic: string, partition: number, startOffset: bigint, maxMessages: number): Promise<KafkaLakeMessage[]>
  /** Write messages to storage */
  write(topic: string, partition: number, messages: KafkaLakeMessage[]): Promise<void>
  /** Get partition metadata */
  getMetadata(topic: string, partition: number): Promise<{ lowWatermark: bigint; highWatermark: bigint }>
}

/**
 * Cloudflare Service Binding Fetcher interface.
 *
 * This interface is compatible with Cloudflare's Fetcher type used for
 * Service Bindings (worker-to-worker communication).
 *
 * @example Using with Service Binding
 * ```typescript
 * // In wrangler.toml:
 * // [[services]]
 * // binding = "KAFKALAKE"
 * // service = "kafkalake-worker"
 *
 * // In your worker:
 * const client = new KafkaLakeClient({
 *   endpoint: 'http://kafkalake',
 *   serviceFetcher: env.KAFKALAKE,
 * })
 * ```
 */
export interface ServiceFetcher {
  /** Fetch a resource using the service binding */
  fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>
}

/**
 * Metrics collection interface for observability.
 *
 * Implementations can use any metrics backend (Prometheus, Datadog,
 * OpenTelemetry, etc.) to collect operational metrics.
 */
export interface Metrics {
  /** Increment a counter metric */
  increment(name: string, tags?: Record<string, string>): void
  /** Set a gauge metric to a specific value */
  gauge(name: string, value: number, tags?: Record<string, string>): void
  /** Record a timing/duration metric in milliseconds */
  timing(name: string, durationMs: number, tags?: Record<string, string>): void
  /** Record a histogram value (optional) */
  histogram?(name: string, value: number, tags?: Record<string, string>): void
}

/**
 * A single span in a distributed trace.
 */
export interface Span {
  /** Set an attribute on the span */
  setAttribute(key: string, value: string | number | boolean): void
  /** Record an event on the span */
  addEvent(name: string, attributes?: Record<string, string | number | boolean>): void
  /** Set the span status */
  setStatus(status: 'ok' | 'error' | 'unset', message?: string): void
  /** End the span and record its duration */
  end(): void
}

/**
 * Tracer interface for creating distributed traces.
 */
export interface Tracer {
  /** Start a new span */
  startSpan(name: string, options?: { attributes?: Record<string, string | number | boolean>; kind?: string }): Span
}

/**
 * Configuration for observability instrumentation.
 *
 * Pass this to KafkaLakeOptions to enable metrics and tracing.
 *
 * @example Enable metrics
 * ```typescript
 * const client = createClient({
 *   observability: {
 *     metrics: myMetricsImplementation,
 *   }
 * })
 * ```
 *
 * @example Enable both metrics and tracing
 * ```typescript
 * const client = createClient({
 *   observability: {
 *     metrics: prometheusMetrics,
 *     tracer: openTelemetryTracer,
 *   }
 * })
 * ```
 */
export interface ObservabilityConfig {
  /** Metrics implementation (default: no-op) */
  metrics?: Metrics
  /** Tracer implementation (default: no-op) */
  tracer?: Tracer
}

/**
 * Structured logging interface for KafkaLake.
 *
 * Implementations can use any logging backend (pino, winston, console, etc.)
 * to collect operational logs from the library.
 *
 * The library defaults to a no-op logger (silent) unless explicitly configured.
 *
 * @example Custom pino implementation
 * ```typescript
 * const logger: Logger = {
 *   debug(msg, ctx) { pino.debug(ctx, msg) },
 *   info(msg, ctx) { pino.info(ctx, msg) },
 *   warn(msg, ctx) { pino.warn(ctx, msg) },
 *   error(msg, err, ctx) { pino.error({ err, ...ctx }, msg) },
 * }
 * ```
 */
export interface Logger {
  /** Log a debug message */
  debug(message: string, context?: Record<string, unknown>): void
  /** Log an informational message */
  info(message: string, context?: Record<string, unknown>): void
  /** Log a warning message */
  warn(message: string, context?: Record<string, unknown>): void
  /** Log an error message */
  error(message: string, error?: unknown, context?: Record<string, unknown>): void
}

/**
 * Per-operation timeout configuration.
 *
 * Allows fine-grained control over timeouts for different operation types.
 * Each value is in milliseconds. If not specified, defaults are used.
 *
 * @example Custom timeouts for high-latency environments
 * ```typescript
 * const client = createClient({
 *   timeouts: {
 *     produce: 15000,   // 15 seconds for produce
 *     consume: 60000,   // 60 seconds for consume (long polling)
 *     query: 120000,    // 2 minutes for complex queries
 *     flush: 180000,    // 3 minutes for R2 flush
 *     connect: 10000,   // 10 seconds for connection setup
 *   }
 * })
 * ```
 *
 * @example Override only specific timeouts
 * ```typescript
 * const client = createClient({
 *   timeouts: {
 *     query: 120000,    // Only override query timeout
 *   }
 * })
 * ```
 */
export interface TimeoutConfig {
  /** Timeout for produce operations in ms (default: 10000) */
  produce?: number
  /** Timeout for consume operations in ms (default: 30000) */
  consume?: number
  /** Timeout for query/find operations in ms (default: 60000) */
  query?: number
  /** Timeout for R2 flush operations in ms (default: 120000) */
  flush?: number
  /** Timeout for connection setup in ms (default: 5000) */
  connect?: number
}

/**
 * KafkaLake client options
 */
export interface KafkaLakeOptions {
  /** Local mode: path to .kafkalake directory */
  localPath?: string
  /** Cloud mode: Cloudflare bindings */
  bindings?: {
    BUCKET: R2Bucket
    PARTITION: DurableObjectNamespace
    CONSUMER_GROUP: DurableObjectNamespace
  }
  /** API endpoint for remote mode */
  endpoint?: string
  /** API key for authentication */
  apiKey?: string
  /**
   * Service Binding Fetcher for worker-to-worker communication.
   *
   * When provided, the client will use this fetcher instead of the global fetch
   * for all remote API calls. This enables efficient worker-to-worker communication
   * without going through external HTTP.
   *
   * @example
   * ```typescript
   * // Use a Cloudflare Service Binding
   * const client = new KafkaLakeClient({
   *   endpoint: 'http://kafkalake-service',
   *   serviceFetcher: env.KAFKALAKE_SERVICE,
   * })
   * ```
   */
  serviceFetcher?: ServiceFetcher
  /**
   * Observability configuration for metrics and tracing.
   *
   * @example Enable metrics
   * ```typescript
   * const client = createClient({
   *   observability: {
   *     metrics: myPrometheusMetrics,
   *   }
   * })
   * ```
   */
  observability?: ObservabilityConfig
  /**
   * Per-operation timeout configuration.
   *
   * Allows fine-grained control over timeouts for different operation types.
   * Any unspecified timeouts will use defaults.
   *
   * @example
   * ```typescript
   * const client = createClient({
   *   timeouts: {
   *     produce: 15000,
   *     query: 120000,
   *   }
   * })
   * ```
   */
  timeouts?: TimeoutConfig
  /**
   * Structured logger for KafkaLake internal operations.
   *
   * By default, KafkaLake uses a no-op logger (silent). Pass a logger
   * implementation to receive debug, info, warn, and error messages.
   *
   * @example Enable console logging
   * ```typescript
   * import { createClient, consoleLogger } from '@dotdo/kafkalake'
   *
   * const client = createClient({ logger: consoleLogger })
   * ```
   *
   * @example Use a custom logger
   * ```typescript
   * const client = createClient({
   *   logger: {
   *     debug(msg, ctx) { myLogger.debug(msg, ctx) },
   *     info(msg, ctx) { myLogger.info(msg, ctx) },
   *     warn(msg, ctx) { myLogger.warn(msg, ctx) },
   *     error(msg, err, ctx) { myLogger.error(msg, err, ctx) },
   *   }
   * })
   * ```
   */
  logger?: Logger
  /**
   * Configuration overrides for KafkaLake internal defaults.
   *
   * Allows fine-grained control over buffer sizes, retry policies,
   * consumer settings, and other operational parameters. Any unspecified
   * values will use their defaults from DEFAULT_CONFIG.
   *
   * @example Override buffer and retry settings
   * ```typescript
   * const client = createClient({
   *   config: {
   *     buffer: { flushThresholdMessages: 5000 },
   *     retry: { maxRetries: 5, baseDelayMs: 200 },
   *   }
   * })
   * ```
   */
  config?: import('../config.js').KafkaLakeConfigOverride
  /**
   * Custom partitioner for controlling message-to-partition routing.
   *
   * By default, KafkaLake uses hash-based partitioning for keyed messages
   * and round-robin for keyless messages. Provide a custom partitioner to
   * override this behavior.
   *
   * @example Use round-robin for all messages
   * ```typescript
   * import { createClient, roundRobinPartitioner } from '@dotdo/kafkalake'
   *
   * const client = createClient({
   *   partitioner: roundRobinPartitioner(),
   * })
   * ```
   *
   * @example Custom partitioner
   * ```typescript
   * const client = createClient({
   *   partitioner: {
   *     partition(key, partitionCount) {
   *       if (key === undefined) return -1
   *       return String(key).startsWith('vip') ? 0 : 1
   *     }
   *   }
   * })
   * ```
   */
  partitioner?: Partitioner
  /**
   * Interceptor chain for cross-cutting concerns.
   *
   * Allows hooking into produce and consume operations for logging,
   * metrics, validation, header injection, message transformation, etc.
   *
   * Interceptors execute in registration order for "before" hooks
   * and in reverse order for "after" hooks (LIFO middleware pattern).
   *
   * @example
   * ```typescript
   * import { InterceptorChain } from '@dotdo/kafkalake'
   *
   * const chain = new InterceptorChain()
   *   .addProduceInterceptor({
   *     async beforeProduce(ctx) {
   *       ctx.headers = { ...ctx.headers, 'x-trace-id': generateTraceId() }
   *       return ctx
   *     },
   *     async afterProduce(ctx, result) {
   *       metrics.increment('messages.produced', { topic: ctx.topic })
   *     }
   *   })
   *   .addConsumeInterceptor({
   *     async afterConsume(ctx) {
   *       metrics.increment('messages.consumed', { topic: ctx.topic })
   *     }
   *   })
   *
   * const client = createClient({ interceptors: chain })
   * ```
   */
  interceptors?: InterceptorChain
  /**
   * Custom serializer for message values.
   *
   * When provided, the serializer's `serialize()` method is called on message
   * values before they are stored. If the serializer has a `contentType`,
   * it is automatically added to message headers.
   *
   * By default, KafkaLake stores values as-is (passthrough to Parquet/JSON).
   *
   * @example Use JSON SerDe (explicit)
   * ```typescript
   * import { createClient, jsonSerDe } from '@dotdo/kafkalake'
   *
   * const client = createClient({
   *   serializer: jsonSerDe,
   *   deserializer: jsonSerDe,
   * })
   * ```
   *
   * @example Use a custom binary serializer
   * ```typescript
   * const client = createClient({
   *   serializer: {
   *     serialize(value) { return myEncode(value) },
   *     contentType: 'application/x-myformat',
   *   },
   * })
   * ```
   */
  serializer?: Serializer
  /**
   * Custom deserializer for message values.
   *
   * When provided, the deserializer's `deserialize()` method is called on
   * raw message values when consuming or querying messages.
   *
   * By default, KafkaLake returns values as-is from storage.
   *
   * @example Use JSON SerDe (explicit)
   * ```typescript
   * import { createClient, jsonSerDe } from '@dotdo/kafkalake'
   *
   * const client = createClient({
   *   serializer: jsonSerDe,
   *   deserializer: jsonSerDe,
   * })
   * ```
   */
  deserializer?: Deserializer
  /**
   * Optional Iceberg catalog configuration for topic management.
   *
   * When provided, KafkaLake topics are registered as Iceberg tables,
   * enabling time travel queries, schema evolution, and integration with
   * other Iceberg-compatible tools (Spark, Trino, DuckDB).
   *
   * Requires `@dotdo/iceberg` as a peer dependency.
   *
   * @example Filesystem catalog
   * ```typescript
   * const client = createClient({
   *   icebergCatalog: {
   *     type: 'filesystem',
   *     warehouse: './warehouse',
   *   }
   * })
   * ```
   *
   * @example REST catalog (iceberg.do)
   * ```typescript
   * const client = createClient({
   *   icebergCatalog: {
   *     type: 'rest',
   *     uri: 'https://iceberg.do/v1',
   *     token: 'your-oauth-token',
   *     namespace: ['my-app', 'topics'],
   *   }
   * })
   * ```
   */
  icebergCatalog?: IcebergCatalogConfig
  /**
   * Optional schema registry for validating message schemas on produce.
   *
   * When configured, the produce path validates message values against
   * registered schemas. Use `InMemorySchemaRegistry` for local development
   * or implement the `SchemaRegistry` interface for a remote registry.
   *
   * @example Validate messages against JSON Schema
   * ```typescript
   * import { createClient, InMemorySchemaRegistry } from '@dotdo/kafkalake'
   *
   * const registry = new InMemorySchemaRegistry()
   * await registry.register('orders-value', {
   *   type: 'object',
   *   properties: {
   *     orderId: { type: 'string' },
   *     amount: { type: 'number' },
   *   },
   *   required: ['orderId', 'amount'],
   * })
   *
   * const client = createClient({
   *   schemaRegistry: { registry },
   * })
   * ```
   */
  schemaRegistry?: SchemaRegistryConfig
  /**
   * Compression configuration for Parquet writes.
   *
   * Controls which compression codec is used when writing Parquet files.
   * When not specified, data is stored uncompressed.
   *
   * Built-in codecs: `noneCodec`, `snappyCodec` (stub), `gzipCodec` (stub).
   * Provide a custom `CompressionCodec` implementation for other algorithms.
   *
   * @example Use gzip compression
   * ```typescript
   * import { createClient, gzipCodec } from '@dotdo/kafkalake'
   *
   * const client = createClient({
   *   compression: { codec: gzipCodec }
   * })
   * ```
   */
  compression?: CompressionConfig
}

/**
 * Configuration for optional Iceberg catalog integration.
 *
 * Enables Apache Iceberg table format support for KafkaLake topics,
 * providing time travel, schema evolution, and tool interoperability.
 */
export interface IcebergCatalogConfig {
  /**
   * Catalog type
   * - 'filesystem': Local or S3/R2 filesystem-based catalog
   * - 'memory': In-memory catalog (for testing)
   * - 'rest': REST catalog (e.g., iceberg.do, Tabular)
   * - 'r2': Cloudflare R2 Data Catalog
   * @default 'filesystem'
   */
  type?: 'filesystem' | 'memory' | 'rest' | 'r2'

  /**
   * Catalog name for identification
   * @default 'kafkalake'
   */
  name?: string

  /**
   * Warehouse location (base path for table data)
   * Used for filesystem catalogs.
   */
  warehouse?: string

  /**
   * REST catalog URI
   * Used for REST-based catalogs (e.g., iceberg.do service)
   */
  uri?: string

  /**
   * Authentication credential
   */
  credential?: string

  /**
   * OAuth2 token for authentication
   */
  token?: string

  /**
   * Namespace for KafkaLake topics in the catalog
   * @default ['kafkalake']
   */
  namespace?: string[]

  /**
   * Default table properties applied to all topic tables
   */
  defaultProperties?: Record<string, string>

  /**
   * Enable automatic table creation for new topics
   * @default true
   */
  autoCreateTables?: boolean

  /**
   * Enable automatic snapshot creation on flush
   * @default true
   */
  autoSnapshot?: boolean

  /**
   * Snapshot retention policy
   */
  retentionPolicy?: {
    /** Maximum age of snapshots to keep (ms) */
    maxSnapshotAgeMs?: number
    /** Minimum number of snapshots to keep */
    minSnapshotsToKeep?: number
  }
}

/**
 * Options for real-time streaming via Server-Sent Events (SSE).
 *
 * Enables real-time message consumption with filtering and error handling.
 * Use with `topic.stream()` for live data feeds.
 *
 * @example Basic streaming from beginning
 * ```typescript
 * const options: StreamOptions = {
 *   offset: 0n,      // start from beginning
 *   follow: false    // stop when caught up
 * }
 *
 * for await (const msg of topic.stream(options)) {
 *   console.log(msg._value)
 * }
 * ```
 *
 * @example Follow mode (like tail -f)
 * ```typescript
 * const options: StreamOptions = {
 *   follow: true  // wait for new messages after catching up
 * }
 *
 * // This never ends - continuously receives new messages
 * for await (const msg of topic.stream(options)) {
 *   await handleRealTimeMessage(msg)
 * }
 * ```
 *
 * @example Filtered streaming
 * ```typescript
 * const options: StreamOptions = {
 *   filter: {
 *     type: 'error',
 *     severity: { $gte: 3 }
 *   },
 *   follow: true
 * }
 *
 * // Only receive error messages with severity >= 3
 * for await (const msg of topic.stream(options)) {
 *   await alertOnError(msg)
 * }
 * ```
 *
 * @example Error handling configuration
 * ```typescript
 * const options: StreamOptions = {
 *   follow: true,
 *   maxParseErrors: 5,          // fail after 5 parse errors
 *   resetErrorCountAfter: 100,  // reset count after 100 successes
 *   onSSEError: (error, rawData) => {
 *     console.error('SSE parse error:', error.message)
 *     console.error('Raw data:', rawData)
 *     // Log to monitoring system
 *   }
 * }
 * ```
 *
 * @example Resume from specific offset
 * ```typescript
 * // Store last processed offset
 * let lastOffset = await loadCheckpoint()
 *
 * const options: StreamOptions = {
 *   offset: lastOffset + 1n,  // resume from next message
 *   follow: true
 * }
 *
 * for await (const msg of topic.stream(options)) {
 *   await process(msg)
 *   lastOffset = msg._offset
 *   await saveCheckpoint(lastOffset)
 * }
 * ```
 */
export interface StreamOptions {
  /** Starting offset (default: 0 for beginning, or latest if follow is true) */
  offset?: bigint
  /** MongoDB-style filter for messages */
  filter?: QueryFilter
  /** Whether to receive only new messages (default: false = start from offset) */
  follow?: boolean
  /**
   * Callback invoked when SSE message parsing fails.
   * Allows handling parse errors without silent data loss.
   * If not provided, parse errors are counted toward maxParseErrors threshold.
   */
  onSSEError?: (error: Error, rawData: string) => void
  /**
   * Maximum number of parse errors allowed before throwing SSEParseError.
   * Prevents infinite silent data loss from malformed messages.
   * Default: 10
   */
  maxParseErrors?: number
  /**
   * Number of consecutive successful parses after which the error count resets.
   * Allows recovery from temporary data corruption.
   * Default: undefined (error count never resets)
   */
  resetErrorCountAfter?: number
  /**
   * Time in milliseconds after which the error count resets if no new errors occur.
   * Allows recovery from temporary issues without requiring consecutive successes.
   * Default: undefined (error count never resets based on time)
   * Example: 60000 (60 seconds) - if no errors in the last 60 seconds, reset count
   */
  errorResetIntervalMs?: number
  /**
   * Connection timeout for the initial SSE fetch in milliseconds.
   * If the connection is not established within this time, the connection will be aborted
   * and reconnection will be attempted if enabled.
   * Default: 30000 (30 seconds)
   */
  connectionTimeoutMs?: number
  /**
   * Maximum number of reconnection attempts when the SSE connection drops.
   * Set to 0 to disable automatic reconnection.
   * Default: 3
   */
  maxReconnectAttempts?: number
  /**
   * Callback invoked when the SSE connection is dropped and reconnection is attempted.
   * Provides visibility into reconnection attempts for logging/monitoring.
   */
  onReconnect?: (attempt: number, maxAttempts: number, error: Error) => void
}

/**
 * Configuration for request coalescing on high-frequency produce calls.
 *
 * When enabled, individual produce() calls are batched together within a time
 * window and flushed as a single produceMany() call to reduce DO round-trips.
 *
 * Flush is triggered by whichever condition is met first:
 * - The batch reaches `maxBatchSize` messages
 * - `maxWaitMs` milliseconds have elapsed since the first buffered message
 *
 * @example Basic coalescer config
 * ```typescript
 * const client = createClient({
 *   coalescer: {
 *     maxBatchSize: 100,
 *     maxWaitMs: 50,
 *   }
 * })
 * ```
 *
 * @example High-throughput config
 * ```typescript
 * const client = createClient({
 *   coalescer: {
 *     maxBatchSize: 500,
 *     maxWaitMs: 10,
 *   }
 * })
 * ```
 */
export interface CoalescerConfig {
  /**
   * Maximum number of messages to buffer before flushing.
   * When the buffer reaches this size, a flush is triggered immediately.
   * @default 100
   */
  maxBatchSize?: number
  /**
   * Maximum time in milliseconds to wait before flushing the buffer.
   * The timer starts when the first message is added to an empty buffer.
   * @default 50
   */
  maxWaitMs?: number
}

/**
 * Topic handle for fluent API.
 *
 * Provides type-safe access to topic operations including producing,
 * consuming, querying, and streaming messages.
 *
 * @typeParam T - The type of message payloads. Defaults to `unknown`.
 *
 * @example Creating a typed topic handle
 * ```typescript
 * interface OrderEvent {
 *   orderId: string
 *   customerId: string
 *   amount: number
 *   status: 'pending' | 'completed'
 * }
 *
 * const orders = kafka.topic<OrderEvent>('orders')
 * ```
 *
 * @example Producing messages
 * ```typescript
 * // Single message
 * const { offset, partition } = await orders.produce({
 *   orderId: 'ord-123',
 *   customerId: 'cust-456',
 *   amount: 99.99,
 *   status: 'pending'
 * }, 'cust-456')  // optional key for partitioning
 *
 * // Multiple messages
 * const results = await orders.produceMany([
 *   { value: { orderId: 'ord-124', ... }, key: 'cust-456' },
 *   { value: { orderId: 'ord-125', ... }, key: 'cust-789' }
 * ])
 * ```
 *
 * @example Querying messages
 * ```typescript
 * // Find all matching messages
 * for await (const msg of orders.find({ status: 'pending' })) {
 *   console.log(msg._value.orderId)
 * }
 *
 * // Find one message
 * const order = await orders.findOne({ orderId: 'ord-123' })
 *
 * // Count messages
 * const pendingCount = await orders.count({ status: 'pending' })
 * ```
 *
 * @example Consuming with consumer groups
 * ```typescript
 * for await (const msg of orders.consume({
 *   groupId: 'order-processor',
 *   fromBeginning: true
 * })) {
 *   await processOrder(msg._value)
 * }
 * ```
 *
 * @example Real-time streaming
 * ```typescript
 * // Stream new messages as they arrive
 * for await (const msg of orders.stream({ follow: true })) {
 *   console.log('New order:', msg._value.orderId)
 * }
 *
 * // Tail like tail -f
 * for await (const msg of orders.tail({ follow: true })) {
 *   console.log(msg)
 * }
 * ```
 */
export interface Topic<T = unknown> {
  /** Topic name */
  readonly name: string
  /** Produce a single message */
  produce(value: T, key?: string): Promise<{ offset: bigint; partition: number }>
  /** Produce multiple messages */
  produceMany(messages: import('./message-types.js').ProduceMessage<T>[]): Promise<{ offsets: bigint[]; partition: number }[]>
  /** Find messages matching filter */
  find(filter?: QueryFilter, options?: FindOptions): AsyncIterable<KafkaLakeMessage<T>>
  /** Find a single message */
  findOne(filter?: QueryFilter): Promise<KafkaLakeMessage<T> | null>
  /** Count messages matching filter */
  count(filter?: QueryFilter): Promise<number>
  /** Consume messages as stream */
  consume(config?: Partial<ConsumerConfig>): AsyncIterable<KafkaLakeMessage<T>>
  /** Tail the topic (like tail -f) */
  tail(options?: { follow?: boolean }): AsyncIterable<KafkaLakeMessage<T>>
  /** Stream messages in real-time via SSE (when available) */
  stream(options?: StreamOptions): AsyncIterable<KafkaLakeMessage<T>>
}
