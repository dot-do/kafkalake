/**
 * Observability instrumentation interfaces for KafkaLake
 *
 * Provides metrics and tracing interfaces that can be implemented
 * with different backends (OpenTelemetry, Datadog, custom, etc.)
 *
 * @module observability
 *
 * @example Using custom metrics
 * ```typescript
 * import { createClient } from '@dotdo/kafkalake'
 * import { createOTelMetrics } from './my-otel-impl'
 *
 * const metrics = createOTelMetrics()
 * const client = createClient({
 *   observability: { metrics }
 * })
 * ```
 */

// =============================================================================
// Metrics Interface
// =============================================================================

/**
 * Metrics collection interface for KafkaLake instrumentation.
 *
 * Implementations can use any metrics backend (Prometheus, Datadog,
 * OpenTelemetry, etc.) to collect operational metrics.
 *
 * @example Custom implementation
 * ```typescript
 * const metrics: Metrics = {
 *   increment(name, tags) {
 *     statsd.increment(name, 1, tags)
 *   },
 *   gauge(name, value, tags) {
 *     statsd.gauge(name, value, tags)
 *   },
 *   timing(name, durationMs, tags) {
 *     statsd.timing(name, durationMs, tags)
 *   }
 * }
 * ```
 */
export interface Metrics {
  /**
   * Increment a counter metric.
   *
   * @param name - Metric name (e.g., 'kafkalake.produce.count')
   * @param tags - Optional key-value tags for dimensional metrics
   *
   * @example
   * ```typescript
   * metrics.increment('kafkalake.produce.count', { topic: 'events', partition: '0' })
   * ```
   */
  increment(name: string, tags?: Record<string, string>): void

  /**
   * Set a gauge metric to a specific value.
   *
   * @param name - Metric name (e.g., 'kafkalake.buffer.size')
   * @param value - Numeric value to set
   * @param tags - Optional key-value tags for dimensional metrics
   *
   * @example
   * ```typescript
   * metrics.gauge('kafkalake.buffer.size', 1024, { topic: 'events' })
   * ```
   */
  gauge(name: string, value: number, tags?: Record<string, string>): void

  /**
   * Record a timing/duration metric.
   *
   * @param name - Metric name (e.g., 'kafkalake.produce.latency')
   * @param durationMs - Duration in milliseconds
   * @param tags - Optional key-value tags for dimensional metrics
   *
   * @example
   * ```typescript
   * metrics.timing('kafkalake.produce.latency', 15.5, { topic: 'events' })
   * ```
   */
  timing(name: string, durationMs: number, tags?: Record<string, string>): void

  /**
   * Record a histogram value.
   *
   * @param name - Metric name (e.g., 'kafkalake.message.size')
   * @param value - Numeric value to record
   * @param tags - Optional key-value tags for dimensional metrics
   *
   * @example
   * ```typescript
   * metrics.histogram('kafkalake.message.size', 2048, { topic: 'events' })
   * ```
   */
  histogram?(name: string, value: number, tags?: Record<string, string>): void
}

// =============================================================================
// Tracing Interface
// =============================================================================

/**
 * A single span in a distributed trace.
 *
 * Spans represent a unit of work with a start time and duration.
 * They can have attributes, events, and status information.
 */
export interface Span {
  /**
   * Set an attribute on the span.
   *
   * @param key - Attribute key
   * @param value - Attribute value (string, number, or boolean)
   *
   * @example
   * ```typescript
   * span.setAttribute('topic', 'events')
   * span.setAttribute('partition', 0)
   * span.setAttribute('success', true)
   * ```
   */
  setAttribute(key: string, value: string | number | boolean): void

  /**
   * Record an event on the span.
   *
   * @param name - Event name
   * @param attributes - Optional event attributes
   *
   * @example
   * ```typescript
   * span.addEvent('message_produced', { offset: '123', partition: '0' })
   * ```
   */
  addEvent(name: string, attributes?: Record<string, string | number | boolean>): void

  /**
   * Set the span status.
   *
   * @param status - Status code ('ok', 'error', 'unset')
   * @param message - Optional status message (typically for errors)
   *
   * @example
   * ```typescript
   * span.setStatus('error', 'Failed to produce message: timeout')
   * ```
   */
  setStatus(status: 'ok' | 'error' | 'unset', message?: string): void

  /**
   * End the span and record its duration.
   *
   * @example
   * ```typescript
   * const span = tracer.startSpan('produce')
   * try {
   *   await doWork()
   *   span.setStatus('ok')
   * } catch (error) {
   *   span.setStatus('error', error.message)
   * } finally {
   *   span.end()
   * }
   * ```
   */
  end(): void
}

/**
 * Tracer interface for creating distributed traces.
 *
 * Implementations can use OpenTelemetry, Datadog APM, or any
 * other tracing backend.
 *
 * @example Using with OpenTelemetry
 * ```typescript
 * import { trace } from '@opentelemetry/api'
 *
 * const tracer: Tracer = {
 *   startSpan(name) {
 *     return trace.getTracer('kafkalake').startSpan(name)
 *   }
 * }
 * ```
 */
export interface Tracer {
  /**
   * Start a new span.
   *
   * @param name - Span name (e.g., 'kafkalake.produce', 'kafkalake.consume')
   * @param options - Optional span options
   * @returns A new span that must be ended with `span.end()`
   *
   * @example
   * ```typescript
   * const span = tracer.startSpan('kafkalake.produce')
   * span.setAttribute('topic', 'events')
   * // ... do work
   * span.end()
   * ```
   */
  startSpan(name: string, options?: SpanOptions): Span
}

/**
 * Options for creating a span.
 */
export interface SpanOptions {
  /** Initial attributes for the span */
  attributes?: Record<string, string | number | boolean>
  /** Kind of span (client, server, producer, consumer, internal) */
  kind?: 'client' | 'server' | 'producer' | 'consumer' | 'internal'
}

// =============================================================================
// Observability Configuration
// =============================================================================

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

// =============================================================================
// Metric Names (Constants)
// =============================================================================

/**
 * Standard metric names used by KafkaLake.
 *
 * These constants ensure consistent metric naming across the codebase
 * and make it easier to configure dashboards and alerts.
 */
export const METRIC_NAMES = {
  // Produce metrics
  /** Counter: Number of messages produced */
  PRODUCE_COUNT: 'kafkalake.produce.count',
  /** Timer: Produce operation latency in milliseconds */
  PRODUCE_LATENCY: 'kafkalake.produce.latency',
  /** Counter: Number of produce errors */
  PRODUCE_ERRORS: 'kafkalake.produce.errors',
  /** Histogram: Size of produced messages in bytes */
  PRODUCE_MESSAGE_SIZE: 'kafkalake.produce.message_size',

  // Consume metrics
  /** Counter: Number of messages consumed */
  CONSUME_COUNT: 'kafkalake.consume.count',
  /** Timer: Consume fetch latency in milliseconds */
  CONSUME_LATENCY: 'kafkalake.consume.latency',
  /** Counter: Number of consume errors */
  CONSUME_ERRORS: 'kafkalake.consume.errors',
  /** Gauge: Consumer lag (messages behind) */
  CONSUME_LAG: 'kafkalake.consume.lag',

  // Buffer metrics
  /** Gauge: Number of messages in buffer */
  BUFFER_SIZE: 'kafkalake.buffer.size',
  /** Gauge: Buffer size in bytes */
  BUFFER_BYTES: 'kafkalake.buffer.bytes',

  // Flush metrics
  /** Counter: Number of flush operations */
  FLUSH_COUNT: 'kafkalake.flush.count',
  /** Timer: Flush operation latency */
  FLUSH_LATENCY: 'kafkalake.flush.latency',
  /** Histogram: Bytes written per flush */
  FLUSH_BYTES: 'kafkalake.flush.bytes',
  /** Counter: Number of flush errors */
  FLUSH_ERRORS: 'kafkalake.flush.errors',

  // Circuit breaker metrics
  /** Counter: Circuit breaker state changes */
  CIRCUIT_BREAKER_STATE_CHANGE: 'kafkalake.circuit_breaker.state_change',
  /** Gauge: Current circuit breaker state (0=closed, 1=half-open, 2=open) */
  CIRCUIT_BREAKER_STATE: 'kafkalake.circuit_breaker.state',
  /** Counter: Number of requests rejected by open circuit */
  CIRCUIT_BREAKER_REJECTED: 'kafkalake.circuit_breaker.rejected',

  // Query metrics
  /** Counter: Number of find queries */
  FIND_COUNT: 'kafkalake.find.count',
  /** Timer: Find query latency */
  FIND_LATENCY: 'kafkalake.find.latency',

  // Partition metrics
  /** Gauge: High watermark offset */
  PARTITION_HIGH_WATERMARK: 'kafkalake.partition.high_watermark',
  /** Gauge: Low watermark offset */
  PARTITION_LOW_WATERMARK: 'kafkalake.partition.low_watermark',
} as const

/**
 * Standard span names used by KafkaLake.
 */
export const SPAN_NAMES = {
  /** Produce operation span */
  PRODUCE: 'kafkalake.produce',
  /** Batch produce operation span */
  PRODUCE_BATCH: 'kafkalake.produce_batch',
  /** Consume operation span */
  CONSUME: 'kafkalake.consume',
  /** Find query span */
  FIND: 'kafkalake.find',
  /** SQL query span */
  SQL_QUERY: 'kafkalake.sql_query',
  /** Flush operation span */
  FLUSH: 'kafkalake.flush',
  /** WAL write span */
  WAL_WRITE: 'kafkalake.wal_write',
} as const

// =============================================================================
// Re-exports
// =============================================================================

export { noopMetrics, noopTracer, noopSpan } from './noop.js'
export {
  InstrumentedCircuitBreaker,
  getInstrumentedPartitionCircuitBreaker,
  getInstrumentedRemoteCircuitBreaker,
  resetAllInstrumentedCircuitBreakers,
} from './instrumented-circuit-breaker.js'
