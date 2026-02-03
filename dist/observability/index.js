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
};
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
};
// =============================================================================
// Re-exports
// =============================================================================
export { noopMetrics, noopTracer, noopSpan } from './noop.js';
export { InstrumentedCircuitBreaker, getInstrumentedPartitionCircuitBreaker, getInstrumentedRemoteCircuitBreaker, resetAllInstrumentedCircuitBreakers, } from './instrumented-circuit-breaker.js';
//# sourceMappingURL=index.js.map