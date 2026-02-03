/**
 * Centralized configuration constants for KafkaLake.
 *
 * All magic numbers and default values are defined here to ensure:
 * - Single source of truth for configuration
 * - Easy discoverability and adjustment
 * - Override support via KafkaLakeOptions.config
 *
 * @module config
 */
import type { TimeoutConfig, DeepReadonly } from './types.js';
/**
 * Default timeout values for each operation type (in milliseconds).
 *
 * - produce: 10 seconds - fast write operations
 * - consume: 30 seconds - may involve long polling
 * - query: 60 seconds - complex queries can take time
 * - flush: 120 seconds - R2 flush with large data volumes
 * - connect: 5 seconds - initial connection/handshake
 */
export declare const DEFAULT_TIMEOUTS: Readonly<Required<TimeoutConfig>>;
/**
 * Resolve a complete timeout configuration by merging user overrides
 * with default values.
 *
 * @param userConfig - Partial timeout configuration from the user
 * @returns A fully resolved timeout configuration with all fields set
 *
 * @example
 * ```typescript
 * const timeouts = resolveTimeouts({ produce: 15000 })
 * // { produce: 15000, consume: 30000, query: 60000, flush: 120000, connect: 5000 }
 * ```
 *
 * @example No overrides
 * ```typescript
 * const timeouts = resolveTimeouts()
 * // Returns DEFAULT_TIMEOUTS
 * ```
 */
export declare function resolveTimeouts(userConfig?: TimeoutConfig): Readonly<Required<TimeoutConfig>>;
/**
 * Default configuration for KafkaLake.
 *
 * All numeric constants used throughout the codebase are centralized here.
 * These values can be overridden via `KafkaLakeOptions.config`.
 *
 * @example Using defaults
 * ```typescript
 * import { DEFAULT_CONFIG } from '@dotdo/kafkalake'
 *
 * console.log(DEFAULT_CONFIG.buffer.flushThresholdMessages) // 1000
 * console.log(DEFAULT_CONFIG.retry.maxRetries) // 3
 * ```
 *
 * @example Overriding via options
 * ```typescript
 * const client = createClient({
 *   config: {
 *     buffer: { flushThresholdMessages: 5000 },
 *     retry: { maxRetries: 5 },
 *   }
 * })
 * ```
 */
export declare const DEFAULT_CONFIG: {
    readonly buffer: {
        /** Maximum messages in buffer before WAL write (default: 1000) */
        readonly flushThresholdMessages: 1000;
        /** Interval for time-based buffer flush to WAL in ms (default: 5000) */
        readonly flushIntervalMs: 5000;
        /** Maximum buffer size in bytes before flush (default: 10MB) */
        readonly maxBufferSizeBytes: number;
    };
    readonly local: {
        /** File size threshold for auto-escalation to partitioned mode (default: 100MB) */
        readonly maxSimpleFileSizeBytes: number;
    };
    readonly streaming: {
        /** Maximum size for SSE messages in bytes (default: 1MB) */
        readonly maxSSEMessageSize: number;
        /** Heartbeat interval for SSE connections in ms (default: 30000) */
        readonly heartbeatIntervalMs: 30000;
        /** Maximum messages to send per SSE/WebSocket batch (default: 100) */
        readonly maxStreamBatchSize: 100;
        /** Polling interval for local streaming fallback in ms (default: 50) */
        readonly localPollIntervalMs: 50;
        /** Polling interval for cloud mode streaming in ms (default: 100) */
        readonly cloudPollIntervalMs: 100;
        /** Default max parse errors before throwing SSEParseError (default: 10) */
        readonly defaultMaxParseErrors: 10;
    };
    readonly retry: {
        /** Default timeout for each request in ms (default: 30000) */
        readonly defaultTimeoutMs: 30000;
        /** Maximum number of retry attempts (default: 3) */
        readonly maxRetries: 3;
        /** Base delay for exponential backoff in ms (default: 100) */
        readonly baseDelayMs: 100;
        /** Maximum delay between retries in ms (default: 10000) */
        readonly maxDelayMs: 10000;
        /** Jitter factor to prevent thundering herd (default: 0.1) */
        readonly jitterFactor: 0.1;
    };
    readonly circuitBreaker: {
        /** Number of consecutive failures to open the circuit (default: 5) */
        readonly failureThreshold: 5;
        /** Time in ms to wait before testing the circuit (default: 30000) */
        readonly resetTimeMs: 30000;
        /** Successful requests in half-open to close the circuit (default: 2) */
        readonly successThreshold: 2;
        /** Maximum circuit breakers to cache (default: 1000) */
        readonly cacheMaxSize: 1000;
        /** Time in ms after which unused cache entries are stale (default: 300000 = 5 min) */
        readonly cacheStaleTimeMs: 300000;
        /** Maximum age in ms for cache entries before eviction (default: 3600000 = 1 hour) */
        readonly cacheMaxAgeMs: 3600000;
        /** Minimum interval in ms between automatic cleanup runs (default: 60000 = 1 min) */
        readonly cacheCleanupIntervalMs: 60000;
    };
    readonly consumer: {
        /** Interval for automatic offset commits in ms (default: 5000) */
        readonly autoCommitIntervalMs: 5000;
        /** Session timeout for consumer group members in ms (default: 30000) */
        readonly sessionTimeoutMs: 30000;
        /** Heartbeat interval for consumer group members in ms (default: 3000) */
        readonly heartbeatIntervalMs: 3000;
        /** Default maximum messages per batch (default: 100) */
        readonly maxBatchSize: 100;
        /** Polling interval when waiting for new messages in ms (default: 10) */
        readonly pollIntervalMs: 10;
        /** Max wait for messages in non-streaming mode in ms (default: 100) */
        readonly maxWaitMs: 100;
        /** Consumer run loop poll interval when no messages in ms (default: 100) */
        readonly runPollIntervalMs: 100;
        /** Consecutive failures before auto-commit circuit breaker opens (default: 3) */
        readonly autoCommitCircuitBreakerThreshold: 3;
    };
    readonly webhook: {
        /** Maximum retries for webhook delivery (default: 3) */
        readonly maxRetries: 3;
        /** Initial delay for webhook retry backoff in ms (default: 1000) */
        readonly initialDelayMs: 1000;
        /** Maximum delay for webhook retry backoff in ms (default: 60000) */
        readonly maxDelayMs: 60000;
        /** Default webhook batch size (default: 100) */
        readonly defaultBatchSize: 100;
        /** Default maximum payload size in bytes (default: 1MB) */
        readonly defaultMaxPayloadBytes: number;
        /** Default webhook batch timeout in ms (default: 5000) */
        readonly defaultBatchTimeoutMs: 5000;
    };
    readonly pipeline: {
        /** Maximum messages in buffer before WAL write (default: 1000) */
        readonly bufferMaxMessages: 1000;
        /** Maximum buffer size in bytes before WAL write (default: 1MB) */
        readonly bufferMaxBytes: number;
        /** Interval for time-based buffer flush in ms (default: 1000) */
        readonly bufferFlushIntervalMs: 1000;
        /** Maximum WAL segments before R2 flush (default: 10) */
        readonly walMaxSegments: 10;
        /** Maximum WAL size in bytes before R2 flush (default: 10MB) */
        readonly walMaxBytes: number;
        /** Interval for WAL sync in ms (default: 100) */
        readonly walSyncIntervalMs: 100;
        /** Interval for time-based R2 flush in ms (default: 5000) */
        readonly r2FlushIntervalMs: 5000;
        /** Minimum messages to batch before R2 flush (default: 1) */
        readonly r2MinBatchSize: 1;
        /** Maximum pending bytes before backpressure (default: 100MB) */
        readonly maxPendingBytes: number;
        /** Threshold ratio for backpressure warning (default: 0.8) */
        readonly backpressureThreshold: 0.8;
    };
    readonly validation: {
        /** Maximum single message size in bytes (default: 1MB) */
        readonly maxMessageSize: number;
        /** Maximum batch size in bytes (default: 10MB) */
        readonly maxBatchSize: number;
        /** Maximum request body size in bytes (default: 10MB) */
        readonly maxRequestSize: number;
        /** Maximum number of messages in a batch (default: 10000) */
        readonly maxBatchCount: 10000;
    };
    readonly partition: {
        /** Time interval between automatic flush checks in ms (default: 1000) */
        readonly flushIntervalMs: 1000;
        /** Maximum number of messages in buffer before forced flush (default: 1000) */
        readonly maxBufferSize: 1000;
        /** Delay before alarm-based flush triggers in ms (default: 100) */
        readonly alarmDelayMs: 100;
        /** WAL checkpoint threshold in pages (default: 1000) */
        readonly checkpointThresholdPages: 1000;
        /** WAL auto-checkpoint page count (default: 1000) */
        readonly autocheckpoint: 1000;
        /** Default limit for find queries (default: 100) */
        readonly defaultFindLimit: 100;
    };
    readonly shareGroup: {
        /** Default acquisition timeout in ms (default: 30000) */
        readonly acquisitionTimeoutMs: 30000;
        /** Default max in-flight messages (default: 100) */
        readonly maxInflight: 100;
    };
};
/**
 * Deep partial type for nested configuration objects.
 */
type DeepPartial<T> = {
    [P in keyof T]?: T[P] extends object ? DeepPartial<T[P]> : T[P];
};
/**
 * Mutable type for the full configuration object (used internally during merge).
 */
type MutableKafkaLakeConfig = {
    -readonly [K in keyof typeof DEFAULT_CONFIG]: {
        -readonly [P in keyof typeof DEFAULT_CONFIG[K]]: typeof DEFAULT_CONFIG[K][P];
    };
};
/**
 * Type for the full configuration object.
 *
 * After resolution, configuration is deeply readonly to prevent
 * accidental mutation of shared configuration state.
 */
export type KafkaLakeConfig = DeepReadonly<typeof DEFAULT_CONFIG>;
/**
 * Type for partial configuration overrides.
 */
export type KafkaLakeConfigOverride = DeepPartial<MutableKafkaLakeConfig>;
/**
 * Resolve configuration by merging defaults with overrides.
 *
 * @param overrides - Optional partial configuration overrides
 * @returns Fully resolved configuration
 *
 * @example
 * ```typescript
 * const config = resolveConfig({
 *   retry: { maxRetries: 5 },
 *   consumer: { heartbeatIntervalMs: 5000 },
 * })
 * // config.retry.maxRetries === 5
 * // config.retry.baseDelayMs === 100 (default preserved)
 * // config.consumer.heartbeatIntervalMs === 5000
 * ```
 */
export declare function resolveConfig(overrides?: KafkaLakeConfigOverride): Readonly<KafkaLakeConfig>;
export {};
//# sourceMappingURL=config.d.ts.map