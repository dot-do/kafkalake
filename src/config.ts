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

import type { TimeoutConfig, DeepReadonly } from './types.js'

// =============================================================================
// Default Timeouts (per-operation)
// =============================================================================

/**
 * Default timeout values for each operation type (in milliseconds).
 *
 * - produce: 10 seconds - fast write operations
 * - consume: 30 seconds - may involve long polling
 * - query: 60 seconds - complex queries can take time
 * - flush: 120 seconds - R2 flush with large data volumes
 * - connect: 5 seconds - initial connection/handshake
 */
export const DEFAULT_TIMEOUTS: Readonly<Required<TimeoutConfig>> = {
  produce: 10_000,
  consume: 30_000,
  query: 60_000,
  flush: 120_000,
  connect: 5_000,
} as const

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
export function resolveTimeouts(userConfig?: TimeoutConfig): Readonly<Required<TimeoutConfig>> {
  if (!userConfig) {
    return { ...DEFAULT_TIMEOUTS }
  }

  return Object.freeze({
    produce: userConfig.produce ?? DEFAULT_TIMEOUTS.produce,
    consume: userConfig.consume ?? DEFAULT_TIMEOUTS.consume,
    query: userConfig.query ?? DEFAULT_TIMEOUTS.query,
    flush: userConfig.flush ?? DEFAULT_TIMEOUTS.flush,
    connect: userConfig.connect ?? DEFAULT_TIMEOUTS.connect,
  })
}

// =============================================================================
// Centralized Default Configuration
// =============================================================================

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
export const DEFAULT_CONFIG = {
  buffer: {
    /** Maximum messages in buffer before WAL write (default: 1000) */
    flushThresholdMessages: 1000,
    /** Interval for time-based buffer flush to WAL in ms (default: 5000) */
    flushIntervalMs: 5000,
    /** Maximum buffer size in bytes before flush (default: 10MB) */
    maxBufferSizeBytes: 10 * 1024 * 1024,
  },
  local: {
    /** File size threshold for auto-escalation to partitioned mode (default: 100MB) */
    maxSimpleFileSizeBytes: 100 * 1024 * 1024,
  },
  streaming: {
    /** Maximum size for SSE messages in bytes (default: 1MB) */
    maxSSEMessageSize: 1024 * 1024,
    /** Heartbeat interval for SSE connections in ms (default: 30000) */
    heartbeatIntervalMs: 30000,
    /** Maximum messages to send per SSE/WebSocket batch (default: 100) */
    maxStreamBatchSize: 100,
    /** Polling interval for local streaming fallback in ms (default: 50) */
    localPollIntervalMs: 50,
    /** Polling interval for cloud mode streaming in ms (default: 100) */
    cloudPollIntervalMs: 100,
    /** Default max parse errors before throwing SSEParseError (default: 10) */
    defaultMaxParseErrors: 10,
    /** Connection timeout for SSE connections in ms (default: 30000) */
    connectionTimeoutMs: 30_000,
    /** Maximum reconnect attempts for dropped SSE connections (default: 3) */
    maxReconnectAttempts: 3,
    /** Base delay for reconnection backoff in ms (default: 1000) */
    reconnectBaseDelayMs: 1000,
    /** Maximum delay for reconnection backoff in ms (default: 30000) */
    reconnectMaxDelayMs: 30_000,
  },
  retry: {
    /** Default timeout for each request in ms (default: 30000) */
    defaultTimeoutMs: 30000,
    /** Maximum number of retry attempts (default: 3) */
    maxRetries: 3,
    /** Base delay for exponential backoff in ms (default: 100) */
    baseDelayMs: 100,
    /** Maximum delay between retries in ms (default: 10000) */
    maxDelayMs: 10000,
    /** Jitter factor to prevent thundering herd (default: 0.1) */
    jitterFactor: 0.1,
  },
  circuitBreaker: {
    /** Number of consecutive failures to open the circuit (default: 5) */
    failureThreshold: 5,
    /** Time in ms to wait before testing the circuit (default: 30000) */
    resetTimeMs: 30000,
    /** Successful requests in half-open to close the circuit (default: 2) */
    successThreshold: 2,
    /** Maximum circuit breakers to cache (default: 1000) */
    cacheMaxSize: 1000,
    /** Time in ms after which unused cache entries are stale (default: 300000 = 5 min) */
    cacheStaleTimeMs: 300000,
    /** Maximum age in ms for cache entries before eviction (default: 3600000 = 1 hour) */
    cacheMaxAgeMs: 3600000,
    /** Minimum interval in ms between automatic cleanup runs (default: 60000 = 1 min) */
    cacheCleanupIntervalMs: 60000,
  },
  consumer: {
    /** Interval for automatic offset commits in ms (default: 5000) */
    autoCommitIntervalMs: 5000,
    /** Session timeout for consumer group members in ms (default: 30000) */
    sessionTimeoutMs: 30000,
    /** Heartbeat interval for consumer group members in ms (default: 3000) */
    heartbeatIntervalMs: 3000,
    /** Default maximum messages per batch (default: 100) */
    maxBatchSize: 100,
    /** Polling interval when waiting for new messages in ms (default: 10) */
    pollIntervalMs: 10,
    /** Max wait for messages in non-streaming mode in ms (default: 100) */
    maxWaitMs: 100,
    /** Consumer run loop poll interval when no messages in ms (default: 100) */
    runPollIntervalMs: 100,
    /** Consecutive failures before auto-commit circuit breaker opens (default: 3) */
    autoCommitCircuitBreakerThreshold: 3,
  },
  webhook: {
    /** Maximum retries for webhook delivery (default: 3) */
    maxRetries: 3,
    /** Initial delay for webhook retry backoff in ms (default: 1000) */
    initialDelayMs: 1000,
    /** Maximum delay for webhook retry backoff in ms (default: 60000) */
    maxDelayMs: 60000,
    /** Default webhook batch size (default: 100) */
    defaultBatchSize: 100,
    /** Default maximum payload size in bytes (default: 1MB) */
    defaultMaxPayloadBytes: 1024 * 1024,
    /** Default webhook batch timeout in ms (default: 5000) */
    defaultBatchTimeoutMs: 5000,
  },
  webhookQueue: {
    /** Maximum retries before sending to dead letter (default: 5) */
    maxRetries: 5,
    /** Initial delay for retry backoff in ms (default: 1000) */
    initialDelayMs: 1000,
    /** Maximum delay between retries in ms (default: 300000 = 5 min) */
    maxDelayMs: 300000,
    /** Backoff multiplier for exponential backoff (default: 2) */
    backoffMultiplier: 2,
    /** Jitter factor to prevent thundering herd (default: 0.1) */
    jitterFactor: 0.1,
    /** How long to retain completed entries in ms (default: 86400000 = 24 hours) */
    completedRetentionMs: 86400000,
    /** How long to retain dead letter entries in ms (default: 604800000 = 7 days) */
    deadLetterRetentionMs: 604800000,
    /** Maximum entries to process per alarm cycle (default: 100) */
    maxEntriesPerCycle: 100,
  },
  pipeline: {
    /** Maximum messages in buffer before WAL write (default: 1000) */
    bufferMaxMessages: 1000,
    /** Maximum buffer size in bytes before WAL write (default: 1MB) */
    bufferMaxBytes: 1024 * 1024,
    /** Interval for time-based buffer flush in ms (default: 1000) */
    bufferFlushIntervalMs: 1000,
    /** Maximum WAL segments before R2 flush (default: 10) */
    walMaxSegments: 10,
    /** Maximum WAL size in bytes before R2 flush (default: 10MB) */
    walMaxBytes: 10 * 1024 * 1024,
    /** Interval for WAL sync in ms (default: 100) */
    walSyncIntervalMs: 100,
    /** Interval for time-based R2 flush in ms (default: 5000) */
    r2FlushIntervalMs: 5000,
    /** Minimum messages to batch before R2 flush (default: 1) */
    r2MinBatchSize: 1,
    /** Maximum pending bytes before backpressure (default: 100MB) */
    maxPendingBytes: 100 * 1024 * 1024,
    /** Threshold ratio for backpressure warning (default: 0.8) */
    backpressureThreshold: 0.8,
  },
  validation: {
    /** Maximum single message size in bytes (default: 1MB) */
    maxMessageSize: 1024 * 1024,
    /** Maximum batch size in bytes (default: 10MB) */
    maxBatchSize: 10 * 1024 * 1024,
    /** Maximum request body size in bytes (default: 10MB) */
    maxRequestSize: 10 * 1024 * 1024,
    /** Maximum number of messages in a batch (default: 10000) */
    maxBatchCount: 10000,
  },
  partition: {
    /** Time interval between automatic flush checks in ms (default: 1000) */
    flushIntervalMs: 1000,
    /** Maximum number of messages in buffer before forced flush (default: 1000) */
    maxBufferSize: 1000,
    /** Delay before alarm-based flush triggers in ms (default: 100) */
    alarmDelayMs: 100,
    /** WAL checkpoint threshold in pages (default: 1000) */
    checkpointThresholdPages: 1000,
    /** WAL auto-checkpoint page count (default: 1000) */
    autocheckpoint: 1000,
    /** Default limit for find queries (default: 100) */
    defaultFindLimit: 100,
  },
  shareGroup: {
    /** Default acquisition timeout in ms (default: 30000) */
    acquisitionTimeoutMs: 30000,
    /** Default max in-flight messages (default: 100) */
    maxInflight: 100,
  },
  query: {
    /** Default limit for find queries when none specified (default: 1000) */
    defaultFindLimit: 1000,
    /** Maximum allowed limit for find queries (default: 10000) */
    maxFindLimit: 10000,
  },
  idempotent: {
    /** Maximum age of producer state before cleanup in ms (default: 7 days) */
    maxProducerIdleMs: 7 * 24 * 60 * 60 * 1000,
    /** Maximum number of producer states to retain per partition (default: 10000) */
    maxProducersPerPartition: 10000,
    /** Cleanup interval for stale producer states in ms (default: 1 hour) */
    cleanupIntervalMs: 60 * 60 * 1000,
  },
  compaction: {
    /** Minimum time before a segment is eligible for compaction in ms (default: 24 hours) */
    minCleanableDirtyRatioMs: 24 * 60 * 60 * 1000,
    /** Dirty ratio threshold to trigger compaction (default: 0.5) */
    minCleanableDirtyRatio: 0.5,
    /** Delete tombstones after this time in ms (default: 24 hours) */
    deleteRetentionMs: 24 * 60 * 60 * 1000,
    /** Minimum interval between compaction runs in ms (default: 1 hour) */
    compactionIntervalMs: 60 * 60 * 1000,
  },
  r2Sharding: {
    /** Whether R2 bucket sharding is enabled (default: false) */
    enabled: false,
    /** Number of R2 buckets to shard across (default: 4) */
    bucketCount: 4,
    /** Bucket name prefix for sharded buckets (default: 'kafkalake-shard') */
    bucketPrefix: 'kafkalake-shard',
  },
} as const

// =============================================================================
// Configuration Type
// =============================================================================

/**
 * Deep partial type for nested configuration objects.
 */
type DeepPartial<T> = {
  [P in keyof T]?: T[P] extends object ? DeepPartial<T[P]> : T[P]
}

/**
 * Mutable type for the full configuration object (used internally during merge).
 */
type MutableKafkaLakeConfig = {
  -readonly [K in keyof typeof DEFAULT_CONFIG]: {
    -readonly [P in keyof typeof DEFAULT_CONFIG[K]]: typeof DEFAULT_CONFIG[K][P]
  }
}

/**
 * Type for the full configuration object.
 *
 * After resolution, configuration is deeply readonly to prevent
 * accidental mutation of shared configuration state.
 */
export type KafkaLakeConfig = DeepReadonly<typeof DEFAULT_CONFIG>

/**
 * Type for partial configuration overrides.
 */
export type KafkaLakeConfigOverride = DeepPartial<MutableKafkaLakeConfig>

// =============================================================================
// Configuration Resolution
// =============================================================================

/**
 * Deep merge two configuration objects.
 *
 * Values from `overrides` take precedence over `base`.
 * Only defined values in overrides are applied.
 *
 * @param base - Base configuration
 * @param overrides - Partial overrides
 * @returns Merged configuration
 */
function deepMerge<T extends Record<string, unknown>>(
  base: T,
  overrides: DeepPartial<T>
): T {
  const result = { ...base }

  for (const key of Object.keys(overrides) as (keyof T)[]) {
    const overrideValue = overrides[key]
    if (overrideValue === undefined) continue

    const baseValue = base[key]
    if (
      baseValue !== null &&
      typeof baseValue === 'object' &&
      !Array.isArray(baseValue) &&
      overrideValue !== null &&
      typeof overrideValue === 'object' &&
      !Array.isArray(overrideValue)
    ) {
      result[key] = deepMerge(
        baseValue as Record<string, unknown>,
        overrideValue as DeepPartial<Record<string, unknown>>
      ) as T[keyof T]
    } else {
      result[key] = overrideValue as T[keyof T]
    }
  }

  return result
}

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
export function resolveConfig(overrides?: KafkaLakeConfigOverride): Readonly<KafkaLakeConfig> {
  if (!overrides) {
    return DEFAULT_CONFIG
  }
  return deepMerge(
    DEFAULT_CONFIG as unknown as Record<string, unknown>,
    overrides as DeepPartial<Record<string, unknown>>
  ) as unknown as Readonly<KafkaLakeConfig>
}
