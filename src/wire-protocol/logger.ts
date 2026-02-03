/**
 * Wire Protocol Logging and Debugging
 *
 * Provides structured logging for Kafka wire protocol debugging,
 * including request/response timing, connection lifecycle events,
 * and error tracking.
 *
 * @module wire-protocol/logger
 */

import { KafkaApiKey } from './translator.js'

// =============================================================================
// Types
// =============================================================================

/**
 * Type of wire protocol log entry
 */
export type WireProtocolLogType = 'request' | 'response' | 'error' | 'connection'

/**
 * Connection event types
 */
export type ConnectionEventType = 'connect' | 'disconnect' | 'timeout' | 'error'

/**
 * Structured log entry for wire protocol events
 */
export interface WireProtocolLog {
  /** Type of log entry */
  type: WireProtocolLogType

  /** Timestamp of the event (ms since epoch) */
  timestamp: number

  /** Connection identifier */
  connectionId?: number | undefined

  /** Kafka correlation ID for request/response matching */
  correlationId?: number | undefined

  /** Kafka API key */
  apiKey?: number | undefined

  /** Kafka API version */
  apiVersion?: number | undefined

  /** Client identifier */
  clientId?: string | undefined

  /** Request/response duration in milliseconds */
  durationMs?: number | undefined

  /** Message size in bytes */
  bytes?: number | undefined

  /** Error message if applicable */
  error?: string | undefined

  /** Connection event type */
  connectionEvent?: ConnectionEventType | undefined

  /** Remote client address */
  remoteAddress?: string | undefined

  /** Remote client port */
  remotePort?: number | undefined

  /** Connection duration (for disconnect events) */
  connectionDurationMs?: number | undefined

  /** Total messages processed (for disconnect events) */
  totalMessages?: number | undefined

  /** Total bytes in (for disconnect events) */
  totalBytesIn?: number | undefined

  /** Total bytes out (for disconnect events) */
  totalBytesOut?: number | undefined
}

/**
 * Logger configuration options
 */
export interface WireProtocolLoggerOptions {
  /** Enable verbose logging (default: false) */
  verbose?: boolean

  /** Include timestamps in logs (default: true) */
  timestamps?: boolean

  /** Custom log output function (default: console.log) */
  output?: (message: string) => void

  /** Custom error output function (default: console.error) */
  errorOutput?: (message: string) => void

  /** Log prefix (default: 'KAFKA') */
  prefix?: string
}

// =============================================================================
// API Key Names
// =============================================================================

/**
 * Human-readable names for Kafka API keys
 */
const API_KEY_NAMES: Record<number, string> = {
  [KafkaApiKey.Produce]: 'Produce',
  [KafkaApiKey.Fetch]: 'Fetch',
  [KafkaApiKey.ListOffsets]: 'ListOffsets',
  [KafkaApiKey.Metadata]: 'Metadata',
  [KafkaApiKey.OffsetCommit]: 'OffsetCommit',
  [KafkaApiKey.OffsetFetch]: 'OffsetFetch',
  [KafkaApiKey.FindCoordinator]: 'FindCoordinator',
  [KafkaApiKey.JoinGroup]: 'JoinGroup',
  [KafkaApiKey.Heartbeat]: 'Heartbeat',
  [KafkaApiKey.LeaveGroup]: 'LeaveGroup',
  [KafkaApiKey.SyncGroup]: 'SyncGroup',
  [KafkaApiKey.DescribeGroups]: 'DescribeGroups',
  [KafkaApiKey.ListGroups]: 'ListGroups',
  [KafkaApiKey.SaslHandshake]: 'SaslHandshake',
  [KafkaApiKey.ApiVersions]: 'ApiVersions',
  [KafkaApiKey.CreateTopics]: 'CreateTopics',
  [KafkaApiKey.DeleteTopics]: 'DeleteTopics',
  [KafkaApiKey.InitProducerId]: 'InitProducerId',
  [KafkaApiKey.EndTxn]: 'EndTxn',
  [KafkaApiKey.SaslAuthenticate]: 'SaslAuthenticate',
}

/**
 * Get human-readable name for a Kafka API key
 */
export function getApiKeyName(apiKey: number): string {
  return API_KEY_NAMES[apiKey] ?? `Unknown(${apiKey})`
}

// =============================================================================
// Formatting Utilities
// =============================================================================

/**
 * Format timestamp as ISO string with milliseconds
 */
function formatTimestamp(timestamp: number): string {
  return new Date(timestamp).toISOString()
}

/**
 * Format duration in milliseconds
 */
function formatDuration(ms: number): string {
  if (ms < 1) {
    return '<1ms'
  }
  if (ms < 1000) {
    return `${Math.round(ms)}ms`
  }
  return `${(ms / 1000).toFixed(2)}s`
}

/**
 * Format bytes with appropriate unit
 */
function formatBytes(bytes: number): string {
  if (bytes < 1024) {
    return `${bytes}B`
  }
  if (bytes < 1024 * 1024) {
    return `${(bytes / 1024).toFixed(1)}KB`
  }
  return `${(bytes / (1024 * 1024)).toFixed(2)}MB`
}

// =============================================================================
// Wire Protocol Logger
// =============================================================================

/**
 * Wire Protocol Logger for debugging Kafka protocol interactions
 *
 * @example
 * ```typescript
 * const logger = createWireProtocolLogger({ verbose: true })
 *
 * // Log a new connection
 * logger.logConnection({
 *   connectionId: 1,
 *   remoteAddress: '127.0.0.1',
 *   remotePort: 54321,
 *   connectionEvent: 'connect',
 * })
 *
 * // Log a request
 * logger.logRequest({
 *   connectionId: 1,
 *   correlationId: 1,
 *   apiKey: KafkaApiKey.Produce,
 *   apiVersion: 7,
 *   bytes: 256,
 * })
 *
 * // Log a response
 * logger.logResponse({
 *   connectionId: 1,
 *   correlationId: 1,
 *   apiKey: KafkaApiKey.Produce,
 *   durationMs: 5,
 *   bytes: 64,
 * })
 * ```
 */
export class WireProtocolLogger {
  private readonly verbose: boolean
  private readonly timestamps: boolean
  private readonly output: (message: string) => void
  private readonly errorOutput: (message: string) => void
  private readonly prefix: string

  constructor(options: WireProtocolLoggerOptions = {}) {
    this.verbose = options.verbose ?? false
    this.timestamps = options.timestamps ?? true
    this.output = options.output ?? console.log.bind(console)
    this.errorOutput = options.errorOutput ?? console.error.bind(console)
    this.prefix = options.prefix ?? 'KAFKA'
  }

  /**
   * Check if verbose logging is enabled
   */
  isVerbose(): boolean {
    return this.verbose
  }

  /**
   * Format a log entry for output
   */
  private formatLog(log: WireProtocolLog): string {
    const parts: string[] = []

    // Timestamp
    if (this.timestamps) {
      parts.push(`[${formatTimestamp(log.timestamp)}]`)
    }

    // Prefix
    parts.push(`[${this.prefix}]`)

    // Connection ID
    if (log.connectionId !== undefined) {
      parts.push(`[${log.connectionId}]`)
    }

    // Type-specific formatting
    switch (log.type) {
      case 'connection':
        parts.push(this.formatConnectionLog(log))
        break
      case 'request':
        parts.push(this.formatRequestLog(log))
        break
      case 'response':
        parts.push(this.formatResponseLog(log))
        break
      case 'error':
        parts.push(this.formatErrorLog(log))
        break
    }

    return parts.join(' ')
  }

  /**
   * Format connection event log
   */
  private formatConnectionLog(log: WireProtocolLog): string {
    switch (log.connectionEvent) {
      case 'connect':
        return `Connected from ${log.remoteAddress}:${log.remotePort}`

      case 'disconnect': {
        const details: string[] = []
        if (log.connectionDurationMs !== undefined) {
          details.push(`duration=${formatDuration(log.connectionDurationMs)}`)
        }
        if (log.totalMessages !== undefined) {
          details.push(`messages=${log.totalMessages}`)
        }
        if (log.totalBytesIn !== undefined) {
          details.push(`bytesIn=${formatBytes(log.totalBytesIn)}`)
        }
        if (log.totalBytesOut !== undefined) {
          details.push(`bytesOut=${formatBytes(log.totalBytesOut)}`)
        }
        return `Disconnected (${details.join(', ')})`
      }

      case 'timeout':
        return `Connection timeout after ${formatDuration(log.connectionDurationMs ?? 0)}`

      case 'error':
        return `Connection error: ${log.error ?? 'unknown'}`

      default:
        return `Connection event: ${log.connectionEvent ?? 'unknown'}`
    }
  }

  /**
   * Format request log
   */
  private formatRequestLog(log: WireProtocolLog): string {
    const apiName = log.apiKey !== undefined ? getApiKeyName(log.apiKey) : 'Unknown'
    const parts = [`<-- ${apiName}`]

    if (log.apiVersion !== undefined) {
      parts.push(`v${log.apiVersion}`)
    }

    if (log.correlationId !== undefined) {
      parts.push(`corr=${log.correlationId}`)
    }

    if (log.bytes !== undefined) {
      parts.push(`${formatBytes(log.bytes)}`)
    }

    if (log.clientId) {
      parts.push(`client="${log.clientId}"`)
    }

    return parts.join(' ')
  }

  /**
   * Format response log
   */
  private formatResponseLog(log: WireProtocolLog): string {
    const apiName = log.apiKey !== undefined ? getApiKeyName(log.apiKey) : 'Unknown'
    const parts = [`--> ${apiName}`]

    if (log.correlationId !== undefined) {
      parts.push(`corr=${log.correlationId}`)
    }

    if (log.durationMs !== undefined) {
      parts.push(`${formatDuration(log.durationMs)}`)
    }

    if (log.bytes !== undefined) {
      parts.push(`${formatBytes(log.bytes)}`)
    }

    if (log.error) {
      parts.push(`ERROR: ${log.error}`)
    }

    return parts.join(' ')
  }

  /**
   * Format error log
   */
  private formatErrorLog(log: WireProtocolLog): string {
    const parts = ['ERROR']

    if (log.apiKey !== undefined) {
      parts.push(getApiKeyName(log.apiKey))
    }

    if (log.correlationId !== undefined) {
      parts.push(`corr=${log.correlationId}`)
    }

    parts.push(log.error ?? 'Unknown error')

    return parts.join(' ')
  }

  /**
   * Log a wire protocol event (only if verbose)
   */
  log(log: WireProtocolLog): void {
    if (!this.verbose) return
    const message = this.formatLog(log)
    this.output(message)
  }

  /**
   * Log a connection event
   */
  logConnection(params: {
    connectionId: number
    remoteAddress?: string | undefined
    remotePort?: number | undefined
    connectionEvent: ConnectionEventType
    connectionDurationMs?: number | undefined
    totalMessages?: number | undefined
    totalBytesIn?: number | undefined
    totalBytesOut?: number | undefined
    error?: string | undefined
  }): void {
    this.log({
      type: 'connection',
      timestamp: Date.now(),
      ...params,
    })
  }

  /**
   * Log a request
   */
  logRequest(params: {
    connectionId: number
    correlationId: number
    apiKey: number
    apiVersion: number
    clientId?: string | undefined
    bytes?: number | undefined
  }): void {
    this.log({
      type: 'request',
      timestamp: Date.now(),
      ...params,
    })
  }

  /**
   * Log a response
   */
  logResponse(params: {
    connectionId: number
    correlationId: number
    apiKey?: number | undefined
    durationMs: number
    bytes?: number | undefined
    error?: string | undefined
  }): void {
    this.log({
      type: 'response',
      timestamp: Date.now(),
      ...params,
    })
  }

  /**
   * Log an error
   */
  logError(params: {
    connectionId?: number | undefined
    correlationId?: number | undefined
    apiKey?: number | undefined
    error: string
  }): void {
    // Errors are always logged, regardless of verbose setting
    const log: WireProtocolLog = {
      type: 'error',
      timestamp: Date.now(),
      ...params,
    }
    const message = this.formatLog(log)
    this.errorOutput(message)
  }
}

// =============================================================================
// Request Timer
// =============================================================================

/**
 * Timer for tracking request duration
 *
 * @example
 * ```typescript
 * const timer = createRequestTimer()
 *
 * // ... process request ...
 *
 * const durationMs = timer.elapsed()
 * ```
 */
export interface RequestTimer {
  /** Get elapsed time in milliseconds */
  elapsed(): number

  /** Get start timestamp */
  startTime: number
}

/**
 * Create a request timer
 */
export function createRequestTimer(): RequestTimer {
  const startTime = Date.now()
  return {
    startTime,
    elapsed(): number {
      return Date.now() - startTime
    },
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Create a new wire protocol logger
 *
 * @param options Logger configuration options
 * @returns Configured logger instance
 *
 * @example
 * ```typescript
 * // Create verbose logger
 * const logger = createWireProtocolLogger({ verbose: true })
 *
 * // Create logger with custom output
 * const customLogger = createWireProtocolLogger({
 *   verbose: true,
 *   output: (msg) => myCustomLogFn(msg),
 * })
 * ```
 */
export function createWireProtocolLogger(
  options: WireProtocolLoggerOptions = {}
): WireProtocolLogger {
  return new WireProtocolLogger(options)
}

/**
 * Log a wire protocol event directly
 *
 * Convenience function for one-off logging when you don't need
 * to create a logger instance.
 */
export function logWireProtocol(log: WireProtocolLog): void {
  const logger = new WireProtocolLogger({ verbose: true })
  logger.log(log)
}
