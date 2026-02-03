/**
 * Structured logging interface for KafkaLake
 *
 * Provides Logger implementations: noopLogger (default, silent) and
 * consoleLogger (for development/debugging).
 *
 * @module logging
 *
 * @example Using the console logger
 * ```typescript
 * import { createClient, consoleLogger } from '@dotdo/kafkalake'
 *
 * const client = createClient({
 *   logger: consoleLogger,
 * })
 * ```
 *
 * @example Using a custom logger
 * ```typescript
 * import { createClient } from '@dotdo/kafkalake'
 * import type { Logger } from '@dotdo/kafkalake'
 *
 * const myLogger: Logger = {
 *   debug(msg, ctx) { pino.debug({ ...ctx }, msg) },
 *   info(msg, ctx) { pino.info({ ...ctx }, msg) },
 *   warn(msg, ctx) { pino.warn({ ...ctx }, msg) },
 *   error(msg, err, ctx) { pino.error({ ...ctx, err }, msg) },
 * }
 *
 * const client = createClient({ logger: myLogger })
 * ```
 */

import type { Logger } from '../types.js'

// Re-export the Logger type for convenience
export type { Logger } from '../types.js'

// =============================================================================
// No-op Logger (Default)
// =============================================================================

/**
 * No-op logger implementation.
 *
 * All methods do nothing. This is the default logger used when no logger
 * is configured, keeping the library silent by default.
 *
 * @example
 * ```typescript
 * import { noopLogger } from '@dotdo/kafkalake'
 *
 * // These calls do nothing
 * noopLogger.debug('ignored')
 * noopLogger.error('also ignored', new Error('silent'))
 * ```
 */
export const noopLogger: Logger = {
  debug(_message: string, _context?: Record<string, unknown>): void {
    // No-op
  },

  info(_message: string, _context?: Record<string, unknown>): void {
    // No-op
  },

  warn(_message: string, _context?: Record<string, unknown>): void {
    // No-op
  },

  error(_message: string, _error?: unknown, _context?: Record<string, unknown>): void {
    // No-op
  },
}

// =============================================================================
// Console Logger
// =============================================================================

/**
 * Console-based logger implementation.
 *
 * Outputs structured log messages using `console.debug`, `console.info`,
 * `console.warn`, and `console.error`. Useful for development and debugging.
 *
 * @example
 * ```typescript
 * import { createClient, consoleLogger } from '@dotdo/kafkalake'
 *
 * const client = createClient({ logger: consoleLogger })
 * ```
 */
export const consoleLogger: Logger = {
  debug(message: string, context?: Record<string, unknown>): void {
    if (context) {
      console.debug(`[kafkalake] ${message}`, context)
    } else {
      console.debug(`[kafkalake] ${message}`)
    }
  },

  info(message: string, context?: Record<string, unknown>): void {
    if (context) {
      console.info(`[kafkalake] ${message}`, context)
    } else {
      console.info(`[kafkalake] ${message}`)
    }
  },

  warn(message: string, context?: Record<string, unknown>): void {
    if (context) {
      console.warn(`[kafkalake] ${message}`, context)
    } else {
      console.warn(`[kafkalake] ${message}`)
    }
  },

  error(message: string, error?: unknown, context?: Record<string, unknown>): void {
    if (error && context) {
      console.error(`[kafkalake] ${message}`, error, context)
    } else if (error) {
      console.error(`[kafkalake] ${message}`, error)
    } else {
      console.error(`[kafkalake] ${message}`)
    }
  },
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Create a no-op logger instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export function createNoopLogger(): Logger {
  return { ...noopLogger }
}

/**
 * Create a console logger instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export function createConsoleLogger(): Logger {
  return { ...consoleLogger }
}
