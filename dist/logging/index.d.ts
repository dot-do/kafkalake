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
import type { Logger } from '../types.js';
export type { Logger } from '../types.js';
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
export declare const noopLogger: Logger;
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
export declare const consoleLogger: Logger;
/**
 * Create a no-op logger instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export declare function createNoopLogger(): Logger;
/**
 * Create a console logger instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export declare function createConsoleLogger(): Logger;
//# sourceMappingURL=index.d.ts.map