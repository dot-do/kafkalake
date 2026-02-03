/**
 * No-op implementations of observability interfaces.
 *
 * These implementations do nothing and are used as defaults
 * when no metrics or tracing is configured.
 *
 * @module observability/noop
 */

import type { Metrics, Tracer, Span, SpanOptions } from './index.js'

// =============================================================================
// No-op Metrics
// =============================================================================

/**
 * No-op span implementation.
 *
 * All methods do nothing. Used as the default when tracing is not configured.
 */
export const noopSpan: Span = {
  setAttribute(_key: string, _value: string | number | boolean): void {
    // No-op
  },

  addEvent(_name: string, _attributes?: Record<string, string | number | boolean>): void {
    // No-op
  },

  setStatus(_status: 'ok' | 'error' | 'unset', _message?: string): void {
    // No-op
  },

  end(): void {
    // No-op
  },
}

/**
 * No-op metrics implementation.
 *
 * All methods do nothing. Used as the default when metrics are not configured.
 *
 * @example
 * ```typescript
 * import { noopMetrics } from '@dotdo/kafkalake/observability'
 *
 * // This does nothing
 * noopMetrics.increment('kafkalake.produce.count')
 * ```
 */
export const noopMetrics: Metrics = {
  increment(_name: string, _tags?: Record<string, string>): void {
    // No-op
  },

  gauge(_name: string, _value: number, _tags?: Record<string, string>): void {
    // No-op
  },

  timing(_name: string, _durationMs: number, _tags?: Record<string, string>): void {
    // No-op
  },

  histogram(_name: string, _value: number, _tags?: Record<string, string>): void {
    // No-op
  },
}

/**
 * No-op tracer implementation.
 *
 * Returns no-op spans that do nothing. Used as the default when
 * tracing is not configured.
 *
 * @example
 * ```typescript
 * import { noopTracer } from '@dotdo/kafkalake/observability'
 *
 * // This returns a span that does nothing
 * const span = noopTracer.startSpan('kafkalake.produce')
 * span.setAttribute('topic', 'events') // No-op
 * span.end() // No-op
 * ```
 */
export const noopTracer: Tracer = {
  startSpan(_name: string, _options?: SpanOptions): Span {
    return noopSpan
  },
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Create a no-op metrics instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export function createNoopMetrics(): Metrics {
  return { ...noopMetrics }
}

/**
 * Create a no-op tracer instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export function createNoopTracer(): Tracer {
  return { ...noopTracer }
}
