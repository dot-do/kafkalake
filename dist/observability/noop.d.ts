/**
 * No-op implementations of observability interfaces.
 *
 * These implementations do nothing and are used as defaults
 * when no metrics or tracing is configured.
 *
 * @module observability/noop
 */
import type { Metrics, Tracer, Span } from './index.js';
/**
 * No-op span implementation.
 *
 * All methods do nothing. Used as the default when tracing is not configured.
 */
export declare const noopSpan: Span;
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
export declare const noopMetrics: Metrics;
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
export declare const noopTracer: Tracer;
/**
 * Create a no-op metrics instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export declare function createNoopMetrics(): Metrics;
/**
 * Create a no-op tracer instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export declare function createNoopTracer(): Tracer;
//# sourceMappingURL=noop.d.ts.map