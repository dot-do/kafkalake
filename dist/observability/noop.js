/**
 * No-op implementations of observability interfaces.
 *
 * These implementations do nothing and are used as defaults
 * when no metrics or tracing is configured.
 *
 * @module observability/noop
 */
// =============================================================================
// No-op Metrics
// =============================================================================
/**
 * No-op span implementation.
 *
 * All methods do nothing. Used as the default when tracing is not configured.
 */
export const noopSpan = {
    setAttribute(_key, _value) {
        // No-op
    },
    addEvent(_name, _attributes) {
        // No-op
    },
    setStatus(_status, _message) {
        // No-op
    },
    end() {
        // No-op
    },
};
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
export const noopMetrics = {
    increment(_name, _tags) {
        // No-op
    },
    gauge(_name, _value, _tags) {
        // No-op
    },
    timing(_name, _durationMs, _tags) {
        // No-op
    },
    histogram(_name, _value, _tags) {
        // No-op
    },
};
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
export const noopTracer = {
    startSpan(_name, _options) {
        return noopSpan;
    },
};
// =============================================================================
// Factory Functions
// =============================================================================
/**
 * Create a no-op metrics instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export function createNoopMetrics() {
    return { ...noopMetrics };
}
/**
 * Create a no-op tracer instance.
 *
 * Useful when you need a fresh instance rather than the singleton.
 */
export function createNoopTracer() {
    return { ...noopTracer };
}
//# sourceMappingURL=noop.js.map