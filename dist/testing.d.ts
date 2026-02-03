/**
 * KafkaLake Test Utilities
 *
 * This module re-exports functions that are intended for use in tests only.
 * Import from `@dotdo/kafkalake/testing` instead of the main package entry
 * point to make the test-only dependency explicit.
 *
 * @example
 * ```ts
 * import {
 *   resetAllCircuitBreakers,
 *   resetAllRemoteCircuitBreakers,
 *   resetAllInstrumentedCircuitBreakers,
 * } from '@dotdo/kafkalake/testing'
 * ```
 *
 * @packageDocumentation
 */
export { resetAllCircuitBreakers, resetAllRemoteCircuitBreakers } from './utils/retry.js';
export { resetAllInstrumentedCircuitBreakers } from './observability/instrumented-circuit-breaker.js';
//# sourceMappingURL=testing.d.ts.map