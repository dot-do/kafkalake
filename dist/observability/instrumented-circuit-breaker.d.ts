/**
 * Instrumented Circuit Breaker with metrics support.
 *
 * Wraps the standard CircuitBreaker to emit metrics on state changes.
 *
 * @module observability/instrumented-circuit-breaker
 */
import { CircuitBreaker, CircuitBreakerConfig } from '../utils/retry.js';
import type { Metrics } from './index.js';
/**
 * Circuit breaker with observability instrumentation.
 *
 * Emits metrics when:
 * - State changes (closed -> open, open -> half-open, half-open -> closed)
 * - Requests are rejected due to open circuit
 *
 * @example
 * ```typescript
 * import { InstrumentedCircuitBreaker } from '@dotdo/kafkalake/observability'
 *
 * const breaker = new InstrumentedCircuitBreaker(
 *   { failureThreshold: 5 },
 *   myMetrics,
 *   { endpoint: 'https://api.example.com' }
 * )
 *
 * await breaker.execute(async () => {
 *   return fetch('https://api.example.com/data')
 * })
 * ```
 */
export declare class InstrumentedCircuitBreaker extends CircuitBreaker {
    private metrics;
    private tags;
    private previousState;
    /**
     * Create a new instrumented circuit breaker.
     *
     * @param config - Circuit breaker configuration
     * @param metrics - Metrics implementation (defaults to no-op)
     * @param tags - Default tags to include with all metrics
     */
    constructor(config?: Partial<Readonly<CircuitBreakerConfig>>, metrics?: Metrics, tags?: Record<string, string>);
    /**
     * Check and emit metrics for state changes.
     */
    private checkStateChange;
    /**
     * Override canProceed to track rejections.
     */
    canProceed(): boolean;
    /**
     * Override recordSuccess to track state changes.
     */
    recordSuccess(): void;
    /**
     * Override recordFailure to track state changes.
     */
    recordFailure(): void;
    /**
     * Override reset to track state changes.
     */
    reset(): void;
    /**
     * Execute a function with circuit breaker protection and metrics.
     *
     * @param fn - Function to execute
     * @returns Result of the function
     * @throws CircuitBreakerOpenError if the circuit is open
     */
    execute<T>(fn: () => Promise<T>): Promise<T>;
}
/**
 * Get or create an instrumented circuit breaker for a partition.
 *
 * @param partitionId - Partition identifier
 * @param metrics - Metrics implementation
 * @param config - Circuit breaker configuration
 * @returns Instrumented circuit breaker
 */
export declare function getInstrumentedPartitionCircuitBreaker(partitionId: string, metrics?: Metrics, config?: Partial<CircuitBreakerConfig>): InstrumentedCircuitBreaker;
/**
 * Get or create an instrumented circuit breaker for a remote endpoint.
 *
 * @param endpoint - Remote endpoint URL
 * @param metrics - Metrics implementation
 * @param config - Circuit breaker configuration
 * @returns Instrumented circuit breaker
 */
export declare function getInstrumentedRemoteCircuitBreaker(endpoint: string, metrics?: Metrics, config?: Partial<CircuitBreakerConfig>): InstrumentedCircuitBreaker;
/**
 * Reset all instrumented circuit breakers.
 *
 * @internal This function is intended for testing only. It resets and clears
 * all cached instrumented partition and remote circuit breakers, which is
 * useful for ensuring clean state between test runs. Do not call this in
 * production code.
 */
export declare function resetAllInstrumentedCircuitBreakers(): void;
//# sourceMappingURL=instrumented-circuit-breaker.d.ts.map