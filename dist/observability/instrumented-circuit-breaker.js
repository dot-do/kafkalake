/**
 * Instrumented Circuit Breaker with metrics support.
 *
 * Wraps the standard CircuitBreaker to emit metrics on state changes.
 *
 * @module observability/instrumented-circuit-breaker
 */
import { CircuitBreaker, DEFAULT_CIRCUIT_BREAKER_CONFIG, } from '../utils/retry.js';
import { assertNever } from '../types/utility-types.js';
import { METRIC_NAMES } from './index.js';
import { noopMetrics } from './noop.js';
/**
 * Map circuit state to numeric value for gauge metrics.
 */
function stateToNumeric(state) {
    switch (state) {
        case 'closed':
            return 0;
        case 'half-open':
            return 1;
        case 'open':
            return 2;
        default:
            assertNever(state);
    }
}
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
export class InstrumentedCircuitBreaker extends CircuitBreaker {
    metrics;
    tags;
    previousState = 'closed';
    /**
     * Create a new instrumented circuit breaker.
     *
     * @param config - Circuit breaker configuration
     * @param metrics - Metrics implementation (defaults to no-op)
     * @param tags - Default tags to include with all metrics
     */
    constructor(config = {}, metrics = noopMetrics, tags = {}) {
        super(config);
        this.metrics = metrics;
        this.tags = tags;
        this.previousState = this.getState();
        // Emit initial state
        this.metrics.gauge(METRIC_NAMES.CIRCUIT_BREAKER_STATE, stateToNumeric(this.previousState), this.tags);
    }
    /**
     * Check and emit metrics for state changes.
     */
    checkStateChange() {
        const currentState = this.getState();
        if (currentState !== this.previousState) {
            // Emit state change counter
            this.metrics.increment(METRIC_NAMES.CIRCUIT_BREAKER_STATE_CHANGE, {
                ...this.tags,
                from_state: this.previousState,
                to_state: currentState,
            });
            // Update state gauge
            this.metrics.gauge(METRIC_NAMES.CIRCUIT_BREAKER_STATE, stateToNumeric(currentState), this.tags);
            this.previousState = currentState;
        }
    }
    /**
     * Override canProceed to track rejections.
     */
    canProceed() {
        try {
            const result = super.canProceed();
            this.checkStateChange();
            return result;
        }
        catch (error) {
            // Circuit is open - track rejection
            this.metrics.increment(METRIC_NAMES.CIRCUIT_BREAKER_REJECTED, this.tags);
            this.checkStateChange();
            throw error;
        }
    }
    /**
     * Override recordSuccess to track state changes.
     */
    recordSuccess() {
        super.recordSuccess();
        this.checkStateChange();
    }
    /**
     * Override recordFailure to track state changes.
     */
    recordFailure() {
        super.recordFailure();
        this.checkStateChange();
    }
    /**
     * Override reset to track state changes.
     */
    reset() {
        super.reset();
        this.checkStateChange();
    }
    /**
     * Execute a function with circuit breaker protection and metrics.
     *
     * @param fn - Function to execute
     * @returns Result of the function
     * @throws CircuitBreakerOpenError if the circuit is open
     */
    async execute(fn) {
        const result = await super.execute(fn);
        this.checkStateChange();
        return result;
    }
}
/**
 * Global map of instrumented circuit breakers by partition ID.
 */
const instrumentedPartitionBreakers = new Map();
/**
 * Get or create an instrumented circuit breaker for a partition.
 *
 * @param partitionId - Partition identifier
 * @param metrics - Metrics implementation
 * @param config - Circuit breaker configuration
 * @returns Instrumented circuit breaker
 */
export function getInstrumentedPartitionCircuitBreaker(partitionId, metrics = noopMetrics, config) {
    let breaker = instrumentedPartitionBreakers.get(partitionId);
    if (!breaker) {
        breaker = new InstrumentedCircuitBreaker(config ?? DEFAULT_CIRCUIT_BREAKER_CONFIG, metrics, { partition_id: partitionId });
        instrumentedPartitionBreakers.set(partitionId, breaker);
    }
    return breaker;
}
/**
 * Global map of instrumented circuit breakers by remote endpoint.
 */
const instrumentedRemoteBreakers = new Map();
/**
 * Get or create an instrumented circuit breaker for a remote endpoint.
 *
 * @param endpoint - Remote endpoint URL
 * @param metrics - Metrics implementation
 * @param config - Circuit breaker configuration
 * @returns Instrumented circuit breaker
 */
export function getInstrumentedRemoteCircuitBreaker(endpoint, metrics = noopMetrics, config) {
    let breaker = instrumentedRemoteBreakers.get(endpoint);
    if (!breaker) {
        breaker = new InstrumentedCircuitBreaker(config ?? DEFAULT_CIRCUIT_BREAKER_CONFIG, metrics, { endpoint });
        instrumentedRemoteBreakers.set(endpoint, breaker);
    }
    return breaker;
}
/**
 * Reset all instrumented circuit breakers.
 *
 * @internal This function is intended for testing only. It resets and clears
 * all cached instrumented partition and remote circuit breakers, which is
 * useful for ensuring clean state between test runs. Do not call this in
 * production code.
 */
export function resetAllInstrumentedCircuitBreakers() {
    instrumentedPartitionBreakers.forEach((breaker) => breaker.reset());
    instrumentedPartitionBreakers.clear();
    instrumentedRemoteBreakers.forEach((breaker) => breaker.reset());
    instrumentedRemoteBreakers.clear();
}
//# sourceMappingURL=instrumented-circuit-breaker.js.map