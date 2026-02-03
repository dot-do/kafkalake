/**
 * Retry utilities with exponential backoff and circuit breaker
 */
/**
 * Configuration for retry behavior
 */
export interface RetryConfig {
    /** Maximum number of retry attempts (default: 3) */
    maxRetries: number;
    /** Base delay in milliseconds (default: 100) */
    baseDelayMs: number;
    /** Maximum delay in milliseconds (default: 10000) */
    maxDelayMs: number;
    /** Jitter factor 0-1 to prevent thundering herd (default: 0.1) */
    jitterFactor: number;
    /** Timeout for each request in milliseconds (default: 30000) */
    timeoutMs: number;
}
/**
 * Default retry configuration (frozen to prevent accidental mutation)
 */
export declare const DEFAULT_RETRY_CONFIG: Readonly<RetryConfig>;
/**
 * Calculate delay with exponential backoff and jitter
 *
 * @param attempt - Current attempt number (0-indexed)
 * @param config - Retry configuration
 * @param retryAfterMs - Optional delay from Retry-After header
 * @returns Delay in milliseconds
 */
export declare function calculateBackoff(attempt: number, config?: Readonly<RetryConfig>, retryAfterMs?: number): number;
/**
 * Sleep for a given number of milliseconds
 */
export declare function sleep(ms: number): Promise<void>;
/**
 * Custom fetcher function type - compatible with Cloudflare Service Binding Fetcher
 */
export type FetchFunction = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;
/**
 * Execute a fetch request with retry logic
 *
 * @param url - URL to fetch
 * @param options - Fetch options
 * @param retryConfig - Retry configuration
 * @param customFetch - Optional custom fetch function (e.g., Service Binding fetcher)
 * @returns Response from successful request
 * @throws RetryableError if all retries exhausted
 * @throws PermanentError if permanent error encountered
 */
export declare function fetchWithRetry(url: string, options?: RequestInit, retryConfig?: Partial<RetryConfig>, customFetch?: FetchFunction): Promise<Response>;
/**
 * Circuit breaker states
 */
export type CircuitState = 'closed' | 'open' | 'half-open';
/**
 * Configuration for circuit breaker
 */
export interface CircuitBreakerConfig {
    /** Number of consecutive failures to open the circuit (default: 5) */
    failureThreshold: number;
    /** Time in milliseconds to wait before testing the circuit (default: 30000) */
    resetTimeoutMs: number;
    /** Number of successful requests in half-open to close the circuit (default: 2) */
    successThreshold: number;
}
/**
 * Default circuit breaker configuration (frozen to prevent accidental mutation)
 */
export declare const DEFAULT_CIRCUIT_BREAKER_CONFIG: Readonly<CircuitBreakerConfig>;
/**
 * Circuit breaker for protecting against cascading failures
 */
export declare class CircuitBreaker {
    private state;
    private failures;
    private successes;
    private lastFailureTime;
    private readonly config;
    constructor(config?: Partial<Readonly<CircuitBreakerConfig>>);
    /**
     * Get the current state of the circuit breaker
     */
    getState(): CircuitState;
    /**
     * Get the time when the circuit will reset (if open)
     */
    getResetTime(): number | null;
    /**
     * Get failure statistics
     */
    getStats(): {
        state: CircuitState;
        failures: number;
        successes: number;
        lastFailureTime: number;
    };
    /**
     * Update state based on time (open -> half-open transition)
     */
    private updateState;
    /**
     * Check if a request can proceed
     *
     * @throws CircuitBreakerOpenError if the circuit is open
     */
    canProceed(): boolean;
    /**
     * Record a successful request
     */
    recordSuccess(): void;
    /**
     * Record a failed request
     */
    recordFailure(): void;
    /**
     * Reset the circuit breaker to closed state
     */
    reset(): void;
    /**
     * Execute a function with circuit breaker protection
     *
     * @param fn - Function to execute
     * @returns Result of the function
     * @throws CircuitBreakerOpenError if the circuit is open
     */
    execute<T>(fn: () => Promise<T>): Promise<T>;
}
/**
 * Configuration for the circuit breaker cache
 */
export interface CircuitBreakerCacheConfig {
    /** Maximum number of circuit breakers to keep in cache (default: 1000) */
    maxSize: number;
    /** Time in milliseconds after which unused entries are eligible for cleanup (default: 300000 = 5 minutes) */
    staleTimeMs: number;
    /** Maximum age in milliseconds for entries before they are evicted regardless of access (default: 3600000 = 1 hour) */
    maxAgeMs: number;
    /** Minimum interval in milliseconds between automatic cleanup runs (default: 60000 = 1 minute) */
    cleanupIntervalMs: number;
}
/**
 * Default cache configuration (frozen to prevent accidental mutation)
 */
export declare const DEFAULT_CACHE_CONFIG: Readonly<CircuitBreakerCacheConfig>;
/**
 * Get or create a circuit breaker for a partition
 *
 * @param partitionId - Partition identifier
 * @param config - Circuit breaker configuration
 * @returns Circuit breaker for the partition
 */
export declare function getPartitionCircuitBreaker(partitionId: string, config?: Partial<CircuitBreakerConfig>): CircuitBreaker;
/**
 * Reset all partition circuit breakers.
 *
 * @internal This function is intended for testing only. It resets all cached
 * partition circuit breakers, which is useful for ensuring clean state between
 * test runs. Do not call this in production code.
 */
export declare function resetAllCircuitBreakers(): void;
/**
 * Get partition circuit breaker cache statistics
 */
export declare function getPartitionCircuitBreakerStats(): {
    size: number;
    maxSize: number;
    staleTimeMs: number;
    maxAgeMs: number;
    cleanupIntervalMs: number;
    lastCleanupTime: number;
    autoCleanupRunning: boolean;
};
/**
 * Clean up stale partition circuit breakers
 * @returns Number of entries cleaned up
 */
export declare function cleanupStalePartitionCircuitBreakers(): number;
/**
 * Get or create a circuit breaker for a remote endpoint
 *
 * @param endpoint - Remote endpoint URL
 * @param config - Circuit breaker configuration
 * @returns Circuit breaker for the endpoint
 */
export declare function getRemoteCircuitBreaker(endpoint: string, config?: Partial<CircuitBreakerConfig>): CircuitBreaker;
/**
 * Reset all remote circuit breakers.
 *
 * @internal This function is intended for testing only. It resets all cached
 * remote endpoint circuit breakers, which is useful for ensuring clean state
 * between test runs. Do not call this in production code.
 */
export declare function resetAllRemoteCircuitBreakers(): void;
/**
 * Get remote circuit breaker cache statistics
 */
export declare function getRemoteCircuitBreakerStats(): {
    size: number;
    maxSize: number;
    staleTimeMs: number;
    maxAgeMs: number;
    cleanupIntervalMs: number;
    lastCleanupTime: number;
    autoCleanupRunning: boolean;
};
/**
 * Clean up stale remote circuit breakers
 * @returns Number of entries cleaned up
 */
export declare function cleanupStaleRemoteCircuitBreakers(): number;
/**
 * Start automatic cleanup for partition circuit breakers
 */
export declare function startPartitionCircuitBreakerAutoCleanup(): void;
/**
 * Stop automatic cleanup for partition circuit breakers
 */
export declare function stopPartitionCircuitBreakerAutoCleanup(): void;
/**
 * Start automatic cleanup for remote circuit breakers
 */
export declare function startRemoteCircuitBreakerAutoCleanup(): void;
/**
 * Stop automatic cleanup for remote circuit breakers
 */
export declare function stopRemoteCircuitBreakerAutoCleanup(): void;
/**
 * Create a custom CircuitBreakerCache instance for testing or custom use cases
 */
export declare function createCircuitBreakerCache(config?: Partial<CircuitBreakerCacheConfig>): {
    get: (key: string, breakerConfig?: Partial<CircuitBreakerConfig>) => CircuitBreaker;
    reset: () => void;
    cleanupStale: () => number;
    startAutoCleanup: () => void;
    stopAutoCleanup: () => void;
    isAutoCleanupRunning: () => boolean;
    getStats: () => {
        size: number;
        maxSize: number;
        staleTimeMs: number;
        maxAgeMs: number;
        cleanupIntervalMs: number;
        lastCleanupTime: number;
        autoCleanupRunning: boolean;
    };
    size: number;
};
/**
 * Helper to extract a human-readable error message from a fetch response
 */
export declare function extractErrorMessage(response: Response): Promise<string>;
//# sourceMappingURL=retry.d.ts.map