/**
 * Retry utilities with exponential backoff and circuit breaker
 */
import { RetryableError, PermanentError, CircuitBreakerOpenError, createErrorFromResponse, isNetworkError, } from '../errors.js';
import { DEFAULT_CONFIG } from '../config.js';
/**
 * Default retry configuration (frozen to prevent accidental mutation)
 */
export const DEFAULT_RETRY_CONFIG = Object.freeze({
    maxRetries: DEFAULT_CONFIG.retry.maxRetries,
    baseDelayMs: DEFAULT_CONFIG.retry.baseDelayMs,
    maxDelayMs: DEFAULT_CONFIG.retry.maxDelayMs,
    jitterFactor: DEFAULT_CONFIG.retry.jitterFactor,
    timeoutMs: DEFAULT_CONFIG.retry.defaultTimeoutMs,
});
/**
 * Calculate delay with exponential backoff and jitter
 *
 * @param attempt - Current attempt number (0-indexed)
 * @param config - Retry configuration
 * @param retryAfterMs - Optional delay from Retry-After header
 * @returns Delay in milliseconds
 */
export function calculateBackoff(attempt, config = DEFAULT_RETRY_CONFIG, retryAfterMs) {
    // If server specified a retry delay, respect it (but cap at maxDelayMs)
    if (retryAfterMs !== undefined && retryAfterMs > 0) {
        return Math.min(retryAfterMs, config.maxDelayMs);
    }
    // Exponential backoff: baseDelay * 2^attempt
    const exponentialDelay = config.baseDelayMs * Math.pow(2, attempt);
    // Cap at maximum delay
    const cappedDelay = Math.min(exponentialDelay, config.maxDelayMs);
    // Add jitter: multiply by (1 - jitter) to (1 + jitter)
    const jitter = 1 + (Math.random() * 2 - 1) * config.jitterFactor;
    return Math.floor(cappedDelay * jitter);
}
/**
 * Sleep for a given number of milliseconds
 */
export function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
/**
 * Wrap a fetch request with an AbortController-based timeout.
 *
 * Creates an AbortController that fires after the specified timeout,
 * aborting the underlying fetch request. If the request completes before
 * the timeout, the timer is cleared to avoid leaking resources.
 *
 * @param url - URL to fetch
 * @param options - Standard fetch options (method, headers, body, etc.)
 * @param timeoutMs - Maximum time in milliseconds before aborting the request
 * @param customFetch - Optional custom fetch function (e.g., Cloudflare Service Binding fetcher)
 * @returns Response from the successful fetch
 * @throws RetryableError with status 408 if the request times out
 */
async function fetchWithTimeout(url, options, timeoutMs, customFetch) {
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), timeoutMs);
    // Use custom fetch function if provided (e.g., Service Binding fetcher)
    const fetchFn = customFetch ?? fetch;
    try {
        const response = await fetchFn(url, {
            ...options,
            signal: controller.signal,
        });
        return response;
    }
    catch (error) {
        if (error instanceof Error && error.name === 'AbortError') {
            throw new RetryableError(`Request timed out after ${timeoutMs}ms`, {
                statusCode: 408,
            });
        }
        throw error;
    }
    finally {
        clearTimeout(timeoutId);
    }
}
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
export async function fetchWithRetry(url, options = {}, retryConfig = {}, customFetch) {
    const config = { ...DEFAULT_RETRY_CONFIG, ...retryConfig };
    let lastError;
    for (let attempt = 0; attempt <= config.maxRetries; attempt++) {
        try {
            const response = await fetchWithTimeout(url, options, config.timeoutMs, customFetch);
            // Check if response is successful
            if (response.ok) {
                return response;
            }
            // Create appropriate error from response
            const error = createErrorFromResponse(response, `Request to ${url} failed`, attempt);
            // Don't retry permanent errors
            if (error instanceof PermanentError) {
                throw error;
            }
            lastError = error;
            // If this was the last attempt, throw
            if (attempt === config.maxRetries) {
                throw error;
            }
            // Calculate delay and wait
            const delay = calculateBackoff(attempt, config, error instanceof RetryableError ? error.retryAfterMs : undefined);
            await sleep(delay);
        }
        catch (error) {
            // Don't retry permanent errors
            if (error instanceof PermanentError) {
                throw error;
            }
            // Check if it's a network error (retryable)
            if (isNetworkError(error)) {
                lastError = new RetryableError(`Network error: ${error instanceof Error ? error.message : String(error)}`, { attempts: attempt, cause: error instanceof Error ? error : undefined });
                // If this was the last attempt, throw
                if (attempt === config.maxRetries) {
                    throw lastError;
                }
                // Wait before retry
                const delay = calculateBackoff(attempt, config);
                await sleep(delay);
                continue;
            }
            // Re-throw if it's already a RetryableError and we've exhausted retries
            if (error instanceof RetryableError) {
                if (attempt === config.maxRetries) {
                    throw error;
                }
                lastError = error;
                const delay = calculateBackoff(attempt, config, error.retryAfterMs);
                await sleep(delay);
                continue;
            }
            // Unknown error - don't retry
            throw error;
        }
    }
    // Should not reach here, but throw last error just in case
    throw lastError ?? new Error('Retry loop completed without success or error');
}
/**
 * Default circuit breaker configuration (frozen to prevent accidental mutation)
 */
export const DEFAULT_CIRCUIT_BREAKER_CONFIG = Object.freeze({
    failureThreshold: DEFAULT_CONFIG.circuitBreaker.failureThreshold,
    resetTimeoutMs: DEFAULT_CONFIG.circuitBreaker.resetTimeMs,
    successThreshold: DEFAULT_CONFIG.circuitBreaker.successThreshold,
});
/**
 * Circuit breaker for protecting against cascading failures
 */
export class CircuitBreaker {
    state = 'closed';
    failures = 0;
    successes = 0;
    lastFailureTime = 0;
    config;
    constructor(config = {}) {
        this.config = Object.freeze({ ...DEFAULT_CIRCUIT_BREAKER_CONFIG, ...config });
    }
    /**
     * Get the current state of the circuit breaker
     */
    getState() {
        this.updateState();
        return this.state;
    }
    /**
     * Get the time when the circuit will reset (if open)
     */
    getResetTime() {
        if (this.state === 'open') {
            return this.lastFailureTime + this.config.resetTimeoutMs;
        }
        return null;
    }
    /**
     * Get failure statistics
     */
    getStats() {
        this.updateState();
        return {
            state: this.state,
            failures: this.failures,
            successes: this.successes,
            lastFailureTime: this.lastFailureTime,
        };
    }
    /**
     * Update state based on time (open -> half-open transition)
     */
    updateState() {
        if (this.state === 'open') {
            const now = Date.now();
            if (now >= this.lastFailureTime + this.config.resetTimeoutMs) {
                this.state = 'half-open';
                this.successes = 0;
            }
        }
    }
    /**
     * Check if a request can proceed
     *
     * @throws CircuitBreakerOpenError if the circuit is open
     */
    canProceed() {
        this.updateState();
        if (this.state === 'open') {
            const resetAt = this.lastFailureTime + this.config.resetTimeoutMs;
            throw new CircuitBreakerOpenError(`Circuit breaker is open. Will reset at ${new Date(resetAt).toISOString()}`, resetAt);
        }
        return true;
    }
    /**
     * Record a successful request
     */
    recordSuccess() {
        this.updateState();
        if (this.state === 'half-open') {
            this.successes++;
            if (this.successes >= this.config.successThreshold) {
                this.state = 'closed';
                this.failures = 0;
                this.successes = 0;
            }
        }
        else if (this.state === 'closed') {
            // Reset failure count on success
            this.failures = 0;
        }
    }
    /**
     * Record a failed request
     */
    recordFailure() {
        this.failures++;
        this.lastFailureTime = Date.now();
        if (this.state === 'half-open') {
            // Any failure in half-open state reopens the circuit
            this.state = 'open';
            this.successes = 0;
        }
        else if (this.failures >= this.config.failureThreshold) {
            this.state = 'open';
        }
    }
    /**
     * Reset the circuit breaker to closed state
     */
    reset() {
        this.state = 'closed';
        this.failures = 0;
        this.successes = 0;
        this.lastFailureTime = 0;
    }
    /**
     * Execute a function with circuit breaker protection
     *
     * @param fn - Function to execute
     * @returns Result of the function
     * @throws CircuitBreakerOpenError if the circuit is open
     */
    async execute(fn) {
        this.canProceed();
        try {
            const result = await fn();
            this.recordSuccess();
            return result;
        }
        catch (error) {
            // Only record failure for retryable errors
            if (error instanceof RetryableError || isNetworkError(error)) {
                this.recordFailure();
            }
            throw error;
        }
    }
}
/**
 * Default cache configuration (frozen to prevent accidental mutation)
 */
export const DEFAULT_CACHE_CONFIG = Object.freeze({
    maxSize: DEFAULT_CONFIG.circuitBreaker.cacheMaxSize,
    staleTimeMs: DEFAULT_CONFIG.circuitBreaker.cacheStaleTimeMs,
    maxAgeMs: DEFAULT_CONFIG.circuitBreaker.cacheMaxAgeMs,
    cleanupIntervalMs: DEFAULT_CONFIG.circuitBreaker.cacheCleanupIntervalMs,
});
/**
 * LRU cache for circuit breakers with automatic eviction and TTL-based cleanup
 */
class CircuitBreakerCache {
    cache = new Map();
    config;
    /** Timestamp of last cleanup run */
    lastCleanupTime = 0;
    /** Timer ID for periodic cleanup (if started) */
    cleanupTimerId = null;
    constructor(config = {}) {
        this.config = Object.freeze({ ...DEFAULT_CACHE_CONFIG, ...config });
    }
    /**
     * Get or create a circuit breaker for a key
     *
     * Performs lazy cleanup on access if enough time has passed since last cleanup.
     */
    get(key, breakerConfig) {
        const now = Date.now();
        // Perform lazy cleanup if enough time has passed
        this.lazyCleanup(now);
        let entry = this.cache.get(key);
        if (entry) {
            // Check if entry has exceeded maxAge
            if (now - entry.createdAt > this.config.maxAgeMs) {
                // Entry expired by TTL, remove and create new one
                this.cache.delete(key);
                entry = undefined;
            }
            else {
                // Update last accessed time (LRU tracking)
                entry.lastAccessed = now;
                // Move to end to maintain insertion order (most recently used at end)
                this.cache.delete(key);
                this.cache.set(key, entry);
                return entry.breaker;
            }
        }
        // Create new entry
        const breaker = new CircuitBreaker(breakerConfig);
        entry = { breaker, createdAt: now, lastAccessed: now };
        // Evict if necessary before adding new entry
        this.evictIfNeeded(now);
        this.cache.set(key, entry);
        return breaker;
    }
    /**
     * Perform lazy cleanup if enough time has passed since last cleanup.
     * This is called on every access to ensure the cache doesn't grow unbounded.
     */
    lazyCleanup(now) {
        if (now - this.lastCleanupTime < this.config.cleanupIntervalMs) {
            return;
        }
        this.lastCleanupTime = now;
        this.cleanupExpired(now);
    }
    /**
     * Remove all entries that have exceeded their TTL (maxAge) or are stale.
     * This does not interfere with active circuit breakers that are still within their TTL.
     *
     * @param now - Current timestamp
     * @returns Number of entries cleaned up
     */
    cleanupExpired(now) {
        let cleaned = 0;
        for (const [key, entry] of this.cache) {
            // Remove entries that exceeded maxAge (TTL-based)
            if (now - entry.createdAt > this.config.maxAgeMs) {
                this.cache.delete(key);
                cleaned++;
                continue;
            }
            // Remove stale entries (not accessed recently)
            if (now - entry.lastAccessed > this.config.staleTimeMs) {
                this.cache.delete(key);
                cleaned++;
            }
        }
        return cleaned;
    }
    /**
     * Evict entries if cache exceeds max size
     * Uses LRU eviction - removes oldest entries first
     */
    evictIfNeeded(now) {
        if (this.cache.size < this.config.maxSize) {
            return;
        }
        // Evict at least 10% of entries to avoid frequent evictions
        const targetSize = Math.floor(this.config.maxSize * 0.9);
        // First, try to evict expired entries (exceeded maxAge)
        for (const [key, entry] of this.cache) {
            if (this.cache.size <= targetSize)
                break;
            if (now - entry.createdAt > this.config.maxAgeMs) {
                this.cache.delete(key);
            }
        }
        // Next, try to evict stale entries (not accessed recently)
        for (const [key, entry] of this.cache) {
            if (this.cache.size <= targetSize)
                break;
            if (now - entry.lastAccessed > this.config.staleTimeMs) {
                this.cache.delete(key);
            }
        }
        // If still over target, evict oldest entries (LRU)
        // Map iteration order is insertion order, so first entries are oldest
        for (const key of this.cache.keys()) {
            if (this.cache.size <= targetSize)
                break;
            this.cache.delete(key);
        }
    }
    /**
     * Reset all circuit breakers and clear the cache
     */
    reset() {
        this.stopAutoCleanup();
        this.cache.forEach((entry) => entry.breaker.reset());
        this.cache.clear();
        this.lastCleanupTime = 0;
    }
    /**
     * Clean up stale and expired entries
     *
     * @returns Number of entries cleaned up
     */
    cleanupStale() {
        const now = Date.now();
        this.lastCleanupTime = now;
        return this.cleanupExpired(now);
    }
    /**
     * Start periodic automatic cleanup
     *
     * The cleanup runs at the configured cleanupIntervalMs.
     * Call stopAutoCleanup() to stop the periodic cleanup.
     *
     * Note: In most cases, lazy cleanup on access is sufficient.
     * Use this only if you need guaranteed cleanup even when the cache is not accessed.
     */
    startAutoCleanup() {
        if (this.cleanupTimerId !== null) {
            return; // Already running
        }
        this.cleanupTimerId = setInterval(() => {
            this.cleanupStale();
        }, this.config.cleanupIntervalMs);
        // Ensure the timer doesn't prevent the process from exiting
        if (typeof this.cleanupTimerId === 'object' && 'unref' in this.cleanupTimerId) {
            this.cleanupTimerId.unref();
        }
    }
    /**
     * Stop periodic automatic cleanup
     */
    stopAutoCleanup() {
        if (this.cleanupTimerId !== null) {
            clearInterval(this.cleanupTimerId);
            this.cleanupTimerId = null;
        }
    }
    /**
     * Check if automatic cleanup is running
     */
    isAutoCleanupRunning() {
        return this.cleanupTimerId !== null;
    }
    /**
     * Get the current size of the cache
     */
    get size() {
        return this.cache.size;
    }
    /**
     * Get cache statistics for monitoring
     */
    getStats() {
        return {
            size: this.cache.size,
            maxSize: this.config.maxSize,
            staleTimeMs: this.config.staleTimeMs,
            maxAgeMs: this.config.maxAgeMs,
            cleanupIntervalMs: this.config.cleanupIntervalMs,
            lastCleanupTime: this.lastCleanupTime,
            autoCleanupRunning: this.cleanupTimerId !== null,
        };
    }
}
/**
 * Global circuit breaker cache for partition DOs (keyed by partition ID)
 */
const partitionCircuitBreakers = new CircuitBreakerCache();
/**
 * Get or create a circuit breaker for a partition
 *
 * @param partitionId - Partition identifier
 * @param config - Circuit breaker configuration
 * @returns Circuit breaker for the partition
 */
export function getPartitionCircuitBreaker(partitionId, config) {
    return partitionCircuitBreakers.get(partitionId, config);
}
/**
 * Reset all partition circuit breakers.
 *
 * @internal This function is intended for testing only. It resets all cached
 * partition circuit breakers, which is useful for ensuring clean state between
 * test runs. Do not call this in production code.
 */
export function resetAllCircuitBreakers() {
    partitionCircuitBreakers.reset();
}
/**
 * Get partition circuit breaker cache statistics
 */
export function getPartitionCircuitBreakerStats() {
    return partitionCircuitBreakers.getStats();
}
/**
 * Clean up stale partition circuit breakers
 * @returns Number of entries cleaned up
 */
export function cleanupStalePartitionCircuitBreakers() {
    return partitionCircuitBreakers.cleanupStale();
}
/**
 * Global circuit breaker cache for remote API endpoints (keyed by endpoint URL)
 */
const remoteCircuitBreakers = new CircuitBreakerCache();
/**
 * Get or create a circuit breaker for a remote endpoint
 *
 * @param endpoint - Remote endpoint URL
 * @param config - Circuit breaker configuration
 * @returns Circuit breaker for the endpoint
 */
export function getRemoteCircuitBreaker(endpoint, config) {
    return remoteCircuitBreakers.get(endpoint, config);
}
/**
 * Reset all remote circuit breakers.
 *
 * @internal This function is intended for testing only. It resets all cached
 * remote endpoint circuit breakers, which is useful for ensuring clean state
 * between test runs. Do not call this in production code.
 */
export function resetAllRemoteCircuitBreakers() {
    remoteCircuitBreakers.reset();
}
/**
 * Get remote circuit breaker cache statistics
 */
export function getRemoteCircuitBreakerStats() {
    return remoteCircuitBreakers.getStats();
}
/**
 * Clean up stale remote circuit breakers
 * @returns Number of entries cleaned up
 */
export function cleanupStaleRemoteCircuitBreakers() {
    return remoteCircuitBreakers.cleanupStale();
}
/**
 * Start automatic cleanup for partition circuit breakers
 */
export function startPartitionCircuitBreakerAutoCleanup() {
    partitionCircuitBreakers.startAutoCleanup();
}
/**
 * Stop automatic cleanup for partition circuit breakers
 */
export function stopPartitionCircuitBreakerAutoCleanup() {
    partitionCircuitBreakers.stopAutoCleanup();
}
/**
 * Start automatic cleanup for remote circuit breakers
 */
export function startRemoteCircuitBreakerAutoCleanup() {
    remoteCircuitBreakers.startAutoCleanup();
}
/**
 * Stop automatic cleanup for remote circuit breakers
 */
export function stopRemoteCircuitBreakerAutoCleanup() {
    remoteCircuitBreakers.stopAutoCleanup();
}
/**
 * Create a custom CircuitBreakerCache instance for testing or custom use cases
 */
export function createCircuitBreakerCache(config) {
    return new CircuitBreakerCache(config);
}
/**
 * Helper to extract a human-readable error message from a fetch response
 */
export async function extractErrorMessage(response) {
    try {
        const contentType = response.headers.get('content-type');
        if (contentType?.includes('application/json')) {
            const json = await response.json();
            return json.error || json.message || response.statusText;
        }
        const text = await response.text();
        return text || response.statusText;
    }
    catch {
        return response.statusText;
    }
}
//# sourceMappingURL=retry.js.map