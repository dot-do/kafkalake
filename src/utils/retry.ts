/**
 * Retry utilities with exponential backoff and circuit breaker
 */

import {
  RetryableError,
  PermanentError,
  CircuitBreakerOpenError,
  createErrorFromResponse,
  isNetworkError,
} from '../errors.js'
import { DEFAULT_CONFIG } from '../config.js'

/**
 * Configuration for retry behavior
 */
export interface RetryConfig {
  /** Maximum number of retry attempts (default: 3) */
  maxRetries: number
  /** Base delay in milliseconds (default: 100) */
  baseDelayMs: number
  /** Maximum delay in milliseconds (default: 10000) */
  maxDelayMs: number
  /** Jitter factor 0-1 to prevent thundering herd (default: 0.1) */
  jitterFactor: number
  /** Timeout for each request in milliseconds (default: 30000) */
  timeoutMs: number
}

/**
 * Default retry configuration (frozen to prevent accidental mutation)
 */
export const DEFAULT_RETRY_CONFIG: Readonly<RetryConfig> = Object.freeze({
  maxRetries: DEFAULT_CONFIG.retry.maxRetries,
  baseDelayMs: DEFAULT_CONFIG.retry.baseDelayMs,
  maxDelayMs: DEFAULT_CONFIG.retry.maxDelayMs,
  jitterFactor: DEFAULT_CONFIG.retry.jitterFactor,
  timeoutMs: DEFAULT_CONFIG.retry.defaultTimeoutMs,
})

/**
 * Calculate delay with exponential backoff and jitter
 *
 * @param attempt - Current attempt number (0-indexed)
 * @param config - Retry configuration
 * @param retryAfterMs - Optional delay from Retry-After header
 * @returns Delay in milliseconds
 */
export function calculateBackoff(
  attempt: number,
  config: Readonly<RetryConfig> = DEFAULT_RETRY_CONFIG,
  retryAfterMs?: number
): number {
  // If server specified a retry delay, respect it (but cap at maxDelayMs)
  if (retryAfterMs !== undefined && retryAfterMs > 0) {
    return Math.min(retryAfterMs, config.maxDelayMs)
  }

  // Exponential backoff: baseDelay * 2^attempt
  const exponentialDelay = config.baseDelayMs * Math.pow(2, attempt)

  // Cap at maximum delay
  const cappedDelay = Math.min(exponentialDelay, config.maxDelayMs)

  // Add jitter: multiply by (1 - jitter) to (1 + jitter)
  const jitter = 1 + (Math.random() * 2 - 1) * config.jitterFactor

  return Math.floor(cappedDelay * jitter)
}

/**
 * Sleep for a given number of milliseconds
 */
export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

/**
 * Custom fetcher function type - compatible with Cloudflare Service Binding Fetcher
 */
export type FetchFunction = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>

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
async function fetchWithTimeout(
  url: string,
  options: RequestInit,
  timeoutMs: number,
  customFetch?: FetchFunction
): Promise<Response> {
  const controller = new AbortController()
  const timeoutId = setTimeout(() => controller.abort(), timeoutMs)

  // Use custom fetch function if provided (e.g., Service Binding fetcher)
  const fetchFn = customFetch ?? fetch

  try {
    const response = await fetchFn(url, {
      ...options,
      signal: controller.signal,
    })
    return response
  } catch (error) {
    if (error instanceof Error && error.name === 'AbortError') {
      throw new RetryableError(`Request timed out after ${timeoutMs}ms`, {
        statusCode: 408,
      })
    }
    throw error
  } finally {
    clearTimeout(timeoutId)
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
export async function fetchWithRetry(
  url: string,
  options: RequestInit = {},
  retryConfig: Partial<RetryConfig> = {},
  customFetch?: FetchFunction
): Promise<Response> {
  const config = { ...DEFAULT_RETRY_CONFIG, ...retryConfig }
  let lastError: Error | undefined

  for (let attempt = 0; attempt <= config.maxRetries; attempt++) {
    try {
      const response = await fetchWithTimeout(url, options, config.timeoutMs, customFetch)

      // Check if response is successful
      if (response.ok) {
        return response
      }

      // Create appropriate error from response
      const error = createErrorFromResponse(
        response,
        `Request to ${url} failed`,
        attempt
      )

      // Don't retry permanent errors
      if (error instanceof PermanentError) {
        throw error
      }

      lastError = error

      // If this was the last attempt, throw
      if (attempt === config.maxRetries) {
        throw error
      }

      // Calculate delay and wait
      const delay = calculateBackoff(
        attempt,
        config,
        error instanceof RetryableError ? error.retryAfterMs : undefined
      )
      await sleep(delay)
    } catch (error) {
      // Don't retry permanent errors
      if (error instanceof PermanentError) {
        throw error
      }

      // Check if it's a network error (retryable)
      if (isNetworkError(error)) {
        lastError = new RetryableError(
          `Network error: ${error instanceof Error ? error.message : String(error)}`,
          error instanceof Error ? { attempts: attempt, cause: error } : { attempts: attempt }
        )

        // If this was the last attempt, throw
        if (attempt === config.maxRetries) {
          throw lastError
        }

        // Wait before retry
        const delay = calculateBackoff(attempt, config)
        await sleep(delay)
        continue
      }

      // Re-throw if it's already a RetryableError and we've exhausted retries
      if (error instanceof RetryableError) {
        if (attempt === config.maxRetries) {
          throw error
        }
        lastError = error
        const delay = calculateBackoff(attempt, config, error.retryAfterMs)
        await sleep(delay)
        continue
      }

      // Unknown error - don't retry
      throw error
    }
  }

  // Should not reach here, but throw last error just in case
  throw lastError ?? new Error('Retry loop completed without success or error')
}

/**
 * Circuit breaker states
 */
export type CircuitState = 'closed' | 'open' | 'half-open'

/**
 * Configuration for circuit breaker
 */
export interface CircuitBreakerConfig {
  /** Number of consecutive failures to open the circuit (default: 5) */
  failureThreshold: number
  /** Time in milliseconds to wait before testing the circuit (default: 30000) */
  resetTimeoutMs: number
  /** Number of successful requests in half-open to close the circuit (default: 2) */
  successThreshold: number
}

/**
 * Default circuit breaker configuration (frozen to prevent accidental mutation)
 */
export const DEFAULT_CIRCUIT_BREAKER_CONFIG: Readonly<CircuitBreakerConfig> = Object.freeze({
  failureThreshold: DEFAULT_CONFIG.circuitBreaker.failureThreshold,
  resetTimeoutMs: DEFAULT_CONFIG.circuitBreaker.resetTimeMs,
  successThreshold: DEFAULT_CONFIG.circuitBreaker.successThreshold,
})

/**
 * Circuit breaker for protecting against cascading failures
 */
export class CircuitBreaker {
  private state: CircuitState = 'closed'
  private failures = 0
  private successes = 0
  private lastFailureTime = 0
  private readonly config: Readonly<CircuitBreakerConfig>

  constructor(config: Partial<Readonly<CircuitBreakerConfig>> = {}) {
    this.config = Object.freeze({ ...DEFAULT_CIRCUIT_BREAKER_CONFIG, ...config })
  }

  /**
   * Get the current state of the circuit breaker
   */
  getState(): CircuitState {
    this.updateState()
    return this.state
  }

  /**
   * Get the time when the circuit will reset (if open)
   */
  getResetTime(): number | null {
    if (this.state === 'open') {
      return this.lastFailureTime + this.config.resetTimeoutMs
    }
    return null
  }

  /**
   * Get failure statistics
   */
  getStats(): {
    state: CircuitState
    failures: number
    successes: number
    lastFailureTime: number
  } {
    this.updateState()
    return {
      state: this.state,
      failures: this.failures,
      successes: this.successes,
      lastFailureTime: this.lastFailureTime,
    }
  }

  /**
   * Update state based on time (open -> half-open transition)
   */
  private updateState(): void {
    if (this.state === 'open') {
      const now = Date.now()
      if (now >= this.lastFailureTime + this.config.resetTimeoutMs) {
        this.state = 'half-open'
        this.successes = 0
      }
    }
  }

  /**
   * Check if a request can proceed
   *
   * @throws CircuitBreakerOpenError if the circuit is open
   */
  canProceed(): boolean {
    this.updateState()

    if (this.state === 'open') {
      const resetAt = this.lastFailureTime + this.config.resetTimeoutMs
      throw new CircuitBreakerOpenError(
        `Circuit breaker is open. Will reset at ${new Date(resetAt).toISOString()}`,
        resetAt
      )
    }

    return true
  }

  /**
   * Record a successful request
   */
  recordSuccess(): void {
    this.updateState()

    if (this.state === 'half-open') {
      this.successes++
      if (this.successes >= this.config.successThreshold) {
        this.state = 'closed'
        this.failures = 0
        this.successes = 0
      }
    } else if (this.state === 'closed') {
      // Reset failure count on success
      this.failures = 0
    }
  }

  /**
   * Record a failed request
   */
  recordFailure(): void {
    this.failures++
    this.lastFailureTime = Date.now()

    if (this.state === 'half-open') {
      // Any failure in half-open state reopens the circuit
      this.state = 'open'
      this.successes = 0
    } else if (this.failures >= this.config.failureThreshold) {
      this.state = 'open'
    }
  }

  /**
   * Reset the circuit breaker to closed state
   */
  reset(): void {
    this.state = 'closed'
    this.failures = 0
    this.successes = 0
    this.lastFailureTime = 0
  }

  /**
   * Execute a function with circuit breaker protection
   *
   * @param fn - Function to execute
   * @returns Result of the function
   * @throws CircuitBreakerOpenError if the circuit is open
   */
  async execute<T>(fn: () => Promise<T>): Promise<T> {
    this.canProceed()

    try {
      const result = await fn()
      this.recordSuccess()
      return result
    } catch (error) {
      // Only record failure for retryable errors
      if (error instanceof RetryableError || isNetworkError(error)) {
        this.recordFailure()
      }
      throw error
    }
  }
}

/**
 * Configuration for the circuit breaker cache
 */
export interface CircuitBreakerCacheConfig {
  /** Maximum number of circuit breakers to keep in cache (default: 1000) */
  maxSize: number
  /** Time in milliseconds after which unused entries are eligible for cleanup (default: 300000 = 5 minutes) */
  staleTimeMs: number
  /** Maximum age in milliseconds for entries before they are evicted regardless of access (default: 3600000 = 1 hour) */
  maxAgeMs: number
  /** Minimum interval in milliseconds between automatic cleanup runs (default: 60000 = 1 minute) */
  cleanupIntervalMs: number
}

/**
 * Default cache configuration (frozen to prevent accidental mutation)
 */
export const DEFAULT_CACHE_CONFIG: Readonly<CircuitBreakerCacheConfig> = Object.freeze({
  maxSize: DEFAULT_CONFIG.circuitBreaker.cacheMaxSize,
  staleTimeMs: DEFAULT_CONFIG.circuitBreaker.cacheStaleTimeMs,
  maxAgeMs: DEFAULT_CONFIG.circuitBreaker.cacheMaxAgeMs,
  cleanupIntervalMs: DEFAULT_CONFIG.circuitBreaker.cacheCleanupIntervalMs,
})

/**
 * Entry in the circuit breaker cache with LRU tracking and TTL
 */
interface CircuitBreakerCacheEntry {
  breaker: CircuitBreaker
  /** Timestamp when the entry was created */
  createdAt: number
  /** Timestamp when the entry was last accessed */
  lastAccessed: number
}

/**
 * LRU cache for circuit breakers with automatic eviction and TTL-based cleanup
 */
class CircuitBreakerCache {
  private cache = new Map<string, CircuitBreakerCacheEntry>()
  private readonly config: Readonly<CircuitBreakerCacheConfig>
  /** Timestamp of last cleanup run */
  private lastCleanupTime = 0
  /** Timer ID for periodic cleanup (if started) */
  private cleanupTimerId: ReturnType<typeof setInterval> | null = null

  constructor(config: Partial<Readonly<CircuitBreakerCacheConfig>> = {}) {
    this.config = Object.freeze({ ...DEFAULT_CACHE_CONFIG, ...config })
  }

  /**
   * Get or create a circuit breaker for a key
   *
   * Performs lazy cleanup on access if enough time has passed since last cleanup.
   */
  get(key: string, breakerConfig?: Partial<CircuitBreakerConfig>): CircuitBreaker {
    const now = Date.now()

    // Perform lazy cleanup if enough time has passed
    this.lazyCleanup(now)

    let entry = this.cache.get(key)

    if (entry) {
      // Check if entry has exceeded maxAge
      if (now - entry.createdAt > this.config.maxAgeMs) {
        // Entry expired by TTL, remove and create new one
        this.cache.delete(key)
        entry = undefined
      } else {
        // Update last accessed time (LRU tracking)
        entry.lastAccessed = now
        // Move to end to maintain insertion order (most recently used at end)
        this.cache.delete(key)
        this.cache.set(key, entry)
        return entry.breaker
      }
    }

    // Create new entry
    const breaker = new CircuitBreaker(breakerConfig)
    entry = { breaker, createdAt: now, lastAccessed: now }

    // Evict if necessary before adding new entry
    this.evictIfNeeded(now)

    this.cache.set(key, entry)
    return breaker
  }

  /**
   * Perform lazy cleanup if enough time has passed since last cleanup.
   * This is called on every access to ensure the cache doesn't grow unbounded.
   */
  private lazyCleanup(now: number): void {
    if (now - this.lastCleanupTime < this.config.cleanupIntervalMs) {
      return
    }

    this.lastCleanupTime = now
    this.cleanupExpired(now)
  }

  /**
   * Remove all entries that have exceeded their TTL (maxAge) or are stale.
   * This does not interfere with active circuit breakers that are still within their TTL.
   *
   * @param now - Current timestamp
   * @returns Number of entries cleaned up
   */
  private cleanupExpired(now: number): number {
    let cleaned = 0

    for (const [key, entry] of this.cache) {
      // Remove entries that exceeded maxAge (TTL-based)
      if (now - entry.createdAt > this.config.maxAgeMs) {
        this.cache.delete(key)
        cleaned++
        continue
      }
      // Remove stale entries (not accessed recently)
      if (now - entry.lastAccessed > this.config.staleTimeMs) {
        this.cache.delete(key)
        cleaned++
      }
    }

    return cleaned
  }

  /**
   * Evict entries if cache exceeds max size
   * Uses LRU eviction - removes oldest entries first
   */
  private evictIfNeeded(now: number): void {
    if (this.cache.size < this.config.maxSize) {
      return
    }

    // Evict at least 10% of entries to avoid frequent evictions
    const targetSize = Math.floor(this.config.maxSize * 0.9)

    // First, try to evict expired entries (exceeded maxAge)
    for (const [key, entry] of this.cache) {
      if (this.cache.size <= targetSize) break
      if (now - entry.createdAt > this.config.maxAgeMs) {
        this.cache.delete(key)
      }
    }

    // Next, try to evict stale entries (not accessed recently)
    for (const [key, entry] of this.cache) {
      if (this.cache.size <= targetSize) break
      if (now - entry.lastAccessed > this.config.staleTimeMs) {
        this.cache.delete(key)
      }
    }

    // If still over target, evict oldest entries (LRU)
    // Map iteration order is insertion order, so first entries are oldest
    for (const key of this.cache.keys()) {
      if (this.cache.size <= targetSize) break
      this.cache.delete(key)
    }
  }

  /**
   * Reset all circuit breakers and clear the cache
   */
  reset(): void {
    this.stopAutoCleanup()
    this.cache.forEach((entry) => entry.breaker.reset())
    this.cache.clear()
    this.lastCleanupTime = 0
  }

  /**
   * Clean up stale and expired entries
   *
   * @returns Number of entries cleaned up
   */
  cleanupStale(): number {
    const now = Date.now()
    this.lastCleanupTime = now
    return this.cleanupExpired(now)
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
  startAutoCleanup(): void {
    if (this.cleanupTimerId !== null) {
      return // Already running
    }

    this.cleanupTimerId = setInterval(() => {
      this.cleanupStale()
    }, this.config.cleanupIntervalMs)

    // Ensure the timer doesn't prevent the process from exiting
    if (typeof this.cleanupTimerId === 'object' && 'unref' in this.cleanupTimerId) {
      this.cleanupTimerId.unref()
    }
  }

  /**
   * Stop periodic automatic cleanup
   */
  stopAutoCleanup(): void {
    if (this.cleanupTimerId !== null) {
      clearInterval(this.cleanupTimerId)
      this.cleanupTimerId = null
    }
  }

  /**
   * Check if automatic cleanup is running
   */
  isAutoCleanupRunning(): boolean {
    return this.cleanupTimerId !== null
  }

  /**
   * Get the current size of the cache
   */
  get size(): number {
    return this.cache.size
  }

  /**
   * Get cache statistics for monitoring
   */
  getStats(): {
    size: number
    maxSize: number
    staleTimeMs: number
    maxAgeMs: number
    cleanupIntervalMs: number
    lastCleanupTime: number
    autoCleanupRunning: boolean
  } {
    return {
      size: this.cache.size,
      maxSize: this.config.maxSize,
      staleTimeMs: this.config.staleTimeMs,
      maxAgeMs: this.config.maxAgeMs,
      cleanupIntervalMs: this.config.cleanupIntervalMs,
      lastCleanupTime: this.lastCleanupTime,
      autoCleanupRunning: this.cleanupTimerId !== null,
    }
  }
}

/**
 * Global circuit breaker cache for partition DOs (keyed by partition ID)
 */
const partitionCircuitBreakers = new CircuitBreakerCache()

/**
 * Get or create a circuit breaker for a partition
 *
 * @param partitionId - Partition identifier
 * @param config - Circuit breaker configuration
 * @returns Circuit breaker for the partition
 */
export function getPartitionCircuitBreaker(
  partitionId: string,
  config?: Partial<CircuitBreakerConfig>
): CircuitBreaker {
  return partitionCircuitBreakers.get(partitionId, config)
}

/**
 * Reset all partition circuit breakers.
 *
 * @internal This function is intended for testing only. It resets all cached
 * partition circuit breakers, which is useful for ensuring clean state between
 * test runs. Do not call this in production code.
 */
export function resetAllCircuitBreakers(): void {
  partitionCircuitBreakers.reset()
}

/**
 * Get partition circuit breaker cache statistics
 */
export function getPartitionCircuitBreakerStats(): {
  size: number
  maxSize: number
  staleTimeMs: number
  maxAgeMs: number
  cleanupIntervalMs: number
  lastCleanupTime: number
  autoCleanupRunning: boolean
} {
  return partitionCircuitBreakers.getStats()
}

/**
 * Clean up stale partition circuit breakers
 * @returns Number of entries cleaned up
 */
export function cleanupStalePartitionCircuitBreakers(): number {
  return partitionCircuitBreakers.cleanupStale()
}

/**
 * Global circuit breaker cache for remote API endpoints (keyed by endpoint URL)
 */
const remoteCircuitBreakers = new CircuitBreakerCache()

/**
 * Get or create a circuit breaker for a remote endpoint
 *
 * @param endpoint - Remote endpoint URL
 * @param config - Circuit breaker configuration
 * @returns Circuit breaker for the endpoint
 */
export function getRemoteCircuitBreaker(
  endpoint: string,
  config?: Partial<CircuitBreakerConfig>
): CircuitBreaker {
  return remoteCircuitBreakers.get(endpoint, config)
}

/**
 * Reset all remote circuit breakers.
 *
 * @internal This function is intended for testing only. It resets all cached
 * remote endpoint circuit breakers, which is useful for ensuring clean state
 * between test runs. Do not call this in production code.
 */
export function resetAllRemoteCircuitBreakers(): void {
  remoteCircuitBreakers.reset()
}

/**
 * Get remote circuit breaker cache statistics
 */
export function getRemoteCircuitBreakerStats(): {
  size: number
  maxSize: number
  staleTimeMs: number
  maxAgeMs: number
  cleanupIntervalMs: number
  lastCleanupTime: number
  autoCleanupRunning: boolean
} {
  return remoteCircuitBreakers.getStats()
}

/**
 * Clean up stale remote circuit breakers
 * @returns Number of entries cleaned up
 */
export function cleanupStaleRemoteCircuitBreakers(): number {
  return remoteCircuitBreakers.cleanupStale()
}

/**
 * Start automatic cleanup for partition circuit breakers
 */
export function startPartitionCircuitBreakerAutoCleanup(): void {
  partitionCircuitBreakers.startAutoCleanup()
}

/**
 * Stop automatic cleanup for partition circuit breakers
 */
export function stopPartitionCircuitBreakerAutoCleanup(): void {
  partitionCircuitBreakers.stopAutoCleanup()
}

/**
 * Start automatic cleanup for remote circuit breakers
 */
export function startRemoteCircuitBreakerAutoCleanup(): void {
  remoteCircuitBreakers.startAutoCleanup()
}

/**
 * Stop automatic cleanup for remote circuit breakers
 */
export function stopRemoteCircuitBreakerAutoCleanup(): void {
  remoteCircuitBreakers.stopAutoCleanup()
}

/**
 * Create a custom CircuitBreakerCache instance for testing or custom use cases
 */
export function createCircuitBreakerCache(
  config?: Partial<CircuitBreakerCacheConfig>
): {
  get: (key: string, breakerConfig?: Partial<CircuitBreakerConfig>) => CircuitBreaker
  reset: () => void
  cleanupStale: () => number
  startAutoCleanup: () => void
  stopAutoCleanup: () => void
  isAutoCleanupRunning: () => boolean
  getStats: () => {
    size: number
    maxSize: number
    staleTimeMs: number
    maxAgeMs: number
    cleanupIntervalMs: number
    lastCleanupTime: number
    autoCleanupRunning: boolean
  }
  size: number
} {
  return new CircuitBreakerCache(config)
}

/**
 * Helper to extract a human-readable error message from a fetch response
 */
export async function extractErrorMessage(response: Response): Promise<string> {
  try {
    const contentType = response.headers.get('content-type')
    if (contentType?.includes('application/json')) {
      const json = await response.json() as { error?: string; message?: string }
      return json.error || json.message || response.statusText
    }
    const text = await response.text()
    return text || response.statusText
  } catch {
    return response.statusText
  }
}
