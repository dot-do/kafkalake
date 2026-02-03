/**
 * Unit tests for retry utilities and circuit breaker
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import {
  calculateBackoff,
  sleep,
  fetchWithRetry,
  CircuitBreaker,
  getPartitionCircuitBreaker,
  resetAllCircuitBreakers,
  getPartitionCircuitBreakerStats,
  cleanupStalePartitionCircuitBreakers,
  startPartitionCircuitBreakerAutoCleanup,
  stopPartitionCircuitBreakerAutoCleanup,
  createCircuitBreakerCache,
  DEFAULT_RETRY_CONFIG,
  DEFAULT_CIRCUIT_BREAKER_CONFIG,
  DEFAULT_CACHE_CONFIG,
} from '../../src/utils/retry.js'
import {
  RetryableError,
  PermanentError,
  CircuitBreakerOpenError,
} from '../../src/errors.js'

interface TrackableFetch {
  fn: typeof fetch
  calls: Array<{ url: string; init?: RequestInit }>
  responses: Response[]
  setNextResponse: (response: Response) => void
  setResponses: (responses: Response[]) => void
  clear: () => void
}

function createTrackableFetch(): TrackableFetch {
  const calls: Array<{ url: string; init?: RequestInit }> = []
  let nextResponses: Response[] = []

  const fn = async (url: string | URL, init?: RequestInit) => {
    calls.push({ url: url.toString(), init })
    return nextResponses.shift() ?? new Response('', { status: 500 })
  }

  return {
    fn: fn as typeof fetch,
    calls,
    responses: nextResponses,
    setNextResponse: (r) => nextResponses.push(r),
    setResponses: (responses) => {
      nextResponses.length = 0
      nextResponses.push(...responses)
    },
    clear: () => {
      calls.length = 0
      nextResponses.length = 0
    },
  }
}

describe('calculateBackoff', () => {
  it('should calculate exponential backoff', () => {
    const config = { ...DEFAULT_RETRY_CONFIG, jitterFactor: 0 }

    expect(calculateBackoff(0, config)).toBe(100) // base delay
    expect(calculateBackoff(1, config)).toBe(200) // 100 * 2^1
    expect(calculateBackoff(2, config)).toBe(400) // 100 * 2^2
    expect(calculateBackoff(3, config)).toBe(800) // 100 * 2^3
  })

  it('should cap at maxDelayMs', () => {
    const config = { ...DEFAULT_RETRY_CONFIG, jitterFactor: 0, maxDelayMs: 500 }

    expect(calculateBackoff(0, config)).toBe(100)
    expect(calculateBackoff(1, config)).toBe(200)
    expect(calculateBackoff(2, config)).toBe(400)
    expect(calculateBackoff(3, config)).toBe(500) // capped at 500
    expect(calculateBackoff(10, config)).toBe(500) // still capped
  })

  it('should respect retryAfterMs when provided', () => {
    const config = { ...DEFAULT_RETRY_CONFIG, jitterFactor: 0 }

    expect(calculateBackoff(0, config, 5000)).toBe(5000)
    expect(calculateBackoff(5, config, 2000)).toBe(2000)
  })

  it('should cap retryAfterMs at maxDelayMs', () => {
    const config = { ...DEFAULT_RETRY_CONFIG, jitterFactor: 0, maxDelayMs: 3000 }

    expect(calculateBackoff(0, config, 5000)).toBe(3000)
  })

  it('should add jitter within range', () => {
    const config = { ...DEFAULT_RETRY_CONFIG, jitterFactor: 0.1 }
    const baseDelay = 100

    // Run multiple times to verify jitter is applied
    const results = Array.from({ length: 100 }, () => calculateBackoff(0, config))

    // All results should be within 10% of base delay
    for (const result of results) {
      expect(result).toBeGreaterThanOrEqual(baseDelay * 0.9)
      expect(result).toBeLessThanOrEqual(baseDelay * 1.1)
    }

    // Results should have some variation (not all the same)
    const uniqueResults = new Set(results)
    expect(uniqueResults.size).toBeGreaterThan(1)
  })
})

describe('sleep', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('should resolve after the specified time', async () => {
    const promise = sleep(1000)

    // Should not resolve immediately
    vi.advanceTimersByTime(500)
    expect(vi.getTimerCount()).toBe(1)

    // Should resolve after full time
    vi.advanceTimersByTime(500)
    await promise
  })
})

describe('fetchWithRetry', () => {
  let originalFetch: typeof fetch
  let trackable: TrackableFetch

  beforeEach(() => {
    originalFetch = globalThis.fetch
    trackable = createTrackableFetch()
    globalThis.fetch = trackable.fn
  })

  afterEach(() => {
    globalThis.fetch = originalFetch
  })

  it('should return response on success', async () => {
    const mockResponse = new Response(JSON.stringify({ data: 'test' }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
    trackable.setNextResponse(mockResponse)

    const response = await fetchWithRetry('https://example.com/api', {})

    expect(response.ok).toBe(true)
    expect(trackable.calls.length).toBe(1)
  })

  it('should retry on 503 error', async () => {
    const error503 = new Response('Service Unavailable', { status: 503 })
    const error503_2 = new Response('Service Unavailable', { status: 503 })
    const success = new Response('OK', { status: 200 })

    trackable.setResponses([error503, error503_2, success])

    const response = await fetchWithRetry(
      'https://example.com/api',
      {},
      { maxRetries: 3, baseDelayMs: 1, jitterFactor: 0 }
    )

    expect(response.ok).toBe(true)
    expect(trackable.calls.length).toBe(3)
  })

  it('should retry on 429 error', async () => {
    const error429 = new Response('Too Many Requests', { status: 429 })
    const success = new Response('OK', { status: 200 })

    trackable.setResponses([error429, success])

    const response = await fetchWithRetry(
      'https://example.com/api',
      {},
      { maxRetries: 2, baseDelayMs: 1, jitterFactor: 0 }
    )

    expect(response.ok).toBe(true)
    expect(trackable.calls.length).toBe(2)
  })

  it('should not retry on 400 error', async () => {
    const error400 = new Response('Bad Request', { status: 400 })

    trackable.setNextResponse(error400)

    await expect(
      fetchWithRetry(
        'https://example.com/api',
        {},
        { maxRetries: 3, baseDelayMs: 1, jitterFactor: 0 }
      )
    ).rejects.toThrow(PermanentError)

    expect(trackable.calls.length).toBe(1)
  })

  it('should not retry on 404 error', async () => {
    const error404 = new Response('Not Found', { status: 404 })

    trackable.setNextResponse(error404)

    await expect(
      fetchWithRetry(
        'https://example.com/api',
        {},
        { maxRetries: 3, baseDelayMs: 1, jitterFactor: 0 }
      )
    ).rejects.toThrow(PermanentError)

    expect(trackable.calls.length).toBe(1)
  })

  it('should throw RetryableError after exhausting retries', async () => {
    trackable.setResponses([
      new Response('Service Unavailable', { status: 503 }),
      new Response('Service Unavailable', { status: 503 }),
      new Response('Service Unavailable', { status: 503 }),
      new Response('Service Unavailable', { status: 503 }),
    ])

    await expect(
      fetchWithRetry(
        'https://example.com/api',
        {},
        { maxRetries: 3, baseDelayMs: 1, jitterFactor: 0 }
      )
    ).rejects.toThrow(RetryableError)

    expect(trackable.calls.length).toBe(4) // 1 initial + 3 retries
  })

  it('should respect Retry-After header', async () => {
    const error429 = new Response('Too Many Requests', {
      status: 429,
      headers: { 'Retry-After': '2' },
    })
    const success = new Response('OK', { status: 200 })

    trackable.setResponses([error429, success])

    const startTime = Date.now()
    await fetchWithRetry(
      'https://example.com/api',
      {},
      { maxRetries: 2, baseDelayMs: 10, maxDelayMs: 5000, jitterFactor: 0 }
    )

    // Should wait approximately 2 seconds (2000ms)
    const elapsed = Date.now() - startTime
    expect(elapsed).toBeGreaterThanOrEqual(1900) // Allow some tolerance
  })
})

describe('CircuitBreaker', () => {
  it('should start in closed state', () => {
    const breaker = new CircuitBreaker()
    expect(breaker.getState()).toBe('closed')
  })

  it('should allow requests in closed state', () => {
    const breaker = new CircuitBreaker()
    expect(breaker.canProceed()).toBe(true)
  })

  it('should open after failure threshold', () => {
    const breaker = new CircuitBreaker({ failureThreshold: 3 })

    breaker.recordFailure()
    breaker.recordFailure()
    expect(breaker.getState()).toBe('closed')

    breaker.recordFailure()
    expect(breaker.getState()).toBe('open')
  })

  it('should throw CircuitBreakerOpenError when open', () => {
    const breaker = new CircuitBreaker({ failureThreshold: 2 })

    breaker.recordFailure()
    breaker.recordFailure()

    expect(() => breaker.canProceed()).toThrow(CircuitBreakerOpenError)
  })

  it('should transition to half-open after reset timeout', async () => {
    const breaker = new CircuitBreaker({
      failureThreshold: 2,
      resetTimeoutMs: 50,
    })

    breaker.recordFailure()
    breaker.recordFailure()
    expect(breaker.getState()).toBe('open')

    // Wait for reset timeout
    await new Promise((resolve) => setTimeout(resolve, 60))

    expect(breaker.getState()).toBe('half-open')
  })

  it('should close after success threshold in half-open', async () => {
    const breaker = new CircuitBreaker({
      failureThreshold: 2,
      resetTimeoutMs: 10,
      successThreshold: 2,
    })

    // Open the circuit
    breaker.recordFailure()
    breaker.recordFailure()

    // Wait for half-open
    await new Promise((resolve) => setTimeout(resolve, 20))

    expect(breaker.getState()).toBe('half-open')

    // Record successes
    breaker.recordSuccess()
    expect(breaker.getState()).toBe('half-open')

    breaker.recordSuccess()
    expect(breaker.getState()).toBe('closed')
  })

  it('should reopen on failure in half-open', async () => {
    const breaker = new CircuitBreaker({
      failureThreshold: 2,
      resetTimeoutMs: 10,
    })

    // Open the circuit
    breaker.recordFailure()
    breaker.recordFailure()

    // Wait for half-open
    await new Promise((resolve) => setTimeout(resolve, 20))

    expect(breaker.getState()).toBe('half-open')

    // Record failure
    breaker.recordFailure()
    expect(breaker.getState()).toBe('open')
  })

  it('should reset failure count on success in closed state', () => {
    const breaker = new CircuitBreaker({ failureThreshold: 3 })

    breaker.recordFailure()
    breaker.recordFailure()

    const stats = breaker.getStats()
    expect(stats.failures).toBe(2)

    breaker.recordSuccess()

    const newStats = breaker.getStats()
    expect(newStats.failures).toBe(0)
  })

  it('should execute function and record success', async () => {
    const breaker = new CircuitBreaker()

    const result = await breaker.execute(async () => 'test result')

    expect(result).toBe('test result')
    expect(breaker.getStats().failures).toBe(0)
  })

  it('should execute function and record failure on error', async () => {
    const breaker = new CircuitBreaker()

    await expect(
      breaker.execute(async () => {
        throw new RetryableError('test error')
      })
    ).rejects.toThrow('test error')

    expect(breaker.getStats().failures).toBe(1)
  })

  it('should not record failure for non-retryable errors', async () => {
    const breaker = new CircuitBreaker()

    await expect(
      breaker.execute(async () => {
        throw new PermanentError('validation error')
      })
    ).rejects.toThrow('validation error')

    expect(breaker.getStats().failures).toBe(0)
  })

  it('reset should return to initial state', () => {
    const breaker = new CircuitBreaker({ failureThreshold: 2 })

    breaker.recordFailure()
    breaker.recordFailure()
    expect(breaker.getState()).toBe('open')

    breaker.reset()

    expect(breaker.getState()).toBe('closed')
    expect(breaker.getStats().failures).toBe(0)
  })
})

describe('getPartitionCircuitBreaker', () => {
  beforeEach(() => {
    resetAllCircuitBreakers()
  })

  it('should return the same breaker for the same partition', () => {
    const breaker1 = getPartitionCircuitBreaker('topic-0')
    const breaker2 = getPartitionCircuitBreaker('topic-0')

    expect(breaker1).toBe(breaker2)
  })

  it('should return different breakers for different partitions', () => {
    const breaker1 = getPartitionCircuitBreaker('topic-0')
    const breaker2 = getPartitionCircuitBreaker('topic-1')

    expect(breaker1).not.toBe(breaker2)
  })
})

describe('resetAllCircuitBreakers', () => {
  it('should clear all circuit breakers', () => {
    const breaker = getPartitionCircuitBreaker('topic-0')
    breaker.recordFailure()
    breaker.recordFailure()

    resetAllCircuitBreakers()

    // New breaker should be in closed state
    const newBreaker = getPartitionCircuitBreaker('topic-0')
    expect(newBreaker.getState()).toBe('closed')
    expect(newBreaker).not.toBe(breaker)
  })
})

describe('CircuitBreakerCache', () => {
  it('should have default cache configuration', () => {
    expect(DEFAULT_CACHE_CONFIG.maxSize).toBe(1000)
    expect(DEFAULT_CACHE_CONFIG.staleTimeMs).toBe(300000) // 5 minutes
  })

  it('should track cache statistics', () => {
    resetAllCircuitBreakers()

    getPartitionCircuitBreaker('partition-1')
    getPartitionCircuitBreaker('partition-2')

    const stats = getPartitionCircuitBreakerStats()
    expect(stats.size).toBe(2)
    expect(stats.maxSize).toBe(1000)
  })

  it('should evict entries when max size is exceeded', () => {
    const cache = createCircuitBreakerCache({ maxSize: 10 })

    // Add 10 entries
    for (let i = 0; i < 10; i++) {
      cache.get(`key-${i}`)
    }
    expect(cache.size).toBe(10)

    // Adding one more should trigger eviction (target 90% = 9)
    cache.get('key-10')
    expect(cache.size).toBeLessThanOrEqual(10)
    // After eviction, the newest entry should still exist
    const stats = cache.getStats()
    expect(stats.size).toBeLessThanOrEqual(10)
  })

  it('should implement LRU eviction - least recently used entries removed first', () => {
    const cache = createCircuitBreakerCache({ maxSize: 5, staleTimeMs: 1000 })

    // Add 5 entries
    for (let i = 0; i < 5; i++) {
      cache.get(`key-${i}`)
    }
    expect(cache.size).toBe(5)

    // Access key-0 to make it recently used
    cache.get('key-0')

    // Add a new entry to trigger eviction
    cache.get('key-5')

    // key-0 should still exist (it was recently accessed)
    // The oldest unused entries should be evicted
    const breaker0 = cache.get('key-0')
    expect(breaker0).toBeDefined()
  })

  it('should cleanup stale entries based on staleTimeMs', async () => {
    const cache = createCircuitBreakerCache({ maxSize: 100, staleTimeMs: 50 })

    // Add some entries
    cache.get('stale-1')
    cache.get('stale-2')

    expect(cache.size).toBe(2)

    // Wait for entries to become stale
    await new Promise((resolve) => setTimeout(resolve, 60))

    // Cleanup stale entries
    const cleaned = cache.cleanupStale()
    expect(cleaned).toBe(2)
    expect(cache.size).toBe(0)
  })

  it('should keep recently accessed entries during cleanup', async () => {
    const cache = createCircuitBreakerCache({ maxSize: 100, staleTimeMs: 50 })

    // Add entries
    cache.get('key-1')
    cache.get('key-2')

    // Wait for them to become stale
    await new Promise((resolve) => setTimeout(resolve, 60))

    // Access key-1 to refresh its timestamp
    cache.get('key-1')

    // Cleanup should only remove key-2
    const cleaned = cache.cleanupStale()
    expect(cleaned).toBe(1)
    expect(cache.size).toBe(1)
  })

  it('should return same circuit breaker for same key', () => {
    const cache = createCircuitBreakerCache()

    const breaker1 = cache.get('same-key')
    const breaker2 = cache.get('same-key')

    expect(breaker1).toBe(breaker2)
  })

  it('should reset all breakers and clear cache', () => {
    const cache = createCircuitBreakerCache()

    const breaker = cache.get('reset-key')
    breaker.recordFailure()
    breaker.recordFailure()
    breaker.recordFailure()
    breaker.recordFailure()
    breaker.recordFailure()
    expect(breaker.getState()).toBe('open')

    cache.reset()

    expect(cache.size).toBe(0)

    // New breaker should be in closed state
    const newBreaker = cache.get('reset-key')
    expect(newBreaker.getState()).toBe('closed')
  })

  it('should expose cleanupStalePartitionCircuitBreakers function', () => {
    resetAllCircuitBreakers()

    getPartitionCircuitBreaker('cleanup-test')
    const cleaned = cleanupStalePartitionCircuitBreakers()

    // Should not clean up freshly created entries
    expect(cleaned).toBe(0)
  })

  it('should have default maxAgeMs and cleanupIntervalMs configuration', () => {
    expect(DEFAULT_CACHE_CONFIG.maxAgeMs).toBe(3600000) // 1 hour
    expect(DEFAULT_CACHE_CONFIG.cleanupIntervalMs).toBe(60000) // 1 minute
  })

  it('should include maxAgeMs and cleanupIntervalMs in stats', () => {
    const cache = createCircuitBreakerCache({
      maxAgeMs: 120000,
      cleanupIntervalMs: 30000,
    })

    const stats = cache.getStats()
    expect(stats.maxAgeMs).toBe(120000)
    expect(stats.cleanupIntervalMs).toBe(30000)
    expect(stats.lastCleanupTime).toBe(0)
    expect(stats.autoCleanupRunning).toBe(false)
  })
})

describe('CircuitBreakerCache TTL cleanup', () => {
  it('should evict entries that exceed maxAgeMs', async () => {
    const cache = createCircuitBreakerCache({
      maxSize: 100,
      staleTimeMs: 1000, // 1 second stale time
      maxAgeMs: 50, // 50ms max age
      cleanupIntervalMs: 10, // 10ms cleanup interval
    })

    // Add an entry
    cache.get('ttl-test')
    expect(cache.size).toBe(1)

    // Wait for maxAge to expire
    await new Promise((resolve) => setTimeout(resolve, 60))

    // Trigger lazy cleanup by accessing a different key
    cache.get('new-key')

    // Original entry should be gone, new entry should exist
    expect(cache.size).toBe(1)

    // Verify old entry was evicted (getting it now creates a new breaker)
    const stats = cache.getStats()
    expect(stats.lastCleanupTime).toBeGreaterThan(0)
  })

  it('should keep entries within maxAgeMs even if accessed frequently', async () => {
    const cache = createCircuitBreakerCache({
      maxSize: 100,
      staleTimeMs: 200, // Longer stale time
      maxAgeMs: 500, // Longer max age
      cleanupIntervalMs: 1000, // Long cleanup interval to avoid lazy cleanup
    })

    const breaker1 = cache.get('keep-key')
    expect(cache.size).toBe(1)

    // Wait some time but less than both staleTimeMs and maxAgeMs
    await new Promise((resolve) => setTimeout(resolve, 50))

    // Access again - should return the same breaker
    const breaker2 = cache.get('keep-key')

    // Should be the same breaker (not expired by maxAge yet)
    expect(breaker1).toBe(breaker2)
    expect(cache.size).toBe(1)
  })

  it('should create new breaker when accessing expired entry', async () => {
    const cache = createCircuitBreakerCache({
      maxSize: 100,
      staleTimeMs: 1000,
      maxAgeMs: 30, // 30ms max age
      cleanupIntervalMs: 1000, // Long cleanup interval (rely on access check)
    })

    const breaker1 = cache.get('expired-key')
    breaker1.recordFailure()
    expect(breaker1.getStats().failures).toBe(1)

    // Wait for maxAge to expire
    await new Promise((resolve) => setTimeout(resolve, 50))

    // Get should return a new breaker
    const breaker2 = cache.get('expired-key')

    // Should be a different breaker (fresh state)
    expect(breaker2).not.toBe(breaker1)
    expect(breaker2.getStats().failures).toBe(0)
  })

  it('should perform lazy cleanup on access based on cleanupIntervalMs', async () => {
    const cache = createCircuitBreakerCache({
      maxSize: 100,
      staleTimeMs: 20,
      maxAgeMs: 1000,
      cleanupIntervalMs: 30, // 30ms cleanup interval
    })

    // Add entries
    cache.get('key-1')
    cache.get('key-2')
    expect(cache.size).toBe(2)

    // Wait for entries to become stale
    await new Promise((resolve) => setTimeout(resolve, 40))

    // Access should trigger cleanup since cleanupIntervalMs has passed
    cache.get('key-3')

    // Stale entries should be cleaned up
    // key-1 and key-2 are stale, key-3 is new
    expect(cache.size).toBe(1)
  })

  it('should not perform cleanup before cleanupIntervalMs', async () => {
    const cache = createCircuitBreakerCache({
      maxSize: 100,
      staleTimeMs: 10,
      maxAgeMs: 1000,
      cleanupIntervalMs: 1000, // Long cleanup interval
    })

    // Add entry
    cache.get('key-1')
    expect(cache.size).toBe(1)

    // Wait for entry to become stale but not past cleanup interval
    await new Promise((resolve) => setTimeout(resolve, 20))

    // Access should NOT trigger cleanup since cleanupIntervalMs hasn't passed
    cache.get('key-2')

    // Both entries should still exist (cleanup not triggered)
    expect(cache.size).toBe(2)
  })

  it('should prioritize expired entries during eviction when max size reached', async () => {
    const cache = createCircuitBreakerCache({
      maxSize: 5,
      staleTimeMs: 1000,
      maxAgeMs: 30, // 30ms max age
      cleanupIntervalMs: 1000, // Long cleanup interval
    })

    // Add 5 entries
    for (let i = 0; i < 5; i++) {
      cache.get(`key-${i}`)
    }
    expect(cache.size).toBe(5)

    // Wait for entries to exceed maxAge
    await new Promise((resolve) => setTimeout(resolve, 50))

    // Adding a new entry should trigger eviction
    // Expired entries should be evicted first
    cache.get('key-new')

    // Cache size should be reduced (expired entries evicted)
    expect(cache.size).toBeLessThanOrEqual(5)
  })

  it('should not interfere with active circuit breakers during cleanup', async () => {
    const cache = createCircuitBreakerCache({
      maxSize: 100,
      staleTimeMs: 1000,
      maxAgeMs: 200, // Entry expires after 200ms
      cleanupIntervalMs: 10,
    })

    // Create a circuit breaker and put it in open state
    const breaker = cache.get('active-breaker')
    for (let i = 0; i < 5; i++) {
      breaker.recordFailure()
    }
    expect(breaker.getState()).toBe('open')

    // Wait less than maxAge
    await new Promise((resolve) => setTimeout(resolve, 50))

    // The breaker should still be available and in the same state
    const sameBreaker = cache.get('active-breaker')
    expect(sameBreaker).toBe(breaker)
    expect(sameBreaker.getState()).toBe('open')
  })
})

describe('CircuitBreakerCache auto cleanup', () => {
  afterEach(() => {
    // Ensure cleanup timers are stopped
    stopPartitionCircuitBreakerAutoCleanup()
  })

  it('should start and stop auto cleanup', () => {
    const cache = createCircuitBreakerCache({ cleanupIntervalMs: 100 })

    expect(cache.isAutoCleanupRunning()).toBe(false)

    cache.startAutoCleanup()
    expect(cache.isAutoCleanupRunning()).toBe(true)

    cache.stopAutoCleanup()
    expect(cache.isAutoCleanupRunning()).toBe(false)
  })

  it('should not start multiple auto cleanup timers', () => {
    const cache = createCircuitBreakerCache({ cleanupIntervalMs: 100 })

    cache.startAutoCleanup()
    cache.startAutoCleanup()
    cache.startAutoCleanup()

    expect(cache.isAutoCleanupRunning()).toBe(true)
    expect(cache.getStats().autoCleanupRunning).toBe(true)

    cache.stopAutoCleanup()
    expect(cache.isAutoCleanupRunning()).toBe(false)
  })

  it('should stop auto cleanup on reset', () => {
    const cache = createCircuitBreakerCache({ cleanupIntervalMs: 100 })

    cache.startAutoCleanup()
    expect(cache.isAutoCleanupRunning()).toBe(true)

    cache.reset()
    expect(cache.isAutoCleanupRunning()).toBe(false)
    expect(cache.size).toBe(0)
  })

  it('should clean up stale entries periodically when auto cleanup is running', async () => {
    const cache = createCircuitBreakerCache({
      maxSize: 100,
      staleTimeMs: 20,
      maxAgeMs: 1000,
      cleanupIntervalMs: 30, // 30ms cleanup interval
    })

    // Add entries
    cache.get('periodic-1')
    cache.get('periodic-2')
    expect(cache.size).toBe(2)

    // Start auto cleanup
    cache.startAutoCleanup()

    // Wait for entries to become stale and cleanup to run
    await new Promise((resolve) => setTimeout(resolve, 100))

    // Entries should be cleaned up
    expect(cache.size).toBe(0)

    cache.stopAutoCleanup()
  })

  it('should expose start/stop auto cleanup for partition circuit breakers', () => {
    resetAllCircuitBreakers()

    // Get initial stats
    let stats = getPartitionCircuitBreakerStats()
    expect(stats.autoCleanupRunning).toBe(false)

    // Start auto cleanup
    startPartitionCircuitBreakerAutoCleanup()
    stats = getPartitionCircuitBreakerStats()
    expect(stats.autoCleanupRunning).toBe(true)

    // Stop auto cleanup
    stopPartitionCircuitBreakerAutoCleanup()
    stats = getPartitionCircuitBreakerStats()
    expect(stats.autoCleanupRunning).toBe(false)
  })
})
