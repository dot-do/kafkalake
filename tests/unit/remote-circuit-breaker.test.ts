/**
 * Unit tests for remote API circuit breaker
 *
 * Tests that remote mode fetch calls (produce, find, consume) are protected
 * by circuit breakers that prevent cascading failures when endpoints fail.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { KafkaLakeClient } from '../../src/client/index.js'
import {
  KafkaLakeError,
  CircuitBreakerOpenError,
  RetryableError,
  PermanentError,
} from '../../src/errors.js'
import {
  getRemoteCircuitBreaker,
  resetAllRemoteCircuitBreakers,
} from '../../src/utils/retry.js'

interface TrackableFetch {
  fn: typeof fetch
  calls: Array<{ url: string; init?: RequestInit }>
  responses: Response[]
  setNextResponse: (response: Response) => void
  setResponseFactory: (factory: (url: string, init?: RequestInit) => Response) => void
  clear: () => void
}

function createTrackableFetch(): TrackableFetch {
  const calls: Array<{ url: string; init?: RequestInit }> = []
  let nextResponses: Response[] = []
  let responseFactory: ((url: string, init?: RequestInit) => Response) | null = null

  const fn = async (url: string | URL, init?: RequestInit) => {
    calls.push({ url: url.toString(), init })
    if (responseFactory) {
      return responseFactory(url.toString(), init)
    }
    return nextResponses.shift() ?? new Response('', { status: 500 })
  }

  return {
    fn: fn as typeof fetch,
    calls,
    responses: nextResponses,
    setNextResponse: (r) => nextResponses.push(r),
    setResponseFactory: (factory) => {
      responseFactory = factory
    },
    clear: () => {
      calls.length = 0
      nextResponses.length = 0
      responseFactory = null
    },
  }
}

describe('Remote Circuit Breaker', () => {
  const mockEndpoint = 'https://api.kafkalake.dev'
  let originalFetch: typeof fetch
  let trackable: TrackableFetch

  beforeEach(() => {
    originalFetch = globalThis.fetch
    trackable = createTrackableFetch()
    globalThis.fetch = trackable.fn
    resetAllRemoteCircuitBreakers()
  })

  afterEach(() => {
    globalThis.fetch = originalFetch
    resetAllRemoteCircuitBreakers()
  })

  describe('Circuit opens after N failures to remote endpoint', () => {
    it('should open circuit after 5 consecutive failures to produce', async () => {
      const client = new KafkaLakeClient({
        endpoint: mockEndpoint,
        retry: { maxRetries: 0, baseDelayMs: 1 }, // No retries for faster test
      })

      // Mock 503 errors - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response('Service Unavailable', { status: 503 })
      )

      // First 5 attempts should fail with error (after retry exhaustion)
      for (let i = 0; i < 5; i++) {
        try {
          await client.produce('events', { type: 'test' })
        } catch (error) {
          // Expected to fail
        }
      }

      // 6th attempt should fail with CircuitBreakerOpenError
      await expect(
        client.produce('events', { type: 'test' })
      ).rejects.toThrow(CircuitBreakerOpenError)
    })

    it('should open circuit after 5 consecutive failures to find', async () => {
      const client = new KafkaLakeClient({
        endpoint: mockEndpoint,
        retry: { maxRetries: 0, baseDelayMs: 1 },
      })

      // Mock 503 errors - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response('Service Unavailable', { status: 503 })
      )

      // First 5 attempts should fail
      for (let i = 0; i < 5; i++) {
        try {
          const results = []
          for await (const msg of client.find('events')) {
            results.push(msg)
          }
        } catch (error) {
          // Expected to fail
        }
      }

      // 6th attempt should fail with CircuitBreakerOpenError
      await expect(async () => {
        for await (const msg of client.find('events')) {
          // Should not reach here
        }
      }).rejects.toThrow(CircuitBreakerOpenError)
    })
  })

  describe('Circuit blocks calls when open', () => {
    it('should immediately reject requests when circuit is open', async () => {
      const client = new KafkaLakeClient({
        endpoint: mockEndpoint,
        retry: { maxRetries: 0, baseDelayMs: 1 },
      })

      // Mock failures to open the circuit - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response('Service Unavailable', { status: 503 })
      )

      // Open the circuit with 5 failures
      for (let i = 0; i < 5; i++) {
        try {
          await client.produce('events', { type: 'test' })
        } catch {
          // Expected
        }
      }

      // Reset call tracking
      trackable.clear()
      trackable.setResponseFactory(() =>
        new Response('Service Unavailable', { status: 503 })
      )

      // Request should fail immediately without making fetch call
      await expect(
        client.produce('events', { type: 'test' })
      ).rejects.toThrow(CircuitBreakerOpenError)

      // Verify no fetch call was made (circuit blocked it)
      expect(trackable.calls.length).toBe(0)
    })
  })

  describe('Circuit enters half-open after timeout', () => {
    it('should allow one request after reset timeout', async () => {
      const client = new KafkaLakeClient({
        endpoint: mockEndpoint,
        retry: { maxRetries: 0, baseDelayMs: 1 }, // No retries for faster test
      })

      // Mock failures to open the circuit - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response('Service Unavailable', { status: 503 })
      )

      // Open the circuit with 5 failures
      for (let i = 0; i < 5; i++) {
        try {
          await client.produce('events', { type: 'test' })
        } catch {
          // Expected
        }
      }

      // Verify circuit is open
      await expect(
        client.produce('events', { type: 'test' })
      ).rejects.toThrow(CircuitBreakerOpenError)

      // Wait past reset timeout (30 seconds by default)
      await new Promise((resolve) => setTimeout(resolve, 31000))

      // Now mock a successful response - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response(JSON.stringify({ offset: '1', partition: 0 }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      )

      // Request should be allowed (half-open state)
      const result = await client.produce('events', { type: 'test' })
      expect(result.offset).toBe(1n)
    }, 35000) // Increase timeout to 35 seconds
  })

  describe('Successful call closes circuit', () => {
    it('should close circuit after successful requests in half-open state', async () => {
      const client = new KafkaLakeClient({
        endpoint: mockEndpoint,
        retry: { maxRetries: 0, baseDelayMs: 1 },
      })

      // Mock failures to open the circuit - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response('Service Unavailable', { status: 503 })
      )

      // Open the circuit
      for (let i = 0; i < 5; i++) {
        try {
          await client.produce('events', { type: 'test' })
        } catch {
          // Expected
        }
      }

      // Wait past reset timeout
      await new Promise((resolve) => setTimeout(resolve, 31000))

      // Mock successful responses - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response(JSON.stringify({ offset: '1', partition: 0 }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      )

      // Make 2 successful requests (successThreshold = 2)
      await client.produce('events', { type: 'test' })
      await client.produce('events', { type: 'test' })

      // Circuit should be closed - verify by checking getRemoteCircuitBreaker state
      const breaker = getRemoteCircuitBreaker(mockEndpoint)
      expect(breaker.getState()).toBe('closed')
    }, 35000) // Increase timeout to 35 seconds

    it('should reopen circuit if request fails in half-open state', async () => {
      const client = new KafkaLakeClient({
        endpoint: mockEndpoint,
        retry: { maxRetries: 0, baseDelayMs: 1 },
      })

      // Mock failures to open the circuit - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response('Service Unavailable', { status: 503 })
      )

      // Open the circuit
      for (let i = 0; i < 5; i++) {
        try {
          await client.produce('events', { type: 'test' })
        } catch {
          // Expected
        }
      }

      // Wait past reset timeout
      await new Promise((resolve) => setTimeout(resolve, 31000))

      // Request fails again in half-open state
      try {
        await client.produce('events', { type: 'test' })
      } catch {
        // Expected
      }

      // Circuit should be open again
      const breaker = getRemoteCircuitBreaker(mockEndpoint)
      expect(breaker.getState()).toBe('open')
    }, 35000) // Increase timeout to 35 seconds
  })

  describe('Circuit state is per-endpoint', () => {
    it('should maintain separate circuit breakers for different endpoints', async () => {
      const endpoint1 = 'https://api1.kafkalake.dev'
      const endpoint2 = 'https://api2.kafkalake.dev'

      // Clear circuit breakers for both endpoints first
      resetAllRemoteCircuitBreakers()

      const client1 = new KafkaLakeClient({
        endpoint: endpoint1,
        retry: { maxRetries: 0, baseDelayMs: 1 },
      })
      const client2 = new KafkaLakeClient({
        endpoint: endpoint2,
        retry: { maxRetries: 0, baseDelayMs: 1 },
      })

      // Mock responses based on endpoint URL
      trackable.setResponseFactory((url) => {
        if (url.startsWith(endpoint1)) {
          return new Response('Service Unavailable', { status: 503 })
        }
        return new Response(JSON.stringify({ offset: '1', partition: 0 }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      })

      // Open circuit for endpoint1
      for (let i = 0; i < 5; i++) {
        try {
          await client1.produce('events', { type: 'test' })
        } catch {
          // Expected
        }
      }

      // endpoint1 should be blocked
      await expect(
        client1.produce('events', { type: 'test' })
      ).rejects.toThrow(CircuitBreakerOpenError)

      // endpoint2 should still work
      const result = await client2.produce('events', { type: 'test' })
      expect(result.offset).toBe(1n)
    })

    it('should return same circuit breaker for same endpoint', () => {
      const endpoint = 'https://api.kafkalake.dev'

      const breaker1 = getRemoteCircuitBreaker(endpoint)
      const breaker2 = getRemoteCircuitBreaker(endpoint)

      expect(breaker1).toBe(breaker2)
    })

    it('should return different circuit breakers for different endpoints', () => {
      const breaker1 = getRemoteCircuitBreaker('https://api1.kafkalake.dev')
      const breaker2 = getRemoteCircuitBreaker('https://api2.kafkalake.dev')

      expect(breaker1).not.toBe(breaker2)
    })
  })

  describe('Circuit breaker integration with consume', () => {
    it('should protect consume operations with circuit breaker', async () => {
      const client = new KafkaLakeClient({
        endpoint: mockEndpoint,
        retry: { maxRetries: 0, baseDelayMs: 1 },
      })

      // Mock failures - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response('Service Unavailable', { status: 503 })
      )

      // Open the circuit with failures using consume stream
      for (let i = 0; i < 5; i++) {
        try {
          const stream = client.consumeStream('events')
          for await (const msg of stream) {
            // Should not reach here
          }
        } catch {
          // Expected
        }
      }

      // Verify the circuit is open
      const breaker = getRemoteCircuitBreaker(mockEndpoint)
      expect(breaker.getState()).toBe('open')

      // Next consume attempt should fail - either with CircuitBreakerOpenError
      // or ConsumerError wrapping it (depending on which operation triggers first)
      await expect(async () => {
        const stream = client.consumeStream('events')
        for await (const msg of stream) {
          // Should not reach here
        }
      }).rejects.toThrow(KafkaLakeError)
    })
  })

  describe('Circuit breaker does not trigger on permanent errors', () => {
    it('should not count 400 errors towards circuit breaker threshold', async () => {
      const client = new KafkaLakeClient({
        endpoint: mockEndpoint,
        retry: { maxRetries: 0, baseDelayMs: 1 },
      })

      // Mock 400 (permanent) errors - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response('Bad Request', { status: 400 })
      )

      // Make 10 requests that fail with 400
      // The error is wrapped as ProducerError, but the underlying cause is PermanentError
      for (let i = 0; i < 10; i++) {
        try {
          await client.produce('events', { type: 'test' })
        } catch (error) {
          // ProducerError wraps the PermanentError, but circuit should not open
          expect(error).toBeDefined()
        }
      }

      // Circuit should still be closed (400 is a permanent error, not retryable)
      const breaker = getRemoteCircuitBreaker(mockEndpoint)
      expect(breaker.getState()).toBe('closed')
    })
  })

  describe('resetAllRemoteCircuitBreakers', () => {
    it('should reset all remote circuit breakers', async () => {
      const client = new KafkaLakeClient({
        endpoint: mockEndpoint,
        retry: { maxRetries: 0, baseDelayMs: 1 },
      })

      // Mock failures to open the circuit - need to create new Response each time
      trackable.setResponseFactory(() =>
        new Response('Service Unavailable', { status: 503 })
      )

      // Open the circuit
      for (let i = 0; i < 5; i++) {
        try {
          await client.produce('events', { type: 'test' })
        } catch {
          // Expected
        }
      }

      // Verify circuit is open
      const breaker = getRemoteCircuitBreaker(mockEndpoint)
      expect(breaker.getState()).toBe('open')

      // Reset all
      resetAllRemoteCircuitBreakers()

      // New breaker should be in closed state
      const newBreaker = getRemoteCircuitBreaker(mockEndpoint)
      expect(newBreaker.getState()).toBe('closed')
      expect(newBreaker).not.toBe(breaker)
    })
  })
})
