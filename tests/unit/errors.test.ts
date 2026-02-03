/**
 * Unit tests for KafkaLake error classes
 */

import { describe, it, expect } from 'vitest'
import {
  KafkaLakeError,
  ConsumerError,
  ProducerError,
  ValidationError,
  QueryError,
  RetryableError,
  PermanentError,
  SerializationError,
  CircuitBreakerOpenError,
  PartialBatchError,
  RETRYABLE_STATUS_CODES,
  PERMANENT_STATUS_CODES,
  categorizeStatusCode,
  createErrorFromResponse,
  isNetworkError,
  wrapError,
} from '../../src/errors.js'

describe('Error Classes', () => {
  describe('KafkaLakeError', () => {
    it('should create error with message', () => {
      const error = new KafkaLakeError('test error')
      expect(error.message).toBe('test error')
      expect(error.name).toBe('KafkaLakeError')
      expect(error).toBeInstanceOf(Error)
    })
  })

  describe('ConsumerError', () => {
    it('should extend KafkaLakeError', () => {
      const error = new ConsumerError('consumer error')
      expect(error).toBeInstanceOf(KafkaLakeError)
      expect(error.name).toBe('ConsumerError')
    })
  })

  describe('ProducerError', () => {
    it('should extend KafkaLakeError', () => {
      const error = new ProducerError('producer error')
      expect(error).toBeInstanceOf(KafkaLakeError)
      expect(error.name).toBe('ProducerError')
    })
  })

  describe('ValidationError', () => {
    it('should extend KafkaLakeError', () => {
      const error = new ValidationError('validation error')
      expect(error).toBeInstanceOf(KafkaLakeError)
      expect(error.name).toBe('ValidationError')
    })
  })

  describe('RetryableError', () => {
    it('should store status code and attempts', () => {
      const error = new RetryableError('retry error', {
        statusCode: 503,
        attempts: 3,
      })

      expect(error.statusCode).toBe(503)
      expect(error.attempts).toBe(3)
      expect(error.isRateLimited).toBe(false)
    })

    it('should store rate limit info', () => {
      const error = new RetryableError('rate limited', {
        statusCode: 429,
        isRateLimited: true,
        retryAfterMs: 5000,
      })

      expect(error.isRateLimited).toBe(true)
      expect(error.retryAfterMs).toBe(5000)
    })

    it('should store cause', () => {
      const cause = new Error('original error')
      const error = new RetryableError('wrapper', { cause })

      expect(error.cause).toBe(cause)
    })
  })

  describe('PermanentError', () => {
    it('should store status code and error code', () => {
      const error = new PermanentError('permanent error', {
        statusCode: 400,
        code: 'INVALID_INPUT',
      })

      expect(error.statusCode).toBe(400)
      expect(error.code).toBe('INVALID_INPUT')
    })

    it('should extend KafkaLakeError', () => {
      const error = new PermanentError('permanent error')
      expect(error).toBeInstanceOf(KafkaLakeError)
      expect(error.name).toBe('PermanentError')
    })
  })

  describe('SerializationError', () => {
    it('should extend PermanentError', () => {
      const error = new SerializationError('serialization failed')
      expect(error).toBeInstanceOf(PermanentError)
      expect(error.name).toBe('SerializationError')
      expect(error.code).toBe('SERIALIZATION_ERROR')
    })

    it('should store cause', () => {
      const cause = new TypeError('Cannot convert circular structure')
      const error = new SerializationError('circular reference', cause)
      expect(error.cause).toBe(cause)
    })
  })

  describe('CircuitBreakerOpenError', () => {
    it('should extend RetryableError', () => {
      const resetAt = Date.now() + 30000
      const error = new CircuitBreakerOpenError('circuit open', resetAt)

      expect(error).toBeInstanceOf(RetryableError)
      expect(error.name).toBe('CircuitBreakerOpenError')
      expect(error.resetAt).toBe(resetAt)
    })
  })

  describe('PartialBatchError', () => {
    it('should store batch failure details', () => {
      const error = new PartialBatchError('partial failure', {
        successfulOffsets: [1n, 2n],
        failedIndices: [2, 3],
        errors: [new Error('msg 2 failed'), new Error('msg 3 failed')],
      })

      expect(error).toBeInstanceOf(KafkaLakeError)
      expect(error.successfulOffsets).toEqual([1n, 2n])
      expect(error.failedIndices).toEqual([2, 3])
      expect(error.errors).toHaveLength(2)
    })
  })
})

describe('Status Code Sets', () => {
  it('RETRYABLE_STATUS_CODES should contain common retryable codes', () => {
    expect(RETRYABLE_STATUS_CODES.has(429)).toBe(true) // Too Many Requests
    expect(RETRYABLE_STATUS_CODES.has(503)).toBe(true) // Service Unavailable
    expect(RETRYABLE_STATUS_CODES.has(502)).toBe(true) // Bad Gateway
    expect(RETRYABLE_STATUS_CODES.has(504)).toBe(true) // Gateway Timeout
  })

  it('PERMANENT_STATUS_CODES should contain common permanent codes', () => {
    expect(PERMANENT_STATUS_CODES.has(400)).toBe(true) // Bad Request
    expect(PERMANENT_STATUS_CODES.has(401)).toBe(true) // Unauthorized
    expect(PERMANENT_STATUS_CODES.has(403)).toBe(true) // Forbidden
    expect(PERMANENT_STATUS_CODES.has(404)).toBe(true) // Not Found
    expect(PERMANENT_STATUS_CODES.has(422)).toBe(true) // Unprocessable Entity
  })
})

describe('categorizeStatusCode', () => {
  it('should categorize 2xx as success', () => {
    expect(categorizeStatusCode(200)).toBe('success')
    expect(categorizeStatusCode(201)).toBe('success')
    expect(categorizeStatusCode(204)).toBe('success')
  })

  it('should categorize known retryable codes', () => {
    expect(categorizeStatusCode(429)).toBe('retryable')
    expect(categorizeStatusCode(503)).toBe('retryable')
    expect(categorizeStatusCode(502)).toBe('retryable')
  })

  it('should categorize known permanent codes', () => {
    expect(categorizeStatusCode(400)).toBe('permanent')
    expect(categorizeStatusCode(404)).toBe('permanent')
    expect(categorizeStatusCode(422)).toBe('permanent')
  })

  it('should default 5xx to retryable', () => {
    expect(categorizeStatusCode(500)).toBe('retryable')
    expect(categorizeStatusCode(599)).toBe('retryable')
  })

  it('should default 4xx to permanent', () => {
    expect(categorizeStatusCode(418)).toBe('permanent') // I'm a teapot
    expect(categorizeStatusCode(499)).toBe('permanent')
  })
})

describe('createErrorFromResponse', () => {
  it('should create RetryableError for retryable status codes', () => {
    const response = new Response('Service Unavailable', { status: 503 })
    const error = createErrorFromResponse(response, 'request failed', 2)

    expect(error).toBeInstanceOf(RetryableError)
    expect((error as RetryableError).statusCode).toBe(503)
    expect((error as RetryableError).attempts).toBe(2)
  })

  it('should create PermanentError for permanent status codes', () => {
    const response = new Response('Not Found', { status: 404 })
    const error = createErrorFromResponse(response, 'request failed')

    expect(error).toBeInstanceOf(PermanentError)
    expect((error as PermanentError).statusCode).toBe(404)
  })

  it('should detect rate limiting', () => {
    const response = new Response('Too Many Requests', { status: 429 })
    const error = createErrorFromResponse(response, 'request failed')

    expect(error).toBeInstanceOf(RetryableError)
    expect((error as RetryableError).isRateLimited).toBe(true)
  })

  it('should parse Retry-After header as seconds', () => {
    const response = new Response('Too Many Requests', {
      status: 429,
      headers: { 'Retry-After': '60' },
    })
    const error = createErrorFromResponse(response, 'request failed')

    expect((error as RetryableError).retryAfterMs).toBe(60000)
  })

  it('should parse Retry-After header as HTTP date', () => {
    const futureDate = new Date(Date.now() + 30000)
    const response = new Response('Too Many Requests', {
      status: 429,
      headers: { 'Retry-After': futureDate.toUTCString() },
    })
    const error = createErrorFromResponse(response, 'request failed')

    // Allow some tolerance for timing
    expect((error as RetryableError).retryAfterMs).toBeGreaterThan(20000)
    expect((error as RetryableError).retryAfterMs).toBeLessThan(35000)
  })
})

describe('isNetworkError', () => {
  it('should detect fetch failures', () => {
    expect(isNetworkError(new TypeError('Failed to fetch'))).toBe(true)
    expect(isNetworkError(new TypeError('network request failed'))).toBe(true)
    expect(isNetworkError(new TypeError('NetworkError when attempting to fetch'))).toBe(true)
  })

  it('should detect connection errors', () => {
    expect(isNetworkError(new Error('ECONNREFUSED'))).toBe(true)
    expect(isNetworkError(new Error('ECONNRESET'))).toBe(true)
    expect(isNetworkError(new Error('ETIMEDOUT'))).toBe(true)
    expect(isNetworkError(new Error('socket hang up'))).toBe(true)
  })

  it('should not detect non-network errors', () => {
    expect(isNetworkError(new Error('Validation failed'))).toBe(false)
    expect(isNetworkError(new Error('Invalid JSON'))).toBe(false)
    expect(isNetworkError(new SyntaxError('Unexpected token'))).toBe(false)
  })

  it('should handle non-error values', () => {
    expect(isNetworkError('string error')).toBe(false)
    expect(isNetworkError(null)).toBe(false)
    expect(isNetworkError(undefined)).toBe(false)
  })
})

describe('wrapError', () => {
  it('should return the same error if already target type', () => {
    const original = new ProducerError('already producer error')
    const wrapped = wrapError(original, ProducerError, 'context')

    expect(wrapped).toBe(original) // Same reference
    expect(wrapped.message).toBe('already producer error') // Message unchanged
  })

  it('should wrap Error into target type with cause', () => {
    const original = new Error('original error')
    const wrapped = wrapError(original, QueryError, 'Query failed')

    expect(wrapped).toBeInstanceOf(QueryError)
    expect(wrapped.message).toBe('Query failed: original error')
    expect(wrapped.cause).toBe(original)
  })

  it('should preserve original stack trace in wrapped error', () => {
    const original = new Error('original error')
    const wrapped = wrapError(original, ConsumerError, 'Consumer failed')

    expect(wrapped.stack).toBeDefined()
    expect(wrapped.stack).toContain('Caused by:')
    expect(wrapped.stack).toContain('original error')
    // The wrapped error stack should contain both the new error's stack and the original
    expect(wrapped.stack).toContain('ConsumerError')
  })

  it('should preserve stack trace from nested wrapped errors', () => {
    // Simulate a chain: original -> first wrap -> second wrap
    const original = new TypeError('type mismatch')
    const firstWrap = wrapError(original, ValidationError, 'Validation failed')
    const secondWrap = wrapError(firstWrap, ProducerError, 'Produce failed')

    expect(secondWrap.stack).toBeDefined()
    expect(secondWrap.stack).toContain('Caused by:')
    // Should contain the chain
    expect(secondWrap.cause).toBe(firstWrap)
    expect((secondWrap.cause as Error).cause).toBe(original)
  })

  it('should preserve RetryableError details in message', () => {
    const original = new RetryableError('service unavailable', {
      statusCode: 503,
      attempts: 3,
    })
    const wrapped = wrapError(original, ProducerError, 'Produce failed')

    expect(wrapped.message).toBe('Produce failed: service unavailable (status: 503, attempts: 3)')
    expect(wrapped.cause).toBe(original)
    expect(wrapped.stack).toContain('Caused by:')
  })

  it('should preserve PermanentError details in message', () => {
    const original = new PermanentError('not found', {
      statusCode: 404,
    })
    const wrapped = wrapError(original, QueryError, 'Query failed')

    expect(wrapped.message).toBe('Query failed: not found (status: 404)')
    expect(wrapped.cause).toBe(original)
  })

  it('should handle non-Error values', () => {
    const wrapped = wrapError('string error', ConsumerError, 'Failed')

    expect(wrapped).toBeInstanceOf(ConsumerError)
    expect(wrapped.message).toBe('Failed: string error')
    expect(wrapped.cause).toBeUndefined()
  })

  it('should handle null and undefined', () => {
    const wrappedNull = wrapError(null, ConsumerError, 'Failed')
    const wrappedUndefined = wrapError(undefined, ConsumerError, 'Failed')

    expect(wrappedNull.message).toBe('Failed: null')
    expect(wrappedUndefined.message).toBe('Failed: undefined')
    expect(wrappedNull.cause).toBeUndefined()
    expect(wrappedUndefined.cause).toBeUndefined()
  })

  it('should work without context', () => {
    const original = new Error('original message')
    const wrapped = wrapError(original, ValidationError)

    expect(wrapped.message).toBe('original message')
    expect(wrapped.cause).toBe(original)
  })

  it('should preserve stack trace for deeply nested async errors', async () => {
    // Simulate an async operation that fails deep in the call stack
    async function innerOperation(): Promise<void> {
      throw new Error('Database connection failed')
    }

    async function middleOperation(): Promise<void> {
      try {
        await innerOperation()
      } catch (error) {
        throw wrapError(error, QueryError, 'Query execution failed')
      }
    }

    async function outerOperation(): Promise<void> {
      try {
        await middleOperation()
      } catch (error) {
        throw wrapError(error, ProducerError, 'Produce operation failed')
      }
    }

    try {
      await outerOperation()
      expect.fail('Should have thrown')
    } catch (error) {
      expect(error).toBeInstanceOf(ProducerError)
      const producerError = error as ProducerError

      // Check the cause chain
      expect(producerError.cause).toBeInstanceOf(QueryError)
      const queryError = producerError.cause as QueryError
      expect(queryError.cause).toBeInstanceOf(Error)
      expect((queryError.cause as Error).message).toBe('Database connection failed')

      // Check that stack traces are preserved
      expect(producerError.stack).toContain('Caused by:')
      expect(producerError.stack).toContain('QueryError')
    }
  })
})
