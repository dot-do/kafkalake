/**
 * KafkaLake Error Classes
 */

/**
 * Base error for KafkaLake operations
 */
export class KafkaLakeError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'KafkaLakeError'
  }
}

/**
 * Error thrown when consumer operations fail
 */
export class ConsumerError extends KafkaLakeError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'ConsumerError'
  }
}

/**
 * Error thrown when producer operations fail
 */
export class ProducerError extends KafkaLakeError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'ProducerError'
  }
}

/**
 * Error thrown when validation fails
 */
export class ValidationError extends KafkaLakeError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'ValidationError'
  }
}

/**
 * Error thrown when query operations fail
 */
export class QueryError extends KafkaLakeError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'QueryError'
  }
}

/**
 * Error thrown when streaming operations fail
 */
export class StreamingError extends KafkaLakeError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'StreamingError'
  }
}

/**
 * Error that can be retried (e.g., 503, 429, network timeouts)
 */
export class RetryableError extends KafkaLakeError {
  /** HTTP status code if applicable */
  readonly statusCode?: number | undefined
  /** Number of retry attempts made */
  readonly attempts: number
  /** Whether the error is due to rate limiting */
  readonly isRateLimited: boolean
  /** Suggested retry delay in milliseconds (e.g., from Retry-After header) */
  readonly retryAfterMs?: number | undefined

  constructor(
    message: string,
    options: {
      statusCode?: number | undefined
      attempts?: number | undefined
      isRateLimited?: boolean | undefined
      retryAfterMs?: number | undefined
      cause?: Error | undefined
    } = {}
  ) {
    super(message)
    this.name = 'RetryableError'
    this.statusCode = options.statusCode
    this.attempts = options.attempts ?? 0
    this.isRateLimited = options.isRateLimited ?? false
    this.retryAfterMs = options.retryAfterMs
    if (options.cause) {
      this.cause = options.cause
    }
  }
}

/**
 * Permanent error that should not be retried (e.g., 400, 404, 422)
 */
export class PermanentError extends KafkaLakeError {
  /** HTTP status code if applicable */
  readonly statusCode?: number | undefined
  /** Error code for programmatic handling */
  readonly code?: string | undefined

  constructor(
    message: string,
    options: {
      statusCode?: number | undefined
      code?: string | undefined
      cause?: Error | undefined
    } = {}
  ) {
    super(message)
    this.name = 'PermanentError'
    this.statusCode = options.statusCode
    this.code = options.code
    if (options.cause) {
      this.cause = options.cause
    }
  }
}

/**
 * Error thrown when serialization/deserialization fails
 */
export class SerializationError extends PermanentError {
  constructor(message: string, cause?: Error | undefined) {
    super(message, { code: 'SERIALIZATION_ERROR', cause })
    this.name = 'SerializationError'
  }
}

/**
 * Error thrown when SSE parsing fails
 *
 * Used to track parse errors in SSE streams and prevent silent data loss.
 * Includes the raw data that failed to parse for debugging.
 */
export class SSEParseError extends KafkaLakeError {
  /** The raw SSE data that failed to parse */
  readonly rawData: string
  /** The number of parse errors that have occurred in this stream */
  readonly errorCount: number
  /** The maximum allowed parse errors before throwing */
  readonly maxErrors: number

  constructor(
    message: string,
    options: {
      rawData: string
      errorCount: number
      maxErrors: number
      cause?: Error
    }
  ) {
    super(message)
    this.name = 'SSEParseError'
    this.rawData = options.rawData
    this.errorCount = options.errorCount
    this.maxErrors = options.maxErrors
    if (options.cause) {
      this.cause = options.cause
    }
  }
}

/**
 * Error thrown when the circuit breaker is open
 */
export class CircuitBreakerOpenError extends RetryableError {
  /** When the circuit breaker will allow the next request */
  readonly resetAt: number

  constructor(message: string, resetAt: number) {
    super(message, { isRateLimited: true })
    this.name = 'CircuitBreakerOpenError'
    this.resetAt = resetAt
  }
}

/**
 * Error thrown when an SSE message exceeds the size limit
 *
 * This prevents memory exhaustion attacks from malicious servers
 * sending huge JSON objects through SSE streams.
 */
export class SSEMessageTooLargeError extends KafkaLakeError {
  /** The actual size of the message in bytes */
  readonly size: number
  /** The maximum allowed size in bytes */
  readonly maxSize: number

  constructor(
    message: string,
    options: {
      size: number
      maxSize: number
    }
  ) {
    super(message)
    this.name = 'SSEMessageTooLargeError'
    this.size = options.size
    this.maxSize = options.maxSize
  }
}

/**
 * Error thrown for partial batch failures
 */
export class PartialBatchError extends KafkaLakeError {
  /** Successful offsets from the batch */
  readonly successfulOffsets: bigint[]
  /** Failed message indices */
  readonly failedIndices: number[]
  /** Underlying errors for each failure */
  readonly errors: Error[]

  constructor(
    message: string,
    options: {
      successfulOffsets: bigint[]
      failedIndices: number[]
      errors: Error[]
    }
  ) {
    super(message)
    this.name = 'PartialBatchError'
    this.successfulOffsets = options.successfulOffsets
    this.failedIndices = options.failedIndices
    this.errors = options.errors
  }
}

/**
 * Wrap an unknown error into a specific KafkaLakeError subclass.
 *
 * This utility provides consistent error wrapping across all client methods:
 * - If the error is already the target type, it is returned as-is
 * - Otherwise, a new error is created with the original error as `cause`
 * - RetryableError and PermanentError details (status code, attempts) are preserved in the message
 * - The original error's stack trace is preserved and appended to the new error's stack
 *
 * @param error - The original error to wrap
 * @param ErrorClass - The KafkaLakeError subclass to wrap into
 * @param context - Optional descriptive context about where the error occurred
 * @returns A KafkaLakeError instance of the specified class
 *
 * @example
 * ```typescript
 * try {
 *   await fetchData()
 * } catch (error) {
 *   throw wrapError(error, QueryError, 'Find query failed')
 * }
 * ```
 */
export function wrapError(
  error: unknown,
  ErrorClass: new (message: string, options?: ErrorOptions) => KafkaLakeError,
  context?: string
): KafkaLakeError {
  // Already the target type - return as-is
  if (error instanceof ErrorClass) return error

  // Preserve CircuitBreakerOpenError without wrapping so callers can detect it
  if (error instanceof CircuitBreakerOpenError) return error

  // Build the message, preserving details from typed errors
  let message: string
  if (error instanceof RetryableError) {
    message = `${error.message} (status: ${error.statusCode ?? 'N/A'}, attempts: ${error.attempts})`
  } else if (error instanceof PermanentError) {
    message = `${error.message} (status: ${error.statusCode ?? 'N/A'})`
  } else if (error instanceof Error) {
    message = error.message
  } else {
    message = String(error)
  }

  const fullMessage = context ? `${context}: ${message}` : message
  const originalError = error instanceof Error ? error : undefined
  const wrappedError = new ErrorClass(fullMessage, { cause: originalError })

  // Preserve the original stack trace by appending it to the new error's stack
  // This ensures the full call chain is visible for debugging
  if (originalError?.stack && wrappedError.stack) {
    wrappedError.stack = `${wrappedError.stack}\nCaused by: ${originalError.stack}`
  }

  return wrappedError
}

/**
 * HTTP status codes that indicate retryable errors
 */
export const RETRYABLE_STATUS_CODES = new Set([
  408, // Request Timeout
  429, // Too Many Requests
  500, // Internal Server Error
  502, // Bad Gateway
  503, // Service Unavailable
  504, // Gateway Timeout
])

/**
 * HTTP status codes that indicate permanent errors
 */
export const PERMANENT_STATUS_CODES = new Set([
  400, // Bad Request
  401, // Unauthorized
  403, // Forbidden
  404, // Not Found
  405, // Method Not Allowed
  409, // Conflict
  410, // Gone
  413, // Payload Too Large
  415, // Unsupported Media Type
  422, // Unprocessable Entity
])

/**
 * Categorize an HTTP response status code
 */
export function categorizeStatusCode(status: number): 'retryable' | 'permanent' | 'success' {
  if (status >= 200 && status < 300) {
    return 'success'
  }
  if (RETRYABLE_STATUS_CODES.has(status)) {
    return 'retryable'
  }
  if (PERMANENT_STATUS_CODES.has(status)) {
    return 'permanent'
  }
  // Default: 5xx errors are retryable, 4xx are permanent
  return status >= 500 ? 'retryable' : 'permanent'
}

/**
 * Create an appropriate error from an HTTP response
 */
export function createErrorFromResponse(
  response: Response,
  message: string,
  attempts = 0
): RetryableError | PermanentError {
  const category = categorizeStatusCode(response.status)

  if (category === 'retryable') {
    const retryAfter = response.headers.get('Retry-After')
    let retryAfterMs: number | undefined

    if (retryAfter) {
      // Retry-After can be a number of seconds or an HTTP date
      const seconds = parseInt(retryAfter, 10)
      if (!isNaN(seconds)) {
        retryAfterMs = seconds * 1000
      } else {
        const date = new Date(retryAfter)
        if (!isNaN(date.getTime())) {
          retryAfterMs = Math.max(0, date.getTime() - Date.now())
        }
      }
    }

    return new RetryableError(
      `${message}: ${response.status} ${response.statusText}`,
      {
        statusCode: response.status,
        attempts,
        isRateLimited: response.status === 429,
        retryAfterMs,
      }
    )
  }

  return new PermanentError(
    `${message}: ${response.status} ${response.statusText}`,
    { statusCode: response.status }
  )
}

/**
 * Check if an error is a network error that should be retried
 */
export function isNetworkError(error: unknown): boolean {
  if (error instanceof TypeError) {
    const message = error.message.toLowerCase()
    return (
      message.includes('failed to fetch') ||
      message.includes('network request failed') ||
      message.includes('networkerror') ||
      message.includes('connection refused') ||
      message.includes('econnrefused') ||
      message.includes('econnreset') ||
      message.includes('etimedout') ||
      message.includes('socket hang up')
    )
  }
  if (error instanceof Error) {
    const message = error.message.toLowerCase()
    return (
      message.includes('econnrefused') ||
      message.includes('econnreset') ||
      message.includes('etimedout') ||
      message.includes('socket hang up') ||
      message.includes('network error')
    )
  }
  return false
}
