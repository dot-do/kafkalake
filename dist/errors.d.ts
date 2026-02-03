/**
 * KafkaLake Error Classes
 */
/**
 * Base error for KafkaLake operations
 */
export declare class KafkaLakeError extends Error {
    constructor(message: string, options?: ErrorOptions);
}
/**
 * Error thrown when consumer operations fail
 */
export declare class ConsumerError extends KafkaLakeError {
    constructor(message: string, options?: ErrorOptions);
}
/**
 * Error thrown when producer operations fail
 */
export declare class ProducerError extends KafkaLakeError {
    constructor(message: string, options?: ErrorOptions);
}
/**
 * Error thrown when validation fails
 */
export declare class ValidationError extends KafkaLakeError {
    constructor(message: string, options?: ErrorOptions);
}
/**
 * Error thrown when query operations fail
 */
export declare class QueryError extends KafkaLakeError {
    constructor(message: string, options?: ErrorOptions);
}
/**
 * Error thrown when streaming operations fail
 */
export declare class StreamingError extends KafkaLakeError {
    constructor(message: string, options?: ErrorOptions);
}
/**
 * Error that can be retried (e.g., 503, 429, network timeouts)
 */
export declare class RetryableError extends KafkaLakeError {
    /** HTTP status code if applicable */
    readonly statusCode?: number;
    /** Number of retry attempts made */
    readonly attempts: number;
    /** Whether the error is due to rate limiting */
    readonly isRateLimited: boolean;
    /** Suggested retry delay in milliseconds (e.g., from Retry-After header) */
    readonly retryAfterMs?: number;
    constructor(message: string, options?: {
        statusCode?: number;
        attempts?: number;
        isRateLimited?: boolean;
        retryAfterMs?: number;
        cause?: Error;
    });
}
/**
 * Permanent error that should not be retried (e.g., 400, 404, 422)
 */
export declare class PermanentError extends KafkaLakeError {
    /** HTTP status code if applicable */
    readonly statusCode?: number;
    /** Error code for programmatic handling */
    readonly code?: string;
    constructor(message: string, options?: {
        statusCode?: number;
        code?: string;
        cause?: Error;
    });
}
/**
 * Error thrown when serialization/deserialization fails
 */
export declare class SerializationError extends PermanentError {
    constructor(message: string, cause?: Error);
}
/**
 * Error thrown when SSE parsing fails
 *
 * Used to track parse errors in SSE streams and prevent silent data loss.
 * Includes the raw data that failed to parse for debugging.
 */
export declare class SSEParseError extends KafkaLakeError {
    /** The raw SSE data that failed to parse */
    readonly rawData: string;
    /** The number of parse errors that have occurred in this stream */
    readonly errorCount: number;
    /** The maximum allowed parse errors before throwing */
    readonly maxErrors: number;
    constructor(message: string, options: {
        rawData: string;
        errorCount: number;
        maxErrors: number;
        cause?: Error;
    });
}
/**
 * Error thrown when the circuit breaker is open
 */
export declare class CircuitBreakerOpenError extends RetryableError {
    /** When the circuit breaker will allow the next request */
    readonly resetAt: number;
    constructor(message: string, resetAt: number);
}
/**
 * Error thrown when an SSE message exceeds the size limit
 *
 * This prevents memory exhaustion attacks from malicious servers
 * sending huge JSON objects through SSE streams.
 */
export declare class SSEMessageTooLargeError extends KafkaLakeError {
    /** The actual size of the message in bytes */
    readonly size: number;
    /** The maximum allowed size in bytes */
    readonly maxSize: number;
    constructor(message: string, options: {
        size: number;
        maxSize: number;
    });
}
/**
 * Error thrown for partial batch failures
 */
export declare class PartialBatchError extends KafkaLakeError {
    /** Successful offsets from the batch */
    readonly successfulOffsets: bigint[];
    /** Failed message indices */
    readonly failedIndices: number[];
    /** Underlying errors for each failure */
    readonly errors: Error[];
    constructor(message: string, options: {
        successfulOffsets: bigint[];
        failedIndices: number[];
        errors: Error[];
    });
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
export declare function wrapError(error: unknown, ErrorClass: new (message: string, options?: ErrorOptions) => KafkaLakeError, context?: string): KafkaLakeError;
/**
 * HTTP status codes that indicate retryable errors
 */
export declare const RETRYABLE_STATUS_CODES: Set<number>;
/**
 * HTTP status codes that indicate permanent errors
 */
export declare const PERMANENT_STATUS_CODES: Set<number>;
/**
 * Categorize an HTTP response status code
 */
export declare function categorizeStatusCode(status: number): 'retryable' | 'permanent' | 'success';
/**
 * Create an appropriate error from an HTTP response
 */
export declare function createErrorFromResponse(response: Response, message: string, attempts?: number): RetryableError | PermanentError;
/**
 * Check if an error is a network error that should be retried
 */
export declare function isNetworkError(error: unknown): boolean;
//# sourceMappingURL=errors.d.ts.map