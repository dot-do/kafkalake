/**
 * Fetch Helpers - Reusable HTTP fetch utilities with consistent error handling
 *
 * Provides typed fetch wrappers that handle common patterns like JSON
 * responses, error transformation, and connection failure handling.
 */
/**
 * Options for fetchJson
 */
export interface FetchJsonOptions extends RequestInit {
    /** API key for Bearer authentication */
    apiKey?: string;
    /** Custom error class to throw on failure */
    errorClass?: new (message: string) => Error;
    /** Custom error message prefix for non-OK responses */
    errorPrefix?: string;
}
/**
 * Fetch JSON from a URL with consistent error handling.
 *
 * Handles:
 * - JSON parsing
 * - Non-OK response status
 * - Network/connection errors
 * - Bearer token authentication
 *
 * @param url - The URL to fetch from
 * @param options - Fetch options plus additional helpers
 * @returns Parsed JSON response
 * @throws Error on non-OK response or connection failure
 */
export declare function fetchJson<T>(url: string, options?: FetchJsonOptions): Promise<T>;
/**
 * Fetch JSON with ConsumerError for consumer operations.
 *
 * Convenience wrapper around fetchJson that uses ConsumerError.
 *
 * @param url - The URL to fetch from
 * @param options - Fetch options
 * @returns Parsed JSON response
 * @throws ConsumerError on failure
 */
export declare function fetchJsonForConsumer<T>(url: string, options?: FetchJsonOptions): Promise<T>;
/**
 * Fetch JSON with automatic retry on failure.
 *
 * @param url - The URL to fetch from
 * @param options - Fetch options plus retry configuration
 * @returns Parsed JSON response
 * @throws Error after all retries exhausted
 */
export declare function fetchJsonWithRetry<T>(url: string, options?: FetchJsonOptions & {
    maxRetries?: number;
    retryDelayMs?: number;
    retryOn?: (error: Error) => boolean;
}): Promise<T>;
/**
 * Fetch JSON that may return null for 404 responses.
 *
 * @param url - The URL to fetch from
 * @param options - Fetch options
 * @returns Parsed JSON response or null if 404
 * @throws Error on other non-OK responses or connection failure
 */
export declare function fetchJsonOrNull<T>(url: string, options?: FetchJsonOptions): Promise<T | null>;
/**
 * Send JSON to a URL with consistent error handling.
 *
 * @param url - The URL to send to
 * @param body - The body to send (will be JSON stringified)
 * @param options - Fetch options
 * @returns Parsed JSON response
 * @throws Error on failure
 */
export declare function sendJson<T, R = void>(url: string, body: T, options?: FetchJsonOptions & {
    method?: 'POST' | 'PUT' | 'PATCH';
}): Promise<R>;
//# sourceMappingURL=fetch-helpers.d.ts.map