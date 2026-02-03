/**
 * Fetch Helpers - Reusable HTTP fetch utilities with consistent error handling
 *
 * Provides typed fetch wrappers that handle common patterns like JSON
 * responses, error transformation, and connection failure handling.
 */
import { ConsumerError, KafkaLakeError } from '../errors.js';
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
export async function fetchJson(url, options = {}) {
    const { apiKey, errorClass = KafkaLakeError, errorPrefix = 'Request failed', ...fetchOptions } = options;
    // Add authorization header if API key is provided
    const headers = {
        ...(fetchOptions.headers ?? {}),
    };
    if (apiKey) {
        headers['Authorization'] = `Bearer ${apiKey}`;
    }
    try {
        const response = await fetch(url, {
            ...fetchOptions,
            headers,
        });
        if (!response.ok) {
            throw new errorClass(`${errorPrefix}: ${response.statusText}`);
        }
        return (await response.json());
    }
    catch (error) {
        if (error instanceof KafkaLakeError) {
            throw error;
        }
        // Handle network errors (ECONNREFUSED, etc.)
        const errorMessage = error instanceof Error ? error.message : String(error);
        throw new errorClass(`Connection failed: ${errorMessage}`);
    }
}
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
export async function fetchJsonForConsumer(url, options = {}) {
    return fetchJson(url, {
        ...options,
        errorClass: ConsumerError,
    });
}
/**
 * Fetch JSON with automatic retry on failure.
 *
 * @param url - The URL to fetch from
 * @param options - Fetch options plus retry configuration
 * @returns Parsed JSON response
 * @throws Error after all retries exhausted
 */
export async function fetchJsonWithRetry(url, options = {}) {
    const { maxRetries = 3, retryDelayMs = 1000, retryOn = (error) => error.message.includes('Connection failed'), ...fetchOptions } = options;
    let lastError;
    for (let attempt = 0; attempt <= maxRetries; attempt++) {
        try {
            return await fetchJson(url, fetchOptions);
        }
        catch (error) {
            lastError = error;
            if (attempt < maxRetries && retryOn(lastError)) {
                await new Promise((resolve) => setTimeout(resolve, retryDelayMs * Math.pow(2, attempt)));
                continue;
            }
            throw error;
        }
    }
    throw lastError;
}
/**
 * Fetch JSON that may return null for 404 responses.
 *
 * @param url - The URL to fetch from
 * @param options - Fetch options
 * @returns Parsed JSON response or null if 404
 * @throws Error on other non-OK responses or connection failure
 */
export async function fetchJsonOrNull(url, options = {}) {
    const { apiKey, errorClass = KafkaLakeError, errorPrefix = 'Request failed', ...fetchOptions } = options;
    // Add authorization header if API key is provided
    const headers = {
        ...(fetchOptions.headers ?? {}),
    };
    if (apiKey) {
        headers['Authorization'] = `Bearer ${apiKey}`;
    }
    try {
        const response = await fetch(url, {
            ...fetchOptions,
            headers,
        });
        if (response.status === 404) {
            return null;
        }
        if (!response.ok) {
            throw new errorClass(`${errorPrefix}: ${response.statusText}`);
        }
        return (await response.json());
    }
    catch (error) {
        if (error instanceof KafkaLakeError) {
            throw error;
        }
        const errorMessage = error instanceof Error ? error.message : String(error);
        throw new errorClass(`Connection failed: ${errorMessage}`);
    }
}
/**
 * Send JSON to a URL with consistent error handling.
 *
 * @param url - The URL to send to
 * @param body - The body to send (will be JSON stringified)
 * @param options - Fetch options
 * @returns Parsed JSON response
 * @throws Error on failure
 */
export async function sendJson(url, body, options = {}) {
    const { method = 'POST', ...restOptions } = options;
    return fetchJson(url, {
        ...restOptions,
        method,
        headers: {
            'Content-Type': 'application/json',
            ...(restOptions.headers ?? {}),
        },
        body: JSON.stringify(body),
    });
}
//# sourceMappingURL=fetch-helpers.js.map