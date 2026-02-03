/**
 * API Versioning Schemas for KafkaLake
 *
 * This module defines versioned request/response types for client-DO communication.
 * Adding API versioning allows for future breaking changes without affecting
 * existing clients by maintaining backward compatibility.
 *
 * ## Version Header
 *
 * All client requests should include the `X-KafkaLake-Version` header.
 * The PartitionDO checks this header and handles requests appropriately.
 * Missing version headers are treated as v1 for backward compatibility.
 *
 * @module api/schemas
 */
// =============================================================================
// Version Constants
// =============================================================================
/**
 * Current API version
 *
 * This is the default version used by clients. When making breaking changes
 * to the API, increment this version and add backward compatibility handling.
 */
export const API_VERSION = '1';
/**
 * HTTP header name for API version
 */
export const VERSION_HEADER = 'X-KafkaLake-Version';
/**
 * Minimum supported API version
 *
 * Requests with versions below this will be rejected.
 */
export const MIN_SUPPORTED_VERSION = '1';
/**
 * Maximum supported API version
 *
 * Requests with versions above this will use the latest supported behavior.
 */
export const MAX_SUPPORTED_VERSION = '1';
// =============================================================================
// Version Utilities
// =============================================================================
/**
 * Check if an API version is supported
 *
 * Valid versions are integer strings like '1', '2', etc.
 * Invalid formats like 'v1', '1.0', 'abc' are rejected.
 *
 * @param version - Version string to check (e.g., '1', '2')
 * @returns true if the version is supported
 */
export function isVersionSupported(version) {
    // Missing version is treated as v1 for backward compatibility
    if (!version) {
        return true;
    }
    // Strict integer validation - must be only digits
    if (!/^\d+$/.test(version)) {
        return false;
    }
    const versionNum = parseInt(version, 10);
    if (isNaN(versionNum)) {
        return false;
    }
    const minVersion = parseInt(MIN_SUPPORTED_VERSION, 10);
    const maxVersion = parseInt(MAX_SUPPORTED_VERSION, 10);
    return versionNum >= minVersion && versionNum <= maxVersion;
}
/**
 * Get the effective version for a request
 *
 * If no version is provided, returns the default (v1) for backward compatibility.
 * Invalid version formats default to the current API version.
 *
 * @param version - Version from request header or body
 * @returns Normalized version string
 */
export function getEffectiveVersion(version) {
    if (!version) {
        return API_VERSION; // Default to current version for backward compatibility
    }
    // Strict integer validation - must be only digits
    if (!/^\d+$/.test(version)) {
        return API_VERSION;
    }
    const versionNum = parseInt(version, 10);
    if (isNaN(versionNum)) {
        return API_VERSION;
    }
    // Clamp to supported range
    const minVersion = parseInt(MIN_SUPPORTED_VERSION, 10);
    const maxVersion = parseInt(MAX_SUPPORTED_VERSION, 10);
    if (versionNum < minVersion) {
        return MIN_SUPPORTED_VERSION;
    }
    if (versionNum > maxVersion) {
        return MAX_SUPPORTED_VERSION;
    }
    return version;
}
/**
 * Create standard headers for client requests
 *
 * @param additionalHeaders - Additional headers to include
 * @returns Headers object with version header included
 */
export function createVersionedHeaders(additionalHeaders) {
    return {
        [VERSION_HEADER]: API_VERSION,
        ...additionalHeaders,
    };
}
/**
 * Extract version from request headers
 *
 * @param request - HTTP Request object
 * @returns Version string or undefined if not present
 */
export function extractVersionFromRequest(request) {
    return request.headers.get(VERSION_HEADER) ?? undefined;
}
//# sourceMappingURL=schemas.js.map