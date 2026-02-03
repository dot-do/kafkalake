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

import type { QueryFilter, FindOptions, ProduceMessage } from '../types.js'

// =============================================================================
// Version Constants
// =============================================================================

/**
 * Current API version
 *
 * This is the default version used by clients. When making breaking changes
 * to the API, increment this version and add backward compatibility handling.
 */
export const API_VERSION = '1'

/**
 * HTTP header name for API version
 */
export const VERSION_HEADER = 'X-KafkaLake-Version'

/**
 * Minimum supported API version
 *
 * Requests with versions below this will be rejected.
 */
export const MIN_SUPPORTED_VERSION = '1'

/**
 * Maximum supported API version
 *
 * Requests with versions above this will use the latest supported behavior.
 */
export const MAX_SUPPORTED_VERSION = '1'

// =============================================================================
// Version 1 Request Types
// =============================================================================

/**
 * Base interface for all versioned requests
 */
interface BaseRequest {
  /** API version (optional in request body, can be inferred from header) */
  version?: string
}

/**
 * Produce request payload (v1)
 *
 * Used for POST /produce endpoint to add messages to a partition.
 */
export interface ProduceRequestV1<T = unknown> extends BaseRequest {
  /** Target topic name */
  topic: string
  /** Target partition number (0-indexed) */
  partition: number
  /** Messages to produce */
  messages: ProduceMessage<T>[]
}

/**
 * Read request parameters (v1)
 *
 * Used for GET /read endpoint query parameters.
 */
export interface ReadRequestV1 {
  /** Starting offset (inclusive) */
  startOffset: string | bigint
  /** Maximum number of messages to return */
  maxMessages: number
}

/**
 * Find request payload (v1)
 *
 * Used for POST /find endpoint to query messages with filters.
 */
export interface FindRequestV1 extends BaseRequest {
  /** MongoDB-style query filter */
  filter?: QueryFilter
  /** Pagination and sorting options */
  options?: FindOptions
}

/**
 * SQL query request payload (v1)
 *
 * Used for POST /query endpoint to execute SQL queries.
 */
export interface QueryRequestV1 extends BaseRequest {
  /** SQL query string */
  query: string
}

/**
 * Flush request payload (v1)
 *
 * Used for POST /flush endpoint to trigger R2 flush.
 */
export interface FlushRequestV1 extends BaseRequest {
  // No additional fields required
}

// =============================================================================
// Version 1 Response Types
// =============================================================================

/**
 * Base interface for all versioned responses
 */
interface BaseResponse {
  /** API version used for this response */
  version?: string
}

/**
 * Produce response payload (v1)
 *
 * Returned from POST /produce endpoint.
 */
export interface ProduceResponseV1 extends BaseResponse {
  /** Assigned offsets for each produced message (as strings for BigInt compatibility) */
  offsets: string[]
}

/**
 * Message format in responses (v1)
 */
export interface MessageResponseV1<T = unknown> {
  /** Message offset (as number for JSON compatibility, may lose precision for very large values) */
  _offset: number | string
  /** Timestamp in nanoseconds (as number for JSON compatibility) */
  _ts: number | string
  /** Partition number */
  _partition: number
  /** Optional message key */
  _key?: string | number | Uint8Array
  /** Message value/payload */
  _value: T
}

/**
 * Read response payload (v1)
 *
 * Returned from GET /read endpoint.
 */
export interface ReadResponseV1<T = unknown> extends BaseResponse {
  /** Array of messages */
  messages: MessageResponseV1<T>[]
}

/**
 * Find response payload (v1)
 *
 * Returned from POST /find endpoint.
 */
export interface FindResponseV1<T = unknown> extends BaseResponse {
  /** Array of matching messages */
  messages: MessageResponseV1<T>[]
}

/**
 * SQL query response payload (v1)
 *
 * Returned from POST /query endpoint.
 */
export interface QueryResponseV1<T = unknown> extends BaseResponse {
  /** Query result rows */
  rows: T[]
}

/**
 * Metadata response payload (v1)
 *
 * Returned from GET /metadata endpoint.
 */
export interface MetadataResponseV1 extends BaseResponse {
  /** Topic name */
  topic: string
  /** Partition number */
  partition: number
  /** High watermark (next offset to be assigned) */
  highWatermark: number | string
  /** Low watermark (earliest available offset) */
  lowWatermark: number | string
  /** Number of messages in the buffer */
  bufferSize: number
}

/**
 * Flush response payload (v1)
 *
 * Returned from POST /flush endpoint.
 */
export interface FlushResponseV1 extends BaseResponse {
  /** Whether the flush was successful */
  success: boolean
}

/**
 * Error response payload (v1)
 *
 * Returned when an error occurs.
 */
export interface ErrorResponseV1 extends BaseResponse {
  /** Error message */
  error: string
  /** Error code */
  code?: string
}

// =============================================================================
// Type Aliases (Latest Version)
// =============================================================================

/**
 * Current produce request type (alias to latest version)
 */
export type ProduceRequest<T = unknown> = ProduceRequestV1<T>

/**
 * Current read request type (alias to latest version)
 */
export type ReadRequest = ReadRequestV1

/**
 * Current find request type (alias to latest version)
 */
export type FindRequest = FindRequestV1

/**
 * Current query request type (alias to latest version)
 */
export type QueryRequest = QueryRequestV1

/**
 * Current produce response type (alias to latest version)
 */
export type ProduceResponse = ProduceResponseV1

/**
 * Current read response type (alias to latest version)
 */
export type ReadResponse<T = unknown> = ReadResponseV1<T>

/**
 * Current find response type (alias to latest version)
 */
export type FindResponse<T = unknown> = FindResponseV1<T>

/**
 * Current query response type (alias to latest version)
 */
export type QueryResponse<T = unknown> = QueryResponseV1<T>

/**
 * Current metadata response type (alias to latest version)
 */
export type MetadataResponse = MetadataResponseV1

/**
 * Current error response type (alias to latest version)
 */
export type ErrorResponse = ErrorResponseV1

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
export function isVersionSupported(version: string | undefined): boolean {
  // Missing version is treated as v1 for backward compatibility
  if (!version) {
    return true
  }

  // Strict integer validation - must be only digits
  if (!/^\d+$/.test(version)) {
    return false
  }

  const versionNum = parseInt(version, 10)
  if (isNaN(versionNum)) {
    return false
  }

  const minVersion = parseInt(MIN_SUPPORTED_VERSION, 10)
  const maxVersion = parseInt(MAX_SUPPORTED_VERSION, 10)

  return versionNum >= minVersion && versionNum <= maxVersion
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
export function getEffectiveVersion(version: string | undefined): string {
  if (!version) {
    return API_VERSION // Default to current version for backward compatibility
  }

  // Strict integer validation - must be only digits
  if (!/^\d+$/.test(version)) {
    return API_VERSION
  }

  const versionNum = parseInt(version, 10)
  if (isNaN(versionNum)) {
    return API_VERSION
  }

  // Clamp to supported range
  const minVersion = parseInt(MIN_SUPPORTED_VERSION, 10)
  const maxVersion = parseInt(MAX_SUPPORTED_VERSION, 10)

  if (versionNum < minVersion) {
    return MIN_SUPPORTED_VERSION
  }
  if (versionNum > maxVersion) {
    return MAX_SUPPORTED_VERSION
  }

  return version
}

/**
 * Create standard headers for client requests
 *
 * @param additionalHeaders - Additional headers to include
 * @returns Headers object with version header included
 */
export function createVersionedHeaders(
  additionalHeaders?: Record<string, string>
): Record<string, string> {
  return {
    [VERSION_HEADER]: API_VERSION,
    ...additionalHeaders,
  }
}

/**
 * Extract version from request headers
 *
 * @param request - HTTP Request object
 * @returns Version string or undefined if not present
 */
export function extractVersionFromRequest(request: Request): string | undefined {
  return request.headers.get(VERSION_HEADER) ?? undefined
}
