/**
 * API Module
 *
 * Exports versioned API schemas and utilities for client-DO communication.
 *
 * @module api
 */

export {
  // Version constants
  API_VERSION,
  VERSION_HEADER,
  MIN_SUPPORTED_VERSION,
  MAX_SUPPORTED_VERSION,

  // V1 Request types
  type ProduceRequestV1,
  type ReadRequestV1,
  type FindRequestV1,
  type QueryRequestV1,
  type FlushRequestV1,

  // V1 Response types
  type ProduceResponseV1,
  type MessageResponseV1,
  type ReadResponseV1,
  type FindResponseV1,
  type QueryResponseV1,
  type MetadataResponseV1,
  type FlushResponseV1,
  type ErrorResponseV1,

  // Current version type aliases
  type ProduceRequest,
  type ReadRequest,
  type FindRequest,
  type QueryRequest,
  type ProduceResponse,
  type ReadResponse,
  type FindResponse,
  type QueryResponse,
  type MetadataResponse,
  type ErrorResponse,

  // Utilities
  isVersionSupported,
  getEffectiveVersion,
  createVersionedHeaders,
  extractVersionFromRequest,
} from './schemas.js'
