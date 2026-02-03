/**
 * API Module
 *
 * Exports versioned API schemas and utilities for client-DO communication.
 *
 * @module api
 */
export { 
// Version constants
API_VERSION, VERSION_HEADER, MIN_SUPPORTED_VERSION, MAX_SUPPORTED_VERSION, 
// Utilities
isVersionSupported, getEffectiveVersion, createVersionedHeaders, extractVersionFromRequest, } from './schemas.js';
//# sourceMappingURL=index.js.map