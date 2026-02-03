/**
 * KafkaLake Validation Utilities
 *
 * Security validation for topic names, paths, and request sizes.
 */
import { ValidationError } from './errors.js';
import type { ConsumerGroupState } from './types.js';
export { ValidationError };
/**
 * Error thrown when consumer group state validation fails
 */
export declare class ConsumerGroupValidationError extends ValidationError {
    constructor(message: string);
}
/**
 * Default size limits
 */
export declare const DEFAULT_LIMITS: {
    /** Maximum single message size in bytes (1MB) */
    MAX_MESSAGE_SIZE: number;
    /** Maximum batch size in bytes (10MB) */
    MAX_BATCH_SIZE: number;
    /** Maximum request body size in bytes (10MB) */
    MAX_REQUEST_SIZE: number;
    /** Maximum number of messages in a batch */
    MAX_BATCH_COUNT: 10000;
};
/**
 * Configurable validation options
 */
export interface ValidationOptions {
    maxMessageSize?: number;
    maxBatchSize?: number;
    maxRequestSize?: number;
    maxBatchCount?: number;
}
/**
 * Validate and sanitize a topic name
 *
 * @param topic - Topic name to validate
 * @returns Sanitized topic name
 * @throws ValidationError if topic name is invalid
 */
export declare function validateTopicName(topic: string): string;
/**
 * Encode a topic name for use in URLs
 *
 * @param topic - Topic name to encode
 * @returns URL-encoded topic name
 * @throws ValidationError if topic name is invalid
 */
export declare function encodeTopicForUrl(topic: string): string;
/**
 * Build a safe R2 storage path for a topic
 *
 * @param topic - Topic name
 * @param partition - Partition number
 * @param filename - Optional filename
 * @returns Safe R2 path
 * @throws ValidationError if topic name is invalid
 */
export declare function buildR2Path(topic: string, partition: number, filename?: string): string;
/**
 * Validate message size
 *
 * @param data - Message data (string or buffer)
 * @param options - Validation options
 * @throws ValidationError if message exceeds size limit
 */
export declare function validateMessageSize(data: string | Uint8Array | ArrayBuffer, options?: ValidationOptions): void;
/**
 * Validate batch size
 *
 * @param messages - Array of messages
 * @param options - Validation options
 * @throws ValidationError if batch exceeds limits
 */
export declare function validateBatchSize<T>(messages: T[], options?: ValidationOptions): void;
/**
 * Validate request body size from Content-Length header
 *
 * @param contentLength - Content-Length header value
 * @param options - Validation options
 * @throws ValidationError if request exceeds size limit
 */
export declare function validateRequestSize(contentLength: string | number | undefined, options?: ValidationOptions): void;
/**
 * Validate and limit request body
 *
 * @param request - Fetch Request object
 * @param options - Validation options
 * @returns Request body as string
 * @throws ValidationError if request exceeds size limit
 */
export declare function validateRequestBody(request: Request, options?: ValidationOptions): Promise<string>;
/**
 * Escape a SQL identifier (table name, column name) for safe use in SQL statements.
 *
 * This function quotes identifiers using double quotes and escapes any existing
 * double quotes by doubling them, following the SQL standard. This prevents
 * SQL injection through identifier manipulation.
 *
 * @param identifier - The identifier to escape
 * @returns The safely escaped identifier wrapped in double quotes
 * @throws ValidationError if identifier is empty or not a string
 *
 * @example
 * ```typescript
 * escapeSqlIdentifier('my_table')       // '"my_table"'
 * escapeSqlIdentifier('table"name')     // '"table""name"'
 * escapeSqlIdentifier('user input')     // '"user input"'
 * ```
 */
export declare function escapeSqlIdentifier(identifier: string): string;
/**
 * Escape a string value for safe use in SQL statements.
 *
 * This function escapes single quotes by doubling them, following SQL standard.
 * The result should be used with single quotes around it in SQL statements.
 *
 * @param value - The string value to escape
 * @returns The safely escaped string (without surrounding quotes)
 *
 * @example
 * ```typescript
 * escapeSqlString("test")        // "test"
 * escapeSqlString("it's")        // "it''s"
 * escapeSqlString("O'Brien")     // "O''Brien"
 * ```
 */
export declare function escapeSqlString(value: string): string;
/**
 * Validate and escape a JSON field name for use in SQL JSON path expressions.
 *
 * JSON field names in SQL need special handling to prevent injection through
 * carefully crafted field names. This function validates and escapes field
 * names for safe use in json_extract() and similar functions.
 *
 * @param fieldName - The JSON field name to escape
 * @returns The safely escaped field name
 * @throws ValidationError if field name is invalid
 *
 * @example
 * ```typescript
 * escapeJsonFieldName('action')        // 'action'
 * escapeJsonFieldName("field'name")    // "field''name"
 * ```
 */
export declare function escapeJsonFieldName(fieldName: string): string;
/**
 * Validate consumer group state loaded from JSON storage
 *
 * Performs runtime validation of the ConsumerGroupState structure:
 * - Required fields: groupId (non-empty string), offsets (object), updatedAt (non-negative number)
 * - Offsets structure: topic (string) -> partition (non-negative integer) -> offset (bigint)
 * - Converts string/number offsets to bigint for compatibility with JSON serialization
 * - Allows extra fields for forward compatibility
 *
 * @param data - Unknown data to validate
 * @returns Validated ConsumerGroupState
 * @throws ConsumerGroupValidationError if validation fails
 */
export declare function validateConsumerGroupState(data: unknown): ConsumerGroupState;
//# sourceMappingURL=validation.d.ts.map