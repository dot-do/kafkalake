/**
 * KafkaLake Validation Utilities
 *
 * Security validation for topic names, paths, and request sizes.
 */

import { ValidationError } from './errors.js'
import type { ConsumerGroupState } from './types.js'
import { DEFAULT_CONFIG } from './config.js'

// Re-export ValidationError for convenience
export { ValidationError }

/**
 * Error thrown when consumer group state validation fails
 */
export class ConsumerGroupValidationError extends ValidationError {
  constructor(message: string) {
    super(message)
    this.name = 'ConsumerGroupValidationError'
  }
}

/**
 * Valid topic name pattern:
 * - Alphanumeric, hyphens, underscores, and dots
 * - Must start with alphanumeric
 * - 1-255 characters
 * - No path traversal sequences
 */
const VALID_TOPIC_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,254}$/

/**
 * Disallowed patterns in topic names (path traversal attempts)
 */
const DISALLOWED_PATTERNS = [
  '..', // path traversal
  '//',  // double slash
  '\\',  // backslash
]

/**
 * Default size limits
 */
export const DEFAULT_LIMITS = {
  /** Maximum single message size in bytes (1MB) */
  MAX_MESSAGE_SIZE: DEFAULT_CONFIG.validation.maxMessageSize,
  /** Maximum batch size in bytes (10MB) */
  MAX_BATCH_SIZE: DEFAULT_CONFIG.validation.maxBatchSize,
  /** Maximum request body size in bytes (10MB) */
  MAX_REQUEST_SIZE: DEFAULT_CONFIG.validation.maxRequestSize,
  /** Maximum number of messages in a batch */
  MAX_BATCH_COUNT: DEFAULT_CONFIG.validation.maxBatchCount,
}

/**
 * Configurable validation options
 */
export interface ValidationOptions {
  maxMessageSize?: number
  maxBatchSize?: number
  maxRequestSize?: number
  maxBatchCount?: number
}

/**
 * Validate and sanitize a topic name
 *
 * @param topic - Topic name to validate
 * @returns Sanitized topic name
 * @throws ValidationError if topic name is invalid
 */
export function validateTopicName(topic: string): string {
  if (!topic || typeof topic !== 'string') {
    throw new ValidationError('Topic name is required and must be a string')
  }

  // Check for disallowed patterns
  for (const pattern of DISALLOWED_PATTERNS) {
    if (topic.includes(pattern)) {
      throw new ValidationError(`Topic name contains invalid pattern: "${pattern}"`)
    }
  }

  // Check against valid pattern
  if (!VALID_TOPIC_PATTERN.test(topic)) {
    throw new ValidationError(
      `Invalid topic name "${topic}". Topic names must be 1-255 characters, ` +
      'start with alphanumeric, and contain only alphanumeric, dots, hyphens, or underscores.'
    )
  }

  return topic
}

/**
 * Encode a topic name for use in URLs
 *
 * @param topic - Topic name to encode
 * @returns URL-encoded topic name
 * @throws ValidationError if topic name is invalid
 */
export function encodeTopicForUrl(topic: string): string {
  const validated = validateTopicName(topic)
  return encodeURIComponent(validated)
}

/**
 * Build a safe R2 storage path for a topic
 *
 * @param topic - Topic name
 * @param partition - Partition number
 * @param filename - Optional filename
 * @returns Safe R2 path
 * @throws ValidationError if topic name is invalid
 */
export function buildR2Path(topic: string, partition: number, filename?: string): string {
  const validatedTopic = validateTopicName(topic)

  if (!Number.isInteger(partition) || partition < 0) {
    throw new ValidationError('Partition must be a non-negative integer')
  }

  const basePath = `${validatedTopic}/_data/partition=${partition}`

  if (filename) {
    // Validate filename doesn't contain path traversal
    if (filename.includes('..') || filename.includes('/') || filename.includes('\\')) {
      throw new ValidationError('Filename contains invalid characters')
    }
    return `${basePath}/${filename}`
  }

  return basePath
}

/**
 * Validate message size
 *
 * @param data - Message data (string or buffer)
 * @param options - Validation options
 * @throws ValidationError if message exceeds size limit
 */
export function validateMessageSize(
  data: string | Uint8Array | ArrayBuffer,
  options: ValidationOptions = {}
): void {
  const maxSize = options.maxMessageSize ?? DEFAULT_LIMITS.MAX_MESSAGE_SIZE
  const size = typeof data === 'string' ? new TextEncoder().encode(data).length : data.byteLength

  if (size > maxSize) {
    throw new ValidationError(
      `Message size ${size} bytes exceeds maximum allowed size of ${maxSize} bytes`
    )
  }
}

/**
 * Validate batch size
 *
 * @param messages - Array of messages
 * @param options - Validation options
 * @throws ValidationError if batch exceeds limits
 */
export function validateBatchSize<T>(
  messages: T[],
  options: ValidationOptions = {}
): void {
  const maxCount = options.maxBatchCount ?? DEFAULT_LIMITS.MAX_BATCH_COUNT
  const maxSize = options.maxBatchSize ?? DEFAULT_LIMITS.MAX_BATCH_SIZE

  if (messages.length > maxCount) {
    throw new ValidationError(
      `Batch contains ${messages.length} messages, exceeds maximum of ${maxCount}`
    )
  }

  // Estimate batch size
  const serialized = JSON.stringify(messages)
  const batchSize = new TextEncoder().encode(serialized).length

  if (batchSize > maxSize) {
    throw new ValidationError(
      `Batch size ${batchSize} bytes exceeds maximum allowed size of ${maxSize} bytes`
    )
  }
}

/**
 * Validate request body size from Content-Length header
 *
 * @param contentLength - Content-Length header value
 * @param options - Validation options
 * @throws ValidationError if request exceeds size limit
 */
export function validateRequestSize(
  contentLength: string | number | undefined,
  options: ValidationOptions = {}
): void {
  const maxSize = options.maxRequestSize ?? DEFAULT_LIMITS.MAX_REQUEST_SIZE

  if (contentLength === undefined) {
    return // No Content-Length header, will validate actual body later
  }

  const size = typeof contentLength === 'string' ? parseInt(contentLength, 10) : contentLength

  if (isNaN(size) || size < 0) {
    throw new ValidationError('Invalid Content-Length header')
  }

  if (size > maxSize) {
    throw new ValidationError(
      `Request size ${size} bytes exceeds maximum allowed size of ${maxSize} bytes`
    )
  }
}

/**
 * Validate and limit request body
 *
 * @param request - Fetch Request object
 * @param options - Validation options
 * @returns Request body as string
 * @throws ValidationError if request exceeds size limit
 */
export async function validateRequestBody(
  request: Request,
  options: ValidationOptions = {}
): Promise<string> {
  const maxSize = options.maxRequestSize ?? DEFAULT_LIMITS.MAX_REQUEST_SIZE

  // First check Content-Length header
  const contentLength = request.headers.get('Content-Length') ?? undefined
  validateRequestSize(contentLength, options)

  // Read body with size limit
  const reader = request.body?.getReader()
  if (!reader) {
    return ''
  }

  const chunks: Uint8Array[] = []
  let totalSize = 0

  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break

      totalSize += value.length
      if (totalSize > maxSize) {
        throw new ValidationError(
          `Request body exceeds maximum allowed size of ${maxSize} bytes`
        )
      }

      chunks.push(value)
    }
  } finally {
    reader.releaseLock()
  }

  // Combine chunks and decode
  const combined = new Uint8Array(totalSize)
  let offset = 0
  for (const chunk of chunks) {
    combined.set(chunk, offset)
    offset += chunk.length
  }

  return new TextDecoder().decode(combined)
}

// =============================================================================
// SQL Identifier and String Escaping
// =============================================================================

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
export function escapeSqlIdentifier(identifier: string): string {
  if (!identifier || typeof identifier !== 'string') {
    throw new ValidationError('SQL identifier must be a non-empty string')
  }

  // Escape double quotes by doubling them, then wrap in double quotes
  return `"${identifier.replace(/"/g, '""')}"`
}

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
export function escapeSqlString(value: string): string {
  if (typeof value !== 'string') {
    return String(value)
  }
  // Escape single quotes by doubling them
  return value.replace(/'/g, "''")
}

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
export function escapeJsonFieldName(fieldName: string): string {
  if (!fieldName || typeof fieldName !== 'string') {
    throw new ValidationError('JSON field name must be a non-empty string')
  }

  // Disallow control characters and null bytes
  if (/[\x00-\x1f]/.test(fieldName)) {
    throw new ValidationError('JSON field name cannot contain control characters')
  }

  // Escape characters that could break out of JSON path expressions
  // Single quotes need to be escaped for SQL string context
  return fieldName.replace(/'/g, "''")
}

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
export function validateConsumerGroupState(data: unknown): ConsumerGroupState {
  // Check that data is an object
  if (data === null || data === undefined || typeof data !== 'object' || Array.isArray(data)) {
    throw new ConsumerGroupValidationError(
      'Consumer group state must be an object'
    )
  }

  const obj = data as Record<string, unknown>

  // Validate groupId
  if (!('groupId' in obj)) {
    throw new ConsumerGroupValidationError(
      'Missing required field: groupId'
    )
  }
  if (typeof obj.groupId !== 'string') {
    throw new ConsumerGroupValidationError(
      'Field groupId must be a string'
    )
  }
  if (obj.groupId === '') {
    throw new ConsumerGroupValidationError(
      'Field groupId must be a non-empty string'
    )
  }

  // Validate offsets
  if (!('offsets' in obj)) {
    throw new ConsumerGroupValidationError(
      'Missing required field: offsets'
    )
  }
  if (obj.offsets === null || typeof obj.offsets !== 'object' || Array.isArray(obj.offsets)) {
    throw new ConsumerGroupValidationError(
      'Field offsets must be an object'
    )
  }

  // Validate updatedAt
  if (!('updatedAt' in obj)) {
    throw new ConsumerGroupValidationError(
      'Missing required field: updatedAt'
    )
  }
  if (typeof obj.updatedAt !== 'number') {
    throw new ConsumerGroupValidationError(
      'Field updatedAt must be a number'
    )
  }
  if (obj.updatedAt < 0) {
    throw new ConsumerGroupValidationError(
      'Field updatedAt must be a non-negative number'
    )
  }

  // Validate and convert offsets structure
  const offsets = obj.offsets as Record<string, unknown>
  const validatedOffsets: Record<string, Record<number, bigint>> = {}

  for (const topic of Object.keys(offsets)) {
    const partitionOffsets = offsets[topic]

    if (partitionOffsets === null || typeof partitionOffsets !== 'object' || Array.isArray(partitionOffsets)) {
      throw new ConsumerGroupValidationError(
        `Offsets for topic "${topic}" must be an object`
      )
    }

    const partitionMap = partitionOffsets as Record<string, unknown>
    validatedOffsets[topic] = {}

    for (const partitionKey of Object.keys(partitionMap)) {
      // Validate partition key is a non-negative integer
      const partition = parseInt(partitionKey, 10)
      if (isNaN(partition) || !Number.isInteger(partition)) {
        throw new ConsumerGroupValidationError(
          `Partition key "${partitionKey}" must be an integer`
        )
      }
      if (partition < 0) {
        throw new ConsumerGroupValidationError(
          `Partition key "${partitionKey}" must be a non-negative integer`
        )
      }

      // Validate and convert offset value
      const offsetValue = partitionMap[partitionKey]
      let offset: bigint

      if (typeof offsetValue === 'bigint') {
        offset = offsetValue
      } else if (typeof offsetValue === 'number' && Number.isFinite(offsetValue)) {
        offset = BigInt(Math.floor(offsetValue))
      } else if (typeof offsetValue === 'string') {
        try {
          offset = BigInt(offsetValue)
        } catch {
          throw new ConsumerGroupValidationError(
            `Offset value "${offsetValue}" for topic "${topic}" partition ${partition} must be convertible to bigint`
          )
        }
      } else {
        throw new ConsumerGroupValidationError(
          `Offset value for topic "${topic}" partition ${partition} must be a bigint, number, or numeric string`
        )
      }

      if (offset < 0n) {
        throw new ConsumerGroupValidationError(
          `Offset value for topic "${topic}" partition ${partition} must be a non-negative bigint`
        )
      }

      validatedOffsets[topic][partition] = offset
    }
  }

  // Return validated state with extra fields preserved for forward compatibility
  return {
    ...obj,
    groupId: obj.groupId as string,
    offsets: validatedOffsets,
    updatedAt: obj.updatedAt as number,
  } as ConsumerGroupState
}
