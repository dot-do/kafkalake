/**
 * Runtime validation for API request bodies.
 *
 * Provides lightweight validation functions for critical endpoints without
 * external dependencies like Zod to keep bundle size minimal.
 */

import { ValidationError } from '../errors.js'
import type { QueryFilter, FindOptions } from '../types.js'

// Re-export ValidationError for convenience
export { ValidationError }

// ============================================================================
// Type Guards
// ============================================================================

/**
 * Check if a value is a plain object (not null, array, or primitive)
 */
function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

/**
 * Check if a value is a non-empty string
 */
function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0
}

/**
 * Check if a value is a non-negative integer
 */
function isNonNegativeInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= 0
}

/**
 * Check if a value is a positive integer
 */
function isPositiveInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value > 0
}

// ============================================================================
// Request Types
// ============================================================================

/**
 * Individual message in a produce request
 */
export interface ProduceMessageInput {
  key?: string | number | Uint8Array
  value: unknown
  headers?: Record<string, string>
}

/**
 * Produce request body
 */
export interface ProduceRequest {
  topic: string
  partition: number
  messages: ProduceMessageInput[]
}

/**
 * Consume request body (for POST-based consume)
 */
export interface ConsumeRequest {
  topic: string
  partition?: number
  startOffset?: string | number | bigint
  maxMessages?: number
  groupId?: string
}

/**
 * Commit request body for consumer groups
 */
export interface CommitRequest {
  memberId: string
  offsets: Record<string, Record<number, string | number | bigint>>
}

/**
 * Query/find request body
 */
export interface QueryRequest {
  filter?: QueryFilter
  options?: FindOptions
}

/**
 * SQL query request body
 */
export interface SQLQueryRequest {
  query: string
}

/**
 * Acquire request body for share groups
 */
export interface AcquireRequest {
  memberId: string
  topic: string
  partition: number
  maxMessages: number
}

/**
 * Accept/Release/Reject request body for share groups
 */
export interface AcknowledgeRequest {
  acquisitionId: string
  memberId?: string
  error?: string
}

/**
 * Join consumer group request body
 */
export interface JoinRequest {
  groupId: string
  memberId: string
  clientId?: string
  topics?: string[]
}

// ============================================================================
// Validation Functions
// ============================================================================

/**
 * Validate a produce request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated ProduceRequest
 * @throws ValidationError if validation fails
 */
export function validateProduceRequest(body: unknown): ProduceRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  // Validate topic
  if (!('topic' in body)) {
    throw new ValidationError('Missing required field: topic')
  }
  if (!isNonEmptyString(body.topic)) {
    throw new ValidationError('Field "topic" must be a non-empty string')
  }

  // Validate partition
  if (!('partition' in body)) {
    throw new ValidationError('Missing required field: partition')
  }
  if (!isNonNegativeInteger(body.partition)) {
    throw new ValidationError('Field "partition" must be a non-negative integer')
  }

  // Validate messages array
  if (!('messages' in body)) {
    throw new ValidationError('Missing required field: messages')
  }
  if (!Array.isArray(body.messages)) {
    throw new ValidationError('Field "messages" must be an array')
  }
  if (body.messages.length === 0) {
    throw new ValidationError('Field "messages" must contain at least one message')
  }

  // Validate each message and build typed array
  const validatedMessages: ProduceMessageInput[] = []
  for (let i = 0; i < body.messages.length; i++) {
    const msg = body.messages[i]
    if (!isObject(msg)) {
      throw new ValidationError(`messages[${i}] must be an object`)
    }

    // value is required
    if (!('value' in msg)) {
      throw new ValidationError(`messages[${i}].value is required`)
    }

    // key is optional but must be string, number, or Uint8Array if present
    let validatedKey: string | number | Uint8Array | undefined
    if ('key' in msg && msg.key !== undefined) {
      const keyType = typeof msg.key
      const isValidKey = keyType === 'string' ||
        keyType === 'number' ||
        msg.key instanceof Uint8Array
      if (!isValidKey) {
        throw new ValidationError(`messages[${i}].key must be a string, number, or Uint8Array`)
      }
      validatedKey = msg.key as string | number | Uint8Array
    }

    // headers is optional but must be an object with string values if present
    let validatedHeaders: Record<string, string> | undefined
    if ('headers' in msg && msg.headers !== undefined) {
      if (!isObject(msg.headers)) {
        throw new ValidationError(`messages[${i}].headers must be an object`)
      }
      validatedHeaders = {}
      for (const [key, value] of Object.entries(msg.headers)) {
        if (typeof value !== 'string') {
          throw new ValidationError(`messages[${i}].headers["${key}"] must be a string`)
        }
        validatedHeaders[key] = value
      }
    }

    // Build validated message
    const validatedMessage: ProduceMessageInput = {
      value: msg.value,
    }
    if (validatedKey !== undefined) {
      validatedMessage.key = validatedKey
    }
    if (validatedHeaders !== undefined) {
      validatedMessage.headers = validatedHeaders
    }
    validatedMessages.push(validatedMessage)
  }

  // Construct and return properly typed object
  return {
    topic: body.topic,
    partition: body.partition,
    messages: validatedMessages,
  }
}

/**
 * Validate a consume request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated ConsumeRequest
 * @throws ValidationError if validation fails
 */
export function validateConsumeRequest(body: unknown): ConsumeRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  // Validate topic
  if (!('topic' in body)) {
    throw new ValidationError('Missing required field: topic')
  }
  if (!isNonEmptyString(body.topic)) {
    throw new ValidationError('Field "topic" must be a non-empty string')
  }

  // Validate partition (optional)
  if ('partition' in body && body.partition !== undefined) {
    if (!isNonNegativeInteger(body.partition)) {
      throw new ValidationError('Field "partition" must be a non-negative integer')
    }
  }

  // Validate startOffset (optional)
  if ('startOffset' in body && body.startOffset !== undefined) {
    const offset = body.startOffset
    const isValidOffset = typeof offset === 'string' ||
      typeof offset === 'number' ||
      typeof offset === 'bigint'
    if (!isValidOffset) {
      throw new ValidationError('Field "startOffset" must be a string, number, or bigint')
    }
  }

  // Validate maxMessages (optional)
  if ('maxMessages' in body && body.maxMessages !== undefined) {
    if (!isPositiveInteger(body.maxMessages)) {
      throw new ValidationError('Field "maxMessages" must be a positive integer')
    }
  }

  // Validate groupId (optional)
  if ('groupId' in body && body.groupId !== undefined) {
    if (!isNonEmptyString(body.groupId)) {
      throw new ValidationError('Field "groupId" must be a non-empty string')
    }
  }

  // Construct and return properly typed object
  const result: ConsumeRequest = {
    topic: body.topic,
  }
  if ('partition' in body && body.partition !== undefined) {
    result.partition = body.partition as number
  }
  if ('startOffset' in body && body.startOffset !== undefined) {
    result.startOffset = body.startOffset as string | number | bigint
  }
  if ('maxMessages' in body && body.maxMessages !== undefined) {
    result.maxMessages = body.maxMessages as number
  }
  if ('groupId' in body && body.groupId !== undefined) {
    result.groupId = body.groupId as string
  }
  return result
}

/**
 * Validate a commit request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated CommitRequest
 * @throws ValidationError if validation fails
 */
export function validateCommitRequest(body: unknown): CommitRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  // Validate memberId
  if (!('memberId' in body)) {
    throw new ValidationError('Missing required field: memberId')
  }
  if (!isNonEmptyString(body.memberId)) {
    throw new ValidationError('Field "memberId" must be a non-empty string')
  }

  // Validate offsets
  if (!('offsets' in body)) {
    throw new ValidationError('Missing required field: offsets')
  }
  if (!isObject(body.offsets)) {
    throw new ValidationError('Field "offsets" must be an object')
  }

  // Validate offsets structure and build typed object: topic -> partition -> offset
  const validatedOffsets: Record<string, Record<number, string | number | bigint>> = {}
  for (const [topic, partitions] of Object.entries(body.offsets)) {
    if (!isObject(partitions)) {
      throw new ValidationError(`offsets["${topic}"] must be an object`)
    }
    validatedOffsets[topic] = {}
    for (const [partitionStr, offset] of Object.entries(partitions)) {
      const partition = parseInt(partitionStr, 10)
      if (isNaN(partition) || partition < 0) {
        throw new ValidationError(`offsets["${topic}"]["${partitionStr}"] partition must be a non-negative integer`)
      }

      const isValidOffset = typeof offset === 'string' ||
        typeof offset === 'number' ||
        typeof offset === 'bigint'
      if (!isValidOffset) {
        throw new ValidationError(`offsets["${topic}"][${partition}] must be a string, number, or bigint`)
      }
      validatedOffsets[topic][partition] = offset as string | number | bigint
    }
  }

  // Construct and return properly typed object
  return {
    memberId: body.memberId,
    offsets: validatedOffsets,
  }
}

/**
 * Validate a query/find request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated QueryRequest
 * @throws ValidationError if validation fails
 */
export function validateQueryRequest(body: unknown): QueryRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  // Validate filter (optional) and store if valid
  let validatedFilter: QueryFilter | undefined
  if ('filter' in body && body.filter !== undefined) {
    if (!isObject(body.filter)) {
      throw new ValidationError('Field "filter" must be an object')
    }
    // Deep validation of filter operators could be added here
    validateQueryFilter(body.filter)
    validatedFilter = body.filter as QueryFilter
  }

  // Validate options (optional) and store if valid
  let validatedOptions: FindOptions | undefined
  if ('options' in body && body.options !== undefined) {
    if (!isObject(body.options)) {
      throw new ValidationError('Field "options" must be an object')
    }
    validateFindOptions(body.options)
    validatedOptions = buildFindOptions(body.options)
  }

  // Construct and return properly typed object
  const result: QueryRequest = {}
  if (validatedFilter !== undefined) {
    result.filter = validatedFilter
  }
  if (validatedOptions !== undefined) {
    result.options = validatedOptions
  }
  return result
}

/**
 * Validate a QueryFilter object
 *
 * @param filter - Filter object to validate
 * @throws ValidationError if validation fails
 */
function validateQueryFilter(filter: Record<string, unknown>): void {
  for (const [key, value] of Object.entries(filter)) {
    // Skip null/undefined values
    if (value === null || value === undefined) continue

    // If value is an object, validate comparison operators
    if (isObject(value)) {
      validateComparisonOperators(key, value)
    }
    // Direct values are allowed (implicit $eq)
  }
}

/**
 * Validate comparison operators in a filter
 *
 * @param field - Field name being filtered
 * @param operators - Object containing operators
 * @throws ValidationError if validation fails
 */
function validateComparisonOperators(field: string, operators: Record<string, unknown>): void {
  const validOperators = new Set([
    '$eq', '$ne', '$gt', '$gte', '$lt', '$lte', '$in', '$nin', '$exists', '$regex'
  ])

  for (const [op, value] of Object.entries(operators)) {
    if (!validOperators.has(op)) {
      throw new ValidationError(`Unknown comparison operator "${op}" for field "${field}"`)
    }

    // Validate specific operators
    switch (op) {
      case '$in':
      case '$nin':
        if (!Array.isArray(value)) {
          throw new ValidationError(`Operator "${op}" for field "${field}" requires an array`)
        }
        break

      case '$exists':
        if (typeof value !== 'boolean') {
          throw new ValidationError(`Operator "$exists" for field "${field}" requires a boolean`)
        }
        break

      case '$regex':
        if (typeof value !== 'string' && !(value instanceof RegExp)) {
          throw new ValidationError(`Operator "$regex" for field "${field}" requires a string or RegExp`)
        }
        break

      // $eq, $ne, $gt, $gte, $lt, $lte accept any comparable value
    }
  }
}

/**
 * Validate FindOptions object
 *
 * @param options - Options object to validate
 * @throws ValidationError if validation fails
 */
function validateFindOptions(options: Record<string, unknown>): void {
  // Validate limit
  if ('limit' in options && options.limit !== undefined) {
    if (!isPositiveInteger(options.limit)) {
      throw new ValidationError('options.limit must be a positive integer')
    }
  }

  // Validate skip
  if ('skip' in options && options.skip !== undefined) {
    if (!isNonNegativeInteger(options.skip)) {
      throw new ValidationError('options.skip must be a non-negative integer')
    }
  }

  // Validate sort
  if ('sort' in options && options.sort !== undefined) {
    if (!isObject(options.sort)) {
      throw new ValidationError('options.sort must be an object')
    }
    for (const [field, direction] of Object.entries(options.sort)) {
      if (direction !== 1 && direction !== -1) {
        throw new ValidationError(`options.sort["${field}"] must be 1 or -1`)
      }
    }
  }

  // Validate projection
  if ('projection' in options && options.projection !== undefined) {
    if (!isObject(options.projection)) {
      throw new ValidationError('options.projection must be an object')
    }
    for (const [field, include] of Object.entries(options.projection)) {
      if (include !== 0 && include !== 1) {
        throw new ValidationError(`options.projection["${field}"] must be 0 or 1`)
      }
    }
  }
}

/**
 * Build a properly typed FindOptions object from validated input
 *
 * @param options - Validated options object
 * @returns Properly typed FindOptions
 */
function buildFindOptions(options: Record<string, unknown>): FindOptions {
  const result: FindOptions = {}

  if ('limit' in options && options.limit !== undefined) {
    result.limit = options.limit as number
  }
  if ('skip' in options && options.skip !== undefined) {
    result.skip = options.skip as number
  }
  if ('sort' in options && options.sort !== undefined) {
    const sortObj = options.sort as Record<string, unknown>
    const typedSort: Record<string, 1 | -1> = {}
    for (const [field, direction] of Object.entries(sortObj)) {
      typedSort[field] = direction as 1 | -1
    }
    result.sort = typedSort
  }
  if ('projection' in options && options.projection !== undefined) {
    const projObj = options.projection as Record<string, unknown>
    const typedProjection: Record<string, 0 | 1> = {}
    for (const [field, include] of Object.entries(projObj)) {
      typedProjection[field] = include as 0 | 1
    }
    result.projection = typedProjection
  }

  return result
}

/**
 * Validate a SQL query request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SQLQueryRequest
 * @throws ValidationError if validation fails
 */
export function validateSQLQueryRequest(body: unknown): SQLQueryRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  // Validate query
  if (!('query' in body)) {
    throw new ValidationError('Missing required field: query')
  }
  if (!isNonEmptyString(body.query)) {
    throw new ValidationError('Field "query" must be a non-empty string')
  }

  // Construct and return properly typed object
  return {
    query: body.query,
  }
}

/**
 * Validate an acquire request body for share groups
 *
 * @param body - Unknown request body to validate
 * @returns Validated AcquireRequest
 * @throws ValidationError if validation fails
 */
export function validateAcquireRequest(body: unknown): AcquireRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  // Validate memberId
  if (!('memberId' in body)) {
    throw new ValidationError('Missing required field: memberId')
  }
  if (!isNonEmptyString(body.memberId)) {
    throw new ValidationError('Field "memberId" must be a non-empty string')
  }

  // Validate topic
  if (!('topic' in body)) {
    throw new ValidationError('Missing required field: topic')
  }
  if (!isNonEmptyString(body.topic)) {
    throw new ValidationError('Field "topic" must be a non-empty string')
  }

  // Validate partition
  if (!('partition' in body)) {
    throw new ValidationError('Missing required field: partition')
  }
  if (!isNonNegativeInteger(body.partition)) {
    throw new ValidationError('Field "partition" must be a non-negative integer')
  }

  // Validate maxMessages
  if (!('maxMessages' in body)) {
    throw new ValidationError('Missing required field: maxMessages')
  }
  if (!isPositiveInteger(body.maxMessages)) {
    throw new ValidationError('Field "maxMessages" must be a positive integer')
  }

  // Construct and return properly typed object
  return {
    memberId: body.memberId,
    topic: body.topic,
    partition: body.partition as number,
    maxMessages: body.maxMessages as number,
  }
}

/**
 * Validate an acknowledge (accept/release/reject) request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated AcknowledgeRequest
 * @throws ValidationError if validation fails
 */
export function validateAcknowledgeRequest(body: unknown): AcknowledgeRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  // Validate acquisitionId
  if (!('acquisitionId' in body)) {
    throw new ValidationError('Missing required field: acquisitionId')
  }
  if (!isNonEmptyString(body.acquisitionId)) {
    throw new ValidationError('Field "acquisitionId" must be a non-empty string')
  }

  // Validate memberId (optional)
  if ('memberId' in body && body.memberId !== undefined) {
    if (!isNonEmptyString(body.memberId)) {
      throw new ValidationError('Field "memberId" must be a non-empty string')
    }
  }

  // Validate error (optional, for reject)
  if ('error' in body && body.error !== undefined) {
    if (typeof body.error !== 'string') {
      throw new ValidationError('Field "error" must be a string')
    }
  }

  // Construct and return properly typed object
  const result: AcknowledgeRequest = {
    acquisitionId: body.acquisitionId,
  }
  if ('memberId' in body && body.memberId !== undefined) {
    result.memberId = body.memberId as string
  }
  if ('error' in body && body.error !== undefined) {
    result.error = body.error as string
  }
  return result
}

/**
 * Validate a join consumer group request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated JoinRequest
 * @throws ValidationError if validation fails
 */
export function validateJoinRequest(body: unknown): JoinRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  // Validate groupId
  if (!('groupId' in body)) {
    throw new ValidationError('Missing required field: groupId')
  }
  if (!isNonEmptyString(body.groupId)) {
    throw new ValidationError('Field "groupId" must be a non-empty string')
  }

  // Validate memberId
  if (!('memberId' in body)) {
    throw new ValidationError('Missing required field: memberId')
  }
  if (!isNonEmptyString(body.memberId)) {
    throw new ValidationError('Field "memberId" must be a non-empty string')
  }

  // Validate clientId (optional)
  if ('clientId' in body && body.clientId !== undefined) {
    if (typeof body.clientId !== 'string') {
      throw new ValidationError('Field "clientId" must be a string')
    }
  }

  // Validate topics (optional)
  let validatedTopics: string[] | undefined
  if ('topics' in body && body.topics !== undefined) {
    if (!Array.isArray(body.topics)) {
      throw new ValidationError('Field "topics" must be an array')
    }
    validatedTopics = []
    for (let i = 0; i < body.topics.length; i++) {
      if (!isNonEmptyString(body.topics[i])) {
        throw new ValidationError(`topics[${i}] must be a non-empty string`)
      }
      validatedTopics.push(body.topics[i] as string)
    }
  }

  // Construct and return properly typed object
  const result: JoinRequest = {
    groupId: body.groupId,
    memberId: body.memberId,
  }
  if ('clientId' in body && body.clientId !== undefined) {
    result.clientId = body.clientId as string
  }
  if (validatedTopics !== undefined) {
    result.topics = validatedTopics
  }
  return result
}

// ============================================================================
// Additional Request Types for Consumer Group DO Endpoints
// ============================================================================

/**
 * Leave consumer group request body
 */
export interface LeaveRequest {
  memberId: string
}

/**
 * Heartbeat request body
 */
export interface HeartbeatRequest {
  memberId: string
}

/**
 * Set partition count request body
 */
export interface SetPartitionCountRequest {
  topic: string
  partitionCount: number
}

/**
 * Release all messages for a member request body
 */
export interface ReleaseAllRequest {
  memberId: string
}

/**
 * Seed messages request body for share group testing
 */
export interface SeedMessagesRequest {
  topic: string
  messages: Array<{ _offset: string; _ts: string; _partition: number; _value: unknown }>
}

/**
 * Set timeout request body (used for acquisition timeout and heartbeat timeout)
 */
export interface SetTimeoutRequest {
  timeout: number
}

// ============================================================================
// Additional Request Validation Functions
// ============================================================================

/**
 * Validate a leave request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated LeaveRequest
 * @throws ValidationError if validation fails
 */
export function validateLeaveRequest(body: unknown): LeaveRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  if (!('memberId' in body)) {
    throw new ValidationError('Missing required field: memberId')
  }
  if (!isNonEmptyString(body.memberId)) {
    throw new ValidationError('Field "memberId" must be a non-empty string')
  }

  return { memberId: body.memberId }
}

/**
 * Validate a heartbeat request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated HeartbeatRequest
 * @throws ValidationError if validation fails
 */
export function validateHeartbeatRequest(body: unknown): HeartbeatRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  if (!('memberId' in body)) {
    throw new ValidationError('Missing required field: memberId')
  }
  if (!isNonEmptyString(body.memberId)) {
    throw new ValidationError('Field "memberId" must be a non-empty string')
  }

  return { memberId: body.memberId }
}

/**
 * Validate a set partition count request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SetPartitionCountRequest
 * @throws ValidationError if validation fails
 */
export function validateSetPartitionCountRequest(body: unknown): SetPartitionCountRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  if (!('topic' in body)) {
    throw new ValidationError('Missing required field: topic')
  }
  if (!isNonEmptyString(body.topic)) {
    throw new ValidationError('Field "topic" must be a non-empty string')
  }

  if (!('partitionCount' in body)) {
    throw new ValidationError('Missing required field: partitionCount')
  }
  if (!isPositiveInteger(body.partitionCount)) {
    throw new ValidationError('Field "partitionCount" must be a positive integer')
  }

  return {
    topic: body.topic,
    partitionCount: body.partitionCount,
  }
}

/**
 * Validate a release all request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated ReleaseAllRequest
 * @throws ValidationError if validation fails
 */
export function validateReleaseAllRequest(body: unknown): ReleaseAllRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  if (!('memberId' in body)) {
    throw new ValidationError('Missing required field: memberId')
  }
  if (!isNonEmptyString(body.memberId)) {
    throw new ValidationError('Field "memberId" must be a non-empty string')
  }

  return { memberId: body.memberId }
}

/**
 * Validate a seed messages request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SeedMessagesRequest
 * @throws ValidationError if validation fails
 */
export function validateSeedMessagesRequest(body: unknown): SeedMessagesRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  if (!('topic' in body)) {
    throw new ValidationError('Missing required field: topic')
  }
  if (!isNonEmptyString(body.topic)) {
    throw new ValidationError('Field "topic" must be a non-empty string')
  }

  if (!('messages' in body)) {
    throw new ValidationError('Missing required field: messages')
  }
  if (!Array.isArray(body.messages)) {
    throw new ValidationError('Field "messages" must be an array')
  }

  const validatedMessages: SeedMessagesRequest['messages'] = []
  for (let i = 0; i < body.messages.length; i++) {
    const msg = body.messages[i]
    if (!isObject(msg)) {
      throw new ValidationError(`messages[${i}] must be an object`)
    }

    if (!('_offset' in msg) || typeof msg._offset !== 'string') {
      throw new ValidationError(`messages[${i}]._offset must be a string`)
    }
    if (!('_ts' in msg) || typeof msg._ts !== 'string') {
      throw new ValidationError(`messages[${i}]._ts must be a string`)
    }
    if (!('_partition' in msg) || typeof msg._partition !== 'number') {
      throw new ValidationError(`messages[${i}]._partition must be a number`)
    }
    if (!('_value' in msg)) {
      throw new ValidationError(`messages[${i}] missing "_value" field`)
    }

    validatedMessages.push({
      _offset: msg._offset,
      _ts: msg._ts,
      _partition: msg._partition,
      _value: msg._value,
    })
  }

  return {
    topic: body.topic,
    messages: validatedMessages,
  }
}

/**
 * Validate a set timeout request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SetTimeoutRequest
 * @throws ValidationError if validation fails
 */
export function validateSetTimeoutRequest(body: unknown): SetTimeoutRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  if (!('timeout' in body)) {
    throw new ValidationError('Missing required field: timeout')
  }
  if (!isPositiveInteger(body.timeout)) {
    throw new ValidationError('Field "timeout" must be a positive integer')
  }

  return { timeout: body.timeout }
}

/**
 * Claim partitions request body
 */
export interface ClaimPartitionsRequest {
  memberId: string
  generation: number
  topic: string
  partitions: number[]
}

/**
 * Sync assignments request body
 */
export interface SyncAssignmentsRequest {
  memberId: string
  generation: number
}

/**
 * Validate a claim partitions request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated ClaimPartitionsRequest
 * @throws ValidationError if validation fails
 */
export function validateClaimPartitionsRequest(body: unknown): ClaimPartitionsRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  if (!('memberId' in body)) {
    throw new ValidationError('Missing required field: memberId')
  }
  if (!isNonEmptyString(body.memberId)) {
    throw new ValidationError('Field "memberId" must be a non-empty string')
  }

  if (!('generation' in body)) {
    throw new ValidationError('Missing required field: generation')
  }
  if (!isNonNegativeInteger(body.generation)) {
    throw new ValidationError('Field "generation" must be a non-negative integer')
  }

  if (!('topic' in body)) {
    throw new ValidationError('Missing required field: topic')
  }
  if (!isNonEmptyString(body.topic)) {
    throw new ValidationError('Field "topic" must be a non-empty string')
  }

  if (!('partitions' in body)) {
    throw new ValidationError('Missing required field: partitions')
  }
  if (!Array.isArray(body.partitions)) {
    throw new ValidationError('Field "partitions" must be an array')
  }

  const validatedPartitions: number[] = []
  for (let i = 0; i < body.partitions.length; i++) {
    if (!isNonNegativeInteger(body.partitions[i])) {
      throw new ValidationError(`partitions[${i}] must be a non-negative integer`)
    }
    validatedPartitions.push(body.partitions[i] as number)
  }

  return {
    memberId: body.memberId,
    generation: body.generation,
    topic: body.topic,
    partitions: validatedPartitions,
  }
}

/**
 * Validate a sync assignments request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SyncAssignmentsRequest
 * @throws ValidationError if validation fails
 */
export function validateSyncAssignmentsRequest(body: unknown): SyncAssignmentsRequest {
  if (!isObject(body)) {
    throw new ValidationError('Request body must be an object')
  }

  if (!('memberId' in body)) {
    throw new ValidationError('Missing required field: memberId')
  }
  if (!isNonEmptyString(body.memberId)) {
    throw new ValidationError('Field "memberId" must be a non-empty string')
  }

  if (!('generation' in body)) {
    throw new ValidationError('Missing required field: generation')
  }
  if (!isNonNegativeInteger(body.generation)) {
    throw new ValidationError('Field "generation" must be a non-negative integer')
  }

  return {
    memberId: body.memberId,
    generation: body.generation,
  }
}

// ============================================================================
// Response Types
// ============================================================================

/**
 * Error response from consumer group operations
 */
export interface ErrorResponse {
  error: string
}

/**
 * Join group response
 */
export interface JoinResponse {
  generation: number
  memberId: string
  leaderId: string
  members: string[]
}

/**
 * Assignments response
 */
export interface AssignmentsResponse {
  assignments: Record<string, number[]>
}

/**
 * Offsets response: topic -> partition -> offset (as string)
 */
export type OffsetsResponse = Record<string, Record<number, string>>

/**
 * Partition metadata response
 */
export interface PartitionMetadataResponse {
  highWatermark: number
}

/**
 * Heartbeat response
 */
export interface HeartbeatResponse {
  generation: number
}

/**
 * Raw message from partition read response (before BigInt conversion)
 */
export interface RawPartitionMessage {
  _offset: string | number | bigint
  _ts: string | number | bigint
  _partition: number
  _key?: string | number | Uint8Array
  _value: unknown
  _headers?: Record<string, string>
}

/**
 * Partition read response
 */
export interface PartitionReadResponse {
  messages: RawPartitionMessage[]
}

/**
 * Raw acquired message from share group (before BigInt conversion)
 */
export interface RawAcquiredMessage {
  _offset: string | number | bigint
  _ts: string | number | bigint
  _partition: number
  _key?: string | number | Uint8Array
  _value: unknown
  _headers?: Record<string, string>
  _acquisitionId: string
  _acquiredAt: number
}

/**
 * Share group acquire response
 */
export interface AcquireGroupResponse {
  messages: RawAcquiredMessage[]
}

// ============================================================================
// Response Validation Functions
// ============================================================================

/**
 * Validate an error response
 *
 * @param body - Unknown response body to validate
 * @returns Validated ErrorResponse
 * @throws ValidationError if validation fails
 */
export function validateErrorResponse(body: unknown): ErrorResponse {
  if (!isObject(body)) {
    throw new ValidationError('Error response must be an object')
  }

  if (!('error' in body)) {
    throw new ValidationError('Error response missing "error" field')
  }

  if (typeof body.error !== 'string') {
    throw new ValidationError('Error response "error" field must be a string')
  }

  return { error: body.error }
}

/**
 * Validate a join group response
 *
 * @param body - Unknown response body to validate
 * @returns Validated JoinResponse
 * @throws ValidationError if validation fails
 */
export function validateJoinResponse(body: unknown): JoinResponse {
  if (!isObject(body)) {
    throw new ValidationError('Join response must be an object')
  }

  if (!('generation' in body) || typeof body.generation !== 'number') {
    throw new ValidationError('Join response missing or invalid "generation" field')
  }

  if (!('memberId' in body) || typeof body.memberId !== 'string') {
    throw new ValidationError('Join response missing or invalid "memberId" field')
  }

  if (!('leaderId' in body) || typeof body.leaderId !== 'string') {
    throw new ValidationError('Join response missing or invalid "leaderId" field')
  }

  if (!('members' in body) || !Array.isArray(body.members)) {
    throw new ValidationError('Join response missing or invalid "members" field')
  }

  const validatedMembers: string[] = []
  for (let i = 0; i < body.members.length; i++) {
    if (typeof body.members[i] !== 'string') {
      throw new ValidationError(`Join response members[${i}] must be a string`)
    }
    validatedMembers.push(body.members[i] as string)
  }

  return {
    generation: body.generation,
    memberId: body.memberId,
    leaderId: body.leaderId,
    members: validatedMembers,
  }
}

/**
 * Validate an assignments response
 *
 * @param body - Unknown response body to validate
 * @returns Validated AssignmentsResponse
 * @throws ValidationError if validation fails
 */
export function validateAssignmentsResponse(body: unknown): AssignmentsResponse {
  if (!isObject(body)) {
    throw new ValidationError('Assignments response must be an object')
  }

  if (!('assignments' in body) || !isObject(body.assignments)) {
    throw new ValidationError('Assignments response missing or invalid "assignments" field')
  }

  const assignments: Record<string, number[]> = {}

  for (const [topic, partitions] of Object.entries(body.assignments)) {
    if (!Array.isArray(partitions)) {
      throw new ValidationError(`Assignments response assignments["${topic}"] must be an array`)
    }

    const validatedPartitions: number[] = []
    for (let i = 0; i < partitions.length; i++) {
      if (typeof partitions[i] !== 'number' || !Number.isInteger(partitions[i])) {
        throw new ValidationError(
          `Assignments response assignments["${topic}"][${i}] must be an integer`
        )
      }
      validatedPartitions.push(partitions[i] as number)
    }

    assignments[topic] = validatedPartitions
  }

  return { assignments }
}

/**
 * Validate an offsets response
 *
 * @param body - Unknown response body to validate
 * @returns Validated OffsetsResponse
 * @throws ValidationError if validation fails
 */
export function validateOffsetsResponse(body: unknown): OffsetsResponse {
  if (!isObject(body)) {
    throw new ValidationError('Offsets response must be an object')
  }

  const result: OffsetsResponse = {}

  for (const [topic, partitions] of Object.entries(body)) {
    if (!isObject(partitions)) {
      throw new ValidationError(`Offsets response["${topic}"] must be an object`)
    }

    result[topic] = {}

    for (const [partitionStr, offset] of Object.entries(partitions)) {
      const partition = parseInt(partitionStr, 10)
      if (isNaN(partition)) {
        throw new ValidationError(
          `Offsets response["${topic}"]["${partitionStr}"] has invalid partition key`
        )
      }

      if (typeof offset !== 'string' && typeof offset !== 'number') {
        throw new ValidationError(
          `Offsets response["${topic}"][${partition}] must be a string or number`
        )
      }

      result[topic][partition] = String(offset)
    }
  }

  return result
}

/**
 * Validate a partition metadata response
 *
 * @param body - Unknown response body to validate
 * @returns Validated PartitionMetadataResponse
 * @throws ValidationError if validation fails
 */
export function validatePartitionMetadataResponse(body: unknown): PartitionMetadataResponse {
  if (!isObject(body)) {
    throw new ValidationError('Partition metadata response must be an object')
  }

  if (!('highWatermark' in body) || typeof body.highWatermark !== 'number') {
    throw new ValidationError('Partition metadata response missing or invalid "highWatermark" field')
  }

  return { highWatermark: body.highWatermark }
}

/**
 * Validate a heartbeat response
 *
 * @param body - Unknown response body to validate
 * @returns Validated HeartbeatResponse
 * @throws ValidationError if validation fails
 */
export function validateHeartbeatResponse(body: unknown): HeartbeatResponse {
  if (!isObject(body)) {
    throw new ValidationError('Heartbeat response must be an object')
  }

  if (!('generation' in body) || typeof body.generation !== 'number') {
    throw new ValidationError('Heartbeat response missing or invalid "generation" field')
  }

  return { generation: body.generation }
}

/**
 * Validate a single raw message from partition read
 */
function validateRawMessage(msg: unknown, index: number): RawPartitionMessage {
  if (!isObject(msg)) {
    throw new ValidationError(`messages[${index}] must be an object`)
  }

  // Validate _offset
  if (!('_offset' in msg)) {
    throw new ValidationError(`messages[${index}] missing "_offset" field`)
  }
  const offsetType = typeof msg._offset
  if (offsetType !== 'string' && offsetType !== 'number' && offsetType !== 'bigint') {
    throw new ValidationError(`messages[${index}]._offset must be a string, number, or bigint`)
  }

  // Validate _ts
  if (!('_ts' in msg)) {
    throw new ValidationError(`messages[${index}] missing "_ts" field`)
  }
  const tsType = typeof msg._ts
  if (tsType !== 'string' && tsType !== 'number' && tsType !== 'bigint') {
    throw new ValidationError(`messages[${index}]._ts must be a string, number, or bigint`)
  }

  // Validate _partition
  if (!('_partition' in msg)) {
    throw new ValidationError(`messages[${index}] missing "_partition" field`)
  }
  if (typeof msg._partition !== 'number') {
    throw new ValidationError(`messages[${index}]._partition must be a number`)
  }

  // Validate _value exists
  if (!('_value' in msg)) {
    throw new ValidationError(`messages[${index}] missing "_value" field`)
  }

  // Build validated message
  const result: RawPartitionMessage = {
    _offset: msg._offset as string | number | bigint,
    _ts: msg._ts as string | number | bigint,
    _partition: msg._partition,
    _value: msg._value,
  }

  // Optional _key
  if ('_key' in msg && msg._key !== undefined) {
    result._key = msg._key as string | number | Uint8Array
  }

  // Optional _headers
  if ('_headers' in msg && msg._headers !== undefined) {
    if (!isObject(msg._headers)) {
      throw new ValidationError(`messages[${index}]._headers must be an object`)
    }
    result._headers = msg._headers as Record<string, string>
  }

  return result
}

/**
 * Validate a partition read response
 *
 * @param body - Unknown response body to validate
 * @returns Validated PartitionReadResponse
 * @throws ValidationError if validation fails
 */
export function validatePartitionReadResponse(body: unknown): PartitionReadResponse {
  if (!isObject(body)) {
    throw new ValidationError('Partition read response must be an object')
  }

  if (!('messages' in body)) {
    throw new ValidationError('Partition read response missing "messages" field')
  }

  if (!Array.isArray(body.messages)) {
    throw new ValidationError('Partition read response "messages" must be an array')
  }

  const messages: RawPartitionMessage[] = []
  for (let i = 0; i < body.messages.length; i++) {
    messages.push(validateRawMessage(body.messages[i], i))
  }

  return { messages }
}

/**
 * Validate a single raw acquired message from share group
 */
function validateRawAcquiredMessage(msg: unknown, index: number): RawAcquiredMessage {
  // First validate base message fields
  const baseMsg = validateRawMessage(msg, index)

  if (!isObject(msg)) {
    throw new ValidationError(`messages[${index}] must be an object`)
  }

  // Validate _acquisitionId
  if (!('_acquisitionId' in msg)) {
    throw new ValidationError(`messages[${index}] missing "_acquisitionId" field`)
  }
  if (typeof msg._acquisitionId !== 'string') {
    throw new ValidationError(`messages[${index}]._acquisitionId must be a string`)
  }

  // Validate _acquiredAt
  if (!('_acquiredAt' in msg)) {
    throw new ValidationError(`messages[${index}] missing "_acquiredAt" field`)
  }
  if (typeof msg._acquiredAt !== 'number') {
    throw new ValidationError(`messages[${index}]._acquiredAt must be a number`)
  }

  return {
    ...baseMsg,
    _acquisitionId: msg._acquisitionId,
    _acquiredAt: msg._acquiredAt,
  }
}

/**
 * Validate a share group acquire response
 *
 * @param body - Unknown response body to validate
 * @returns Validated AcquireGroupResponse
 * @throws ValidationError if validation fails
 */
export function validateAcquireGroupResponse(body: unknown): AcquireGroupResponse {
  if (!isObject(body)) {
    throw new ValidationError('Acquire response must be an object')
  }

  if (!('messages' in body)) {
    throw new ValidationError('Acquire response missing "messages" field')
  }

  if (!Array.isArray(body.messages)) {
    throw new ValidationError('Acquire response "messages" must be an array')
  }

  const messages: RawAcquiredMessage[] = []
  for (let i = 0; i < body.messages.length; i++) {
    messages.push(validateRawAcquiredMessage(body.messages[i], i))
  }

  return { messages }
}
