/**
 * Consumer Group Error Types
 *
 * Typed errors for consumer group operations that provide
 * clear error codes for client handling.
 *
 * @module consumer/errors
 */

import { ConsumerError } from '../errors.js'

/**
 * Error codes for consumer group operations
 */
export const ConsumerGroupErrorCode = {
  /** Member not found in the group */
  MEMBER_NOT_FOUND: 'MEMBER_NOT_FOUND',
  /** Group not found or not initialized */
  GROUP_NOT_FOUND: 'GROUP_NOT_FOUND',
  /** Message acquisition not found */
  ACQUISITION_NOT_FOUND: 'ACQUISITION_NOT_FOUND',
  /** Message not acquired by this client */
  NOT_ACQUIRED_BY_CLIENT: 'NOT_ACQUIRED_BY_CLIENT',
  /** Invalid member ID format */
  INVALID_MEMBER_ID: 'INVALID_MEMBER_ID',
  /** Invalid topic name */
  INVALID_TOPIC: 'INVALID_TOPIC',
  /** Invalid partition number */
  INVALID_PARTITION: 'INVALID_PARTITION',
  /** Generation mismatch (stale client) */
  GENERATION_MISMATCH: 'GENERATION_MISMATCH',
  /** Rebalance in progress */
  REBALANCE_IN_PROGRESS: 'REBALANCE_IN_PROGRESS',
} as const

export type ConsumerGroupErrorCodeType = typeof ConsumerGroupErrorCode[keyof typeof ConsumerGroupErrorCode]

/**
 * Base error for consumer group operations
 */
export class ConsumerGroupError extends ConsumerError {
  /** Error code for programmatic handling */
  readonly code: ConsumerGroupErrorCodeType

  constructor(message: string, code: ConsumerGroupErrorCodeType) {
    super(message)
    this.name = 'ConsumerGroupError'
    this.code = code
  }
}

/**
 * Error thrown when a member is not found in the group
 *
 * @example
 * ```typescript
 * throw new MemberNotFoundError('member-123')
 * // Error: Member not found in group: member-123
 * // code: 'MEMBER_NOT_FOUND'
 * ```
 */
export class MemberNotFoundError extends ConsumerGroupError {
  /** The member ID that was not found */
  readonly memberId: string

  constructor(memberId: string) {
    super(`Member not found in group: ${memberId}`, ConsumerGroupErrorCode.MEMBER_NOT_FOUND)
    this.name = 'MemberNotFoundError'
    this.memberId = memberId
  }
}

/**
 * Error thrown when a group is not found or not initialized
 *
 * @example
 * ```typescript
 * throw new GroupNotFoundError('my-group')
 * // Error: Consumer group not found: my-group
 * // code: 'GROUP_NOT_FOUND'
 * ```
 */
export class GroupNotFoundError extends ConsumerGroupError {
  /** The group ID that was not found */
  readonly groupId: string

  constructor(groupId: string) {
    super(`Consumer group not found: ${groupId}`, ConsumerGroupErrorCode.GROUP_NOT_FOUND)
    this.name = 'GroupNotFoundError'
    this.groupId = groupId
  }
}

/**
 * Error thrown when a message acquisition is not found
 *
 * @example
 * ```typescript
 * throw new AcquisitionNotFoundError('acq-123')
 * // Error: Acquisition not found: acq-123
 * // code: 'ACQUISITION_NOT_FOUND'
 * ```
 */
export class AcquisitionNotFoundError extends ConsumerGroupError {
  /** The acquisition ID that was not found */
  readonly acquisitionId: string

  constructor(acquisitionId: string) {
    super(`Acquisition not found: ${acquisitionId}`, ConsumerGroupErrorCode.ACQUISITION_NOT_FOUND)
    this.name = 'AcquisitionNotFoundError'
    this.acquisitionId = acquisitionId
  }
}

/**
 * Error thrown when a message is not acquired by the requesting client
 *
 * @example
 * ```typescript
 * throw new NotAcquiredByClientError('acq-123', 'member-456')
 * // Error: Message acq-123 not acquired by client member-456
 * // code: 'NOT_ACQUIRED_BY_CLIENT'
 * ```
 */
export class NotAcquiredByClientError extends ConsumerGroupError {
  /** The acquisition ID */
  readonly acquisitionId: string
  /** The member ID that attempted the operation */
  readonly memberId: string

  constructor(acquisitionId: string, memberId: string) {
    super(
      `Message ${acquisitionId} not acquired by client ${memberId}`,
      ConsumerGroupErrorCode.NOT_ACQUIRED_BY_CLIENT
    )
    this.name = 'NotAcquiredByClientError'
    this.acquisitionId = acquisitionId
    this.memberId = memberId
  }
}

/**
 * Error thrown when the client's generation doesn't match the group's
 *
 * Indicates the client has a stale view of the group and should rejoin.
 */
export class GenerationMismatchError extends ConsumerGroupError {
  /** Client's generation */
  readonly clientGeneration: number
  /** Server's current generation */
  readonly serverGeneration: number

  constructor(clientGeneration: number, serverGeneration: number) {
    super(
      `Generation mismatch: client=${clientGeneration}, server=${serverGeneration}`,
      ConsumerGroupErrorCode.GENERATION_MISMATCH
    )
    this.name = 'GenerationMismatchError'
    this.clientGeneration = clientGeneration
    this.serverGeneration = serverGeneration
  }
}

/**
 * Error thrown when a rebalance is already in progress
 *
 * Clients should wait and retry when they receive this error.
 */
export class RebalanceInProgressError extends ConsumerGroupError {
  constructor() {
    super(
      'Rebalance in progress, please retry',
      ConsumerGroupErrorCode.REBALANCE_IN_PROGRESS
    )
    this.name = 'RebalanceInProgressError'
  }
}

/**
 * Check if an error is a consumer group error with a specific code
 *
 * @param error - Error to check
 * @param code - Error code to match
 * @returns true if error matches the code
 */
export function isConsumerGroupError(
  error: unknown,
  code?: ConsumerGroupErrorCodeType
): error is ConsumerGroupError {
  if (!(error instanceof ConsumerGroupError)) {
    return false
  }
  if (code !== undefined) {
    return error.code === code
  }
  return true
}

/**
 * Create an appropriate error from an error message
 *
 * Maps common error messages to typed errors.
 *
 * @param message - Error message
 * @returns Typed error if recognized, generic ConsumerGroupError otherwise
 */
export function createConsumerGroupError(message: string): ConsumerGroupError {
  if (message.includes('Member not found')) {
    const match = message.match(/Member not found.*?:\s*(.+)$/)
    const memberId = match?.[1] ?? 'unknown'
    return new MemberNotFoundError(memberId)
  }

  if (message.includes('Acquisition not found')) {
    const match = message.match(/Acquisition not found.*?:\s*(.+)$/)
    const acquisitionId = match?.[1] ?? 'unknown'
    return new AcquisitionNotFoundError(acquisitionId)
  }

  if (message.includes('not acquired by')) {
    return new ConsumerGroupError(message, ConsumerGroupErrorCode.NOT_ACQUIRED_BY_CLIENT)
  }

  // Default to a generic error with MEMBER_NOT_FOUND as fallback code
  return new ConsumerGroupError(message, ConsumerGroupErrorCode.MEMBER_NOT_FOUND)
}
