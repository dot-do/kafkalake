/**
 * Consumer Group Error Types
 *
 * Typed errors for consumer group operations that provide
 * clear error codes for client handling.
 *
 * @module consumer/errors
 */
import { ConsumerError } from '../errors.js';
/**
 * Error codes for consumer group operations
 */
export declare const ConsumerGroupErrorCode: {
    /** Member not found in the group */
    readonly MEMBER_NOT_FOUND: "MEMBER_NOT_FOUND";
    /** Group not found or not initialized */
    readonly GROUP_NOT_FOUND: "GROUP_NOT_FOUND";
    /** Message acquisition not found */
    readonly ACQUISITION_NOT_FOUND: "ACQUISITION_NOT_FOUND";
    /** Message not acquired by this client */
    readonly NOT_ACQUIRED_BY_CLIENT: "NOT_ACQUIRED_BY_CLIENT";
    /** Invalid member ID format */
    readonly INVALID_MEMBER_ID: "INVALID_MEMBER_ID";
    /** Invalid topic name */
    readonly INVALID_TOPIC: "INVALID_TOPIC";
    /** Invalid partition number */
    readonly INVALID_PARTITION: "INVALID_PARTITION";
    /** Generation mismatch (stale client) */
    readonly GENERATION_MISMATCH: "GENERATION_MISMATCH";
    /** Rebalance in progress */
    readonly REBALANCE_IN_PROGRESS: "REBALANCE_IN_PROGRESS";
};
export type ConsumerGroupErrorCodeType = typeof ConsumerGroupErrorCode[keyof typeof ConsumerGroupErrorCode];
/**
 * Base error for consumer group operations
 */
export declare class ConsumerGroupError extends ConsumerError {
    /** Error code for programmatic handling */
    readonly code: ConsumerGroupErrorCodeType;
    constructor(message: string, code: ConsumerGroupErrorCodeType);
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
export declare class MemberNotFoundError extends ConsumerGroupError {
    /** The member ID that was not found */
    readonly memberId: string;
    constructor(memberId: string);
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
export declare class GroupNotFoundError extends ConsumerGroupError {
    /** The group ID that was not found */
    readonly groupId: string;
    constructor(groupId: string);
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
export declare class AcquisitionNotFoundError extends ConsumerGroupError {
    /** The acquisition ID that was not found */
    readonly acquisitionId: string;
    constructor(acquisitionId: string);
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
export declare class NotAcquiredByClientError extends ConsumerGroupError {
    /** The acquisition ID */
    readonly acquisitionId: string;
    /** The member ID that attempted the operation */
    readonly memberId: string;
    constructor(acquisitionId: string, memberId: string);
}
/**
 * Error thrown when the client's generation doesn't match the group's
 *
 * Indicates the client has a stale view of the group and should rejoin.
 */
export declare class GenerationMismatchError extends ConsumerGroupError {
    /** Client's generation */
    readonly clientGeneration: number;
    /** Server's current generation */
    readonly serverGeneration: number;
    constructor(clientGeneration: number, serverGeneration: number);
}
/**
 * Error thrown when a rebalance is already in progress
 *
 * Clients should wait and retry when they receive this error.
 */
export declare class RebalanceInProgressError extends ConsumerGroupError {
    constructor();
}
/**
 * Check if an error is a consumer group error with a specific code
 *
 * @param error - Error to check
 * @param code - Error code to match
 * @returns true if error matches the code
 */
export declare function isConsumerGroupError(error: unknown, code?: ConsumerGroupErrorCodeType): error is ConsumerGroupError;
/**
 * Create an appropriate error from an error message
 *
 * Maps common error messages to typed errors.
 *
 * @param message - Error message
 * @returns Typed error if recognized, generic ConsumerGroupError otherwise
 */
export declare function createConsumerGroupError(message: string): ConsumerGroupError;
//# sourceMappingURL=errors.d.ts.map