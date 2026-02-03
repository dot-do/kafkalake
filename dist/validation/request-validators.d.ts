/**
 * Runtime validation for API request bodies.
 *
 * Provides lightweight validation functions for critical endpoints without
 * external dependencies like Zod to keep bundle size minimal.
 */
import { ValidationError } from '../errors.js';
import type { QueryFilter, FindOptions } from '../types.js';
export { ValidationError };
/**
 * Individual message in a produce request
 */
export interface ProduceMessageInput {
    key?: string | number | Uint8Array;
    value: unknown;
    headers?: Record<string, string>;
}
/**
 * Produce request body
 */
export interface ProduceRequest {
    topic: string;
    partition: number;
    messages: ProduceMessageInput[];
}
/**
 * Consume request body (for POST-based consume)
 */
export interface ConsumeRequest {
    topic: string;
    partition?: number;
    startOffset?: string | number | bigint;
    maxMessages?: number;
    groupId?: string;
}
/**
 * Commit request body for consumer groups
 */
export interface CommitRequest {
    memberId: string;
    offsets: Record<string, Record<number, string | number | bigint>>;
}
/**
 * Query/find request body
 */
export interface QueryRequest {
    filter?: QueryFilter;
    options?: FindOptions;
}
/**
 * SQL query request body
 */
export interface SQLQueryRequest {
    query: string;
}
/**
 * Acquire request body for share groups
 */
export interface AcquireRequest {
    memberId: string;
    topic: string;
    partition: number;
    maxMessages: number;
}
/**
 * Accept/Release/Reject request body for share groups
 */
export interface AcknowledgeRequest {
    acquisitionId: string;
    memberId?: string;
    error?: string;
}
/**
 * Join consumer group request body
 */
export interface JoinRequest {
    groupId: string;
    memberId: string;
    clientId?: string;
    topics?: string[];
}
/**
 * Validate a produce request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated ProduceRequest
 * @throws ValidationError if validation fails
 */
export declare function validateProduceRequest(body: unknown): ProduceRequest;
/**
 * Validate a consume request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated ConsumeRequest
 * @throws ValidationError if validation fails
 */
export declare function validateConsumeRequest(body: unknown): ConsumeRequest;
/**
 * Validate a commit request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated CommitRequest
 * @throws ValidationError if validation fails
 */
export declare function validateCommitRequest(body: unknown): CommitRequest;
/**
 * Validate a query/find request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated QueryRequest
 * @throws ValidationError if validation fails
 */
export declare function validateQueryRequest(body: unknown): QueryRequest;
/**
 * Validate a SQL query request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SQLQueryRequest
 * @throws ValidationError if validation fails
 */
export declare function validateSQLQueryRequest(body: unknown): SQLQueryRequest;
/**
 * Validate an acquire request body for share groups
 *
 * @param body - Unknown request body to validate
 * @returns Validated AcquireRequest
 * @throws ValidationError if validation fails
 */
export declare function validateAcquireRequest(body: unknown): AcquireRequest;
/**
 * Validate an acknowledge (accept/release/reject) request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated AcknowledgeRequest
 * @throws ValidationError if validation fails
 */
export declare function validateAcknowledgeRequest(body: unknown): AcknowledgeRequest;
/**
 * Validate a join consumer group request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated JoinRequest
 * @throws ValidationError if validation fails
 */
export declare function validateJoinRequest(body: unknown): JoinRequest;
/**
 * Leave consumer group request body
 */
export interface LeaveRequest {
    memberId: string;
}
/**
 * Heartbeat request body
 */
export interface HeartbeatRequest {
    memberId: string;
}
/**
 * Set partition count request body
 */
export interface SetPartitionCountRequest {
    topic: string;
    partitionCount: number;
}
/**
 * Release all messages for a member request body
 */
export interface ReleaseAllRequest {
    memberId: string;
}
/**
 * Seed messages request body for share group testing
 */
export interface SeedMessagesRequest {
    topic: string;
    messages: Array<{
        _offset: string;
        _ts: string;
        _partition: number;
        _value: unknown;
    }>;
}
/**
 * Set timeout request body (used for acquisition timeout and heartbeat timeout)
 */
export interface SetTimeoutRequest {
    timeout: number;
}
/**
 * Validate a leave request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated LeaveRequest
 * @throws ValidationError if validation fails
 */
export declare function validateLeaveRequest(body: unknown): LeaveRequest;
/**
 * Validate a heartbeat request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated HeartbeatRequest
 * @throws ValidationError if validation fails
 */
export declare function validateHeartbeatRequest(body: unknown): HeartbeatRequest;
/**
 * Validate a set partition count request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SetPartitionCountRequest
 * @throws ValidationError if validation fails
 */
export declare function validateSetPartitionCountRequest(body: unknown): SetPartitionCountRequest;
/**
 * Validate a release all request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated ReleaseAllRequest
 * @throws ValidationError if validation fails
 */
export declare function validateReleaseAllRequest(body: unknown): ReleaseAllRequest;
/**
 * Validate a seed messages request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SeedMessagesRequest
 * @throws ValidationError if validation fails
 */
export declare function validateSeedMessagesRequest(body: unknown): SeedMessagesRequest;
/**
 * Validate a set timeout request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SetTimeoutRequest
 * @throws ValidationError if validation fails
 */
export declare function validateSetTimeoutRequest(body: unknown): SetTimeoutRequest;
/**
 * Claim partitions request body
 */
export interface ClaimPartitionsRequest {
    memberId: string;
    generation: number;
    topic: string;
    partitions: number[];
}
/**
 * Sync assignments request body
 */
export interface SyncAssignmentsRequest {
    memberId: string;
    generation: number;
}
/**
 * Validate a claim partitions request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated ClaimPartitionsRequest
 * @throws ValidationError if validation fails
 */
export declare function validateClaimPartitionsRequest(body: unknown): ClaimPartitionsRequest;
/**
 * Validate a sync assignments request body
 *
 * @param body - Unknown request body to validate
 * @returns Validated SyncAssignmentsRequest
 * @throws ValidationError if validation fails
 */
export declare function validateSyncAssignmentsRequest(body: unknown): SyncAssignmentsRequest;
/**
 * Error response from consumer group operations
 */
export interface ErrorResponse {
    error: string;
}
/**
 * Join group response
 */
export interface JoinResponse {
    generation: number;
    memberId: string;
    leaderId: string;
    members: string[];
}
/**
 * Assignments response
 */
export interface AssignmentsResponse {
    assignments: Record<string, number[]>;
}
/**
 * Offsets response: topic -> partition -> offset (as string)
 */
export type OffsetsResponse = Record<string, Record<number, string>>;
/**
 * Partition metadata response
 */
export interface PartitionMetadataResponse {
    highWatermark: number;
}
/**
 * Heartbeat response
 */
export interface HeartbeatResponse {
    generation: number;
}
/**
 * Raw message from partition read response (before BigInt conversion)
 */
export interface RawPartitionMessage {
    _offset: string | number | bigint;
    _ts: string | number | bigint;
    _partition: number;
    _key?: string | number | Uint8Array;
    _value: unknown;
    _headers?: Record<string, string>;
}
/**
 * Partition read response
 */
export interface PartitionReadResponse {
    messages: RawPartitionMessage[];
}
/**
 * Raw acquired message from share group (before BigInt conversion)
 */
export interface RawAcquiredMessage {
    _offset: string | number | bigint;
    _ts: string | number | bigint;
    _partition: number;
    _key?: string | number | Uint8Array;
    _value: unknown;
    _headers?: Record<string, string>;
    _acquisitionId: string;
    _acquiredAt: number;
}
/**
 * Share group acquire response
 */
export interface AcquireGroupResponse {
    messages: RawAcquiredMessage[];
}
/**
 * Validate an error response
 *
 * @param body - Unknown response body to validate
 * @returns Validated ErrorResponse
 * @throws ValidationError if validation fails
 */
export declare function validateErrorResponse(body: unknown): ErrorResponse;
/**
 * Validate a join group response
 *
 * @param body - Unknown response body to validate
 * @returns Validated JoinResponse
 * @throws ValidationError if validation fails
 */
export declare function validateJoinResponse(body: unknown): JoinResponse;
/**
 * Validate an assignments response
 *
 * @param body - Unknown response body to validate
 * @returns Validated AssignmentsResponse
 * @throws ValidationError if validation fails
 */
export declare function validateAssignmentsResponse(body: unknown): AssignmentsResponse;
/**
 * Validate an offsets response
 *
 * @param body - Unknown response body to validate
 * @returns Validated OffsetsResponse
 * @throws ValidationError if validation fails
 */
export declare function validateOffsetsResponse(body: unknown): OffsetsResponse;
/**
 * Validate a partition metadata response
 *
 * @param body - Unknown response body to validate
 * @returns Validated PartitionMetadataResponse
 * @throws ValidationError if validation fails
 */
export declare function validatePartitionMetadataResponse(body: unknown): PartitionMetadataResponse;
/**
 * Validate a heartbeat response
 *
 * @param body - Unknown response body to validate
 * @returns Validated HeartbeatResponse
 * @throws ValidationError if validation fails
 */
export declare function validateHeartbeatResponse(body: unknown): HeartbeatResponse;
/**
 * Validate a partition read response
 *
 * @param body - Unknown response body to validate
 * @returns Validated PartitionReadResponse
 * @throws ValidationError if validation fails
 */
export declare function validatePartitionReadResponse(body: unknown): PartitionReadResponse;
/**
 * Validate a share group acquire response
 *
 * @param body - Unknown response body to validate
 * @returns Validated AcquireGroupResponse
 * @throws ValidationError if validation fails
 */
export declare function validateAcquireGroupResponse(body: unknown): AcquireGroupResponse;
//# sourceMappingURL=request-validators.d.ts.map