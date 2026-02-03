/**
 * Consumer Groups for KafkaLake
 *
 * This module provides consumer group coordination for distributed message consumption.
 *
 * Features:
 * - **Consumer Group Coordination**: Join/leave semantics with automatic rebalancing
 * - **Offset Tracking**: Per topic-partition offset tracking for consumer groups
 * - **Partition Assignment**: Cooperative sticky assignment strategy for minimal churn
 * - **Share Groups**: KIP-932 style per-message acknowledgment for queue-like consumption
 * - **Heartbeat & Timeouts**: Member liveness tracking with configurable timeouts
 *
 * @module consumer
 *
 * @example Consumer group usage
 * ```typescript
 * const consumer = new Consumer({
 *   groupId: 'my-service',
 *   topics: ['events'],
 *   fromBeginning: true
 * }, env)
 *
 * await consumer.subscribe({ topics: ['events'] })
 * await consumer.run({
 *   eachMessage: async ({ topic, partition, message }) => {
 *     console.log(`Received: ${message._value}`)
 *   }
 * })
 * ```
 *
 * @example Share group usage
 * ```typescript
 * const shareGroup = new ShareGroup({
 *   groupId: 'worker-pool',
 *   topics: ['tasks'],
 *   acquisitionTimeout: 30000
 * }, env)
 *
 * const messages = await shareGroup.acquire({ maxMessages: 10 })
 * for (const msg of messages) {
 *   try {
 *     await process(msg._value)
 *     await shareGroup.accept(msg._acquisitionId)
 *   } catch (err) {
 *     await shareGroup.release(msg._acquisitionId)
 *   }
 * }
 * ```
 */
import type { KafkaLakeMessage, ConsumerConfig, ShareGroupConfig, AcquiredMessage, PatternSubscribeOptions, Logger } from '../types.js';
export { CooperativeStickyAssignor } from './rebalance.js';
export type { MemberAssignments, RebalanceResult, TopicPartitionConfig, RebalanceMember, } from './rebalance.js';
export { ShareGroupStateManager } from './share-state.js';
export type { InFlightMessage, ReleasedMessage, TrackedMessageState, ShareGroupStateSnapshot, } from './share-state.js';
export { ConsumerGroupError, MemberNotFoundError, AcquisitionNotFoundError, NotAcquiredByClientError, GenerationMismatchError, RebalanceInProgressError, ConsumerGroupErrorCode, isConsumerGroupError, } from './errors.js';
/**
 * Environment bindings for Consumer Group DO
 */
export interface ConsumerGroupEnv {
    /** Durable Object namespace for partitions */
    PARTITION: DurableObjectNamespace;
}
/**
 * Partition claim record for optimistic concurrency control
 *
 * Tracks which consumer has claimed a partition and at what generation,
 * preventing race conditions during rebalancing.
 */
interface PartitionClaim {
    /** Member ID that claimed this partition */
    memberId: string;
    /** Generation at which the partition was claimed */
    claimedAtGeneration: number;
    /** Timestamp when the claim was made */
    claimedAt: number;
}
/**
 * Consumer Group Durable Object
 *
 * Coordinates consumers and tracks offsets for a consumer group.
 * This is the server-side component that runs in Cloudflare's edge network.
 *
 * Key responsibilities:
 * - Maintaining group membership and generation
 * - Tracking committed offsets per topic-partition
 * - Coordinating partition assignment via rebalancing
 * - Managing share group message acquisition and acknowledgment
 *
 * @example
 * ```typescript
 * // In wrangler.toml:
 * // [[durable_objects.bindings]]
 * // name = "CONSUMER_GROUP"
 * // class_name = "ConsumerGroupDO"
 *
 * // Access via namespace:
 * const groupId = env.CONSUMER_GROUP.idFromName('my-group')
 * const group = env.CONSUMER_GROUP.get(groupId)
 * ```
 */
export declare class ConsumerGroupDO implements DurableObject {
    private state;
    private env;
    private groupId;
    private members;
    private offsets;
    private generation;
    private partitionClaims;
    private rebalanceInProgress;
    private topicPartitionCounts;
    private shareState;
    private heartbeatTimeout;
    private assignor;
    private logger;
    constructor(state: DurableObjectState, env: ConsumerGroupEnv);
    /**
     * Load group state from durable storage
     */
    private loadState;
    /**
     * Save group state to durable storage
     */
    private saveState;
    /**
     * Initialize the consumer group with a group ID
     *
     * @param groupId - Unique identifier for this consumer group
     */
    initialize(groupId: string): Promise<void>;
    /**
     * Join the consumer group
     *
     * Adds a new member to the group and triggers a rebalance.
     * The first member becomes the group leader.
     *
     * @param memberId - Unique identifier for the joining member
     * @param clientId - Optional client identifier for debugging
     * @param topics - Topics the member wants to subscribe to
     * @returns Join result with generation, leader info, and member list
     */
    join(memberId: string, clientId?: string, topics?: string[]): Promise<{
        generation: number;
        leaderId: string;
        memberId: string;
        members: string[];
    }>;
    /**
     * Leave the consumer group
     *
     * Removes a member and triggers a rebalance to reassign their partitions.
     *
     * @param memberId - The member ID to remove
     */
    leave(memberId: string): Promise<void>;
    /**
     * Process a heartbeat from a member
     *
     * Updates the member's last heartbeat timestamp to prevent timeout removal.
     *
     * @param memberId - The member sending the heartbeat
     * @returns Current generation number
     * @throws MemberNotFoundError if member doesn't exist
     */
    heartbeat(memberId: string): Promise<{
        generation: number;
    }>;
    /**
     * Set the heartbeat timeout duration
     *
     * @param timeout - Timeout in milliseconds
     */
    setHeartbeatTimeout(timeout: number): Promise<void>;
    /**
     * Check for heartbeat timeouts and remove stale members
     *
     * Should be called periodically to clean up disconnected members.
     *
     * @returns List of removed member IDs and current generation
     */
    checkHeartbeatTimeouts(): Promise<{
        removedMembers: string[];
        generation: number;
    }>;
    /**
     * Set the partition count for a topic
     *
     * Required before rebalancing can properly assign partitions.
     *
     * @param topic - Topic name
     * @param partitionCount - Number of partitions
     */
    setTopicPartitionCount(topic: string, partitionCount: number): Promise<void>;
    /**
     * Get the partition count for a topic
     *
     * @param topic - Topic name
     * @returns Partition count (defaults to 1 if not set)
     */
    getTopicPartitionCount(topic: string): number;
    /**
     * Get partition assignments for a member
     *
     * @param memberId - The member ID
     * @returns Map of topic to assigned partition IDs
     * @throws MemberNotFoundError if member doesn't exist
     */
    getAssignments(memberId: string): Promise<Record<string, number[]>>;
    /**
     * Collect the union of all topics subscribed by any group member.
     *
     * Iterates over every member's subscription list and deduplicates
     * topic names using a Set. Used during rebalancing to determine
     * which topics need partition assignment.
     *
     * @returns Deduplicated array of topic names from all members
     */
    private getAllSubscribedTopics;
    /**
     * Rebalance partitions among members
     *
     * Uses the cooperative sticky assignment strategy to:
     * 1. Minimize partition movement during rebalancing
     * 2. Ensure balanced distribution across members
     * 3. Assign each partition to exactly one member
     *
     * This method also clears stale partition claims and updates claims
     * based on the new assignments to prevent race conditions.
     *
     * The rebalanceInProgress flag is set before assignments are computed
     * and cleared only after all claims are atomically updated. Any
     * claimPartitions call that arrives while this flag is set will be
     * rejected with a RebalanceInProgressError, closing the window where
     * a consumer could read stale assignments and race to claim a
     * partition that has been reassigned.
     */
    private rebalance;
    /**
     * Claim partitions with optimistic concurrency control
     *
     * Verifies that the member's generation matches the current generation
     * and that the partitions are assigned to this member before allowing
     * the claim. This prevents race conditions during rebalancing.
     *
     * @param memberId - The member attempting to claim partitions
     * @param generation - The generation the member believes is current
     * @param topic - Topic to claim partitions for
     * @param partitions - Partition IDs to claim
     * @returns Object with claimed partitions and current generation
     * @throws GenerationMismatchError if generation is stale
     * @throws RebalanceInProgressError if a rebalance is happening
     * @throws MemberNotFoundError if member doesn't exist
     */
    claimPartitions(memberId: string, generation: number, topic: string, partitions: number[]): Promise<{
        claimed: number[];
        generation: number;
    }>;
    /**
     * Sync and verify partition assignments for a member
     *
     * Returns the current valid assignments for the member, filtering out
     * any partitions that have been claimed by other members during a race.
     *
     * @param memberId - The member to sync assignments for
     * @param generation - The generation the member believes is current
     * @returns Object with valid assignments and current generation
     * @throws GenerationMismatchError if generation is stale
     * @throws MemberNotFoundError if member doesn't exist
     */
    syncAssignments(memberId: string, generation: number): Promise<{
        assignments: Record<string, number[]>;
        generation: number;
    }>;
    /**
     * Get partition claim status for debugging
     *
     * @param topic - Topic to check
     * @param partition - Partition to check
     * @returns Claim information or null if not claimed
     */
    getPartitionClaim(topic: string, partition: number): PartitionClaim | null;
    /**
     * Commit offsets for consumed messages
     *
     * @param memberId - The member committing offsets
     * @param offsets - Map of topic -> partition -> offset
     * @throws MemberNotFoundError if member doesn't exist
     */
    commitOffsets(memberId: string, offsets: Record<string, Record<number, bigint>>): Promise<void>;
    /**
     * Atomically commit offsets for multiple partitions
     *
     * Unlike commitOffsets, this method ensures that either ALL partition
     * offsets are committed or NONE are. If any part of the commit fails,
     * all changes are rolled back to the pre-commit state.
     *
     * This is critical for exactly-once semantics when a consumer processes
     * messages from multiple partitions and needs to commit them as a unit.
     *
     * @param memberId - The member committing offsets
     * @param offsets - Map of topic -> partition -> offset
     * @throws MemberNotFoundError if member doesn't exist
     * @throws ConsumerError if the atomic commit fails
     */
    batchCommitOffsets(memberId: string, offsets: Record<string, Record<number, bigint>>): Promise<void>;
    /**
     * Fetch committed offsets for topics
     *
     * @param topics - Topics to fetch offsets for
     * @returns Map of topic -> partition -> offset
     */
    fetchOffsets(topics: string[]): Promise<Record<string, Record<number, bigint>>>;
    /**
     * Acquire messages for processing (share group)
     *
     * Fetches messages from the partition and marks them as in-flight.
     * Prioritizes redelivery of previously released messages.
     *
     * @param memberId - Member acquiring messages
     * @param topic - Topic to acquire from
     * @param partition - Partition to acquire from
     * @param maxMessages - Maximum messages to acquire
     * @returns Array of acquired messages with acquisition metadata
     */
    acquire(memberId: string, topic: string, partition: number, maxMessages: number): Promise<AcquiredMessage[]>;
    /**
     * Accept a message (acknowledge successful processing)
     *
     * @param acquisitionId - The acquisition identifier
     * @throws AcquisitionNotFoundError if acquisition doesn't exist
     */
    accept(acquisitionId: string): Promise<void>;
    /**
     * Release a message (return to queue for retry)
     *
     * @param acquisitionId - The acquisition identifier
     * @throws AcquisitionNotFoundError if acquisition doesn't exist
     */
    release(acquisitionId: string): Promise<void>;
    /**
     * Reject a message (send to DLQ)
     *
     * @param acquisitionId - The acquisition identifier
     * @throws AcquisitionNotFoundError if acquisition doesn't exist
     */
    reject(acquisitionId: string): Promise<void>;
    /**
     * Accept with member validation
     *
     * @param acquisitionId - The acquisition identifier
     * @param memberId - The member attempting to accept
     * @throws NotAcquiredByClientError if message not acquired by this member
     */
    acceptShare(acquisitionId: string, memberId: string): Promise<void>;
    /**
     * Release with member validation
     *
     * @param acquisitionId - The acquisition identifier
     * @param memberId - The member attempting to release
     * @throws NotAcquiredByClientError if message not acquired by this member
     */
    releaseShare(acquisitionId: string, memberId: string): Promise<void>;
    /**
     * Reject with member validation and error reason
     *
     * @param acquisitionId - The acquisition identifier
     * @param memberId - The member attempting to reject
     * @param error - Optional error message for tracking
     * @throws NotAcquiredByClientError if message not acquired by this member
     */
    rejectShare(acquisitionId: string, memberId: string, error?: string): Promise<void>;
    /**
     * Release all messages acquired by a member
     *
     * Used when a member disconnects or leaves the group.
     *
     * @param memberId - The member ID
     */
    releaseAllForMember(memberId: string): Promise<void>;
    /**
     * Check for timed-out acquisitions and release them
     *
     * @returns Number of messages released
     */
    checkTimeouts(): Promise<number>;
    /**
     * Seed messages for share group (used for testing)
     *
     * @param topic - Topic name
     * @param messages - Messages to seed
     */
    seedMessages(topic: string, messages: KafkaLakeMessage[]): Promise<void>;
    /**
     * Set acquisition timeout
     *
     * @param timeout - Timeout in milliseconds
     */
    setAcquisitionTimeout(timeout: number): Promise<void>;
    /**
     * Schedule DO alarm for acquisition timeout enforcement
     */
    private scheduleTimeoutAlarm;
    /**
     * DO alarm handler - triggered by scheduled alarms for timeout enforcement
     */
    alarm(): Promise<void>;
    /**
     * Get share group state for debugging
     */
    getShareGroupState(): Promise<{
        trackedMessages: number;
        inFlight: number;
        acquisitionTimeout: number;
        releasedMessages: number;
    }>;
    /**
     * HTTP fetch handler for the Durable Object
     *
     * Routes requests to appropriate methods based on path and method.
     */
    fetch(request: Request): Promise<Response>;
}
/**
 * Environment bindings for Consumer (cloud mode)
 */
export interface ConsumerEnv {
    /** Durable Object namespace for partitions */
    PARTITION: DurableObjectNamespace;
    /** Durable Object namespace for consumer groups */
    CONSUMER_GROUP: DurableObjectNamespace;
}
/**
 * Partition assignment for a consumer
 */
interface PartitionAssignment {
    /** Topic name */
    topic: string;
    /** Partition number */
    partition: number;
    /** Current offset */
    offset: bigint;
}
/**
 * Consumer class for client-side usage
 *
 * Supports both local and cloud (Durable Object) modes.
 * Handles consumer group coordination, partition assignment,
 * message fetching, and offset commits.
 *
 * @typeParam T - Type of message payloads
 *
 * @example
 * ```typescript
 * const consumer = new Consumer<MyEvent>({
 *   groupId: 'my-service',
 *   fromBeginning: true,
 *   maxBatchSize: 100
 * }, env)
 *
 * await consumer.subscribe({ topics: ['events'] })
 *
 * await consumer.run({
 *   eachMessage: async ({ topic, partition, message }) => {
 *     console.log(message._value)
 *   }
 * })
 * ```
 */
export declare class Consumer<T = unknown> {
    private config;
    private memberId;
    private subscriptions;
    private running;
    private generation;
    private env?;
    private assignments;
    private offsets;
    private lastCommitTime;
    private pendingCommits;
    private heartbeatTimer?;
    private readonly heartbeatIntervalMs;
    private topicPattern?;
    private topicListResolver?;
    private logger;
    constructor(config: ConsumerConfig, env?: ConsumerEnv, logger?: Logger);
    /**
     * Subscribe to topics
     *
     * Supports both explicit topics and pattern-based subscription:
     * - `{ topics: ['events', 'logs'] }` - explicit topic list
     * - `{ topicPattern: 'events.*' }` - pattern-based (requires topicListResolver)
     *
     * @param options - Subscription options
     */
    subscribe(options: PatternSubscribeOptions): Promise<void>;
    /**
     * Set the topic list resolver function
     *
     * Required for pattern-based subscription.
     *
     * @param resolver - Function that returns available topic names
     */
    setTopicListResolver(resolver: () => Promise<string[]>): void;
    /**
     * Get the list of subscribed topics
     */
    getSubscribedTopics(): string[];
    /**
     * Get the topic pattern (if set)
     */
    getTopicPattern(): string | undefined;
    /**
     * Join consumer group and get partition assignments
     */
    private joinGroup;
    /**
     * Fetch committed offsets for assigned partitions
     */
    private fetchCommittedOffsets;
    /**
     * Fetch messages from a partition
     */
    private fetchMessages;
    /**
     * Commit offsets to consumer group
     */
    private commitOffsets;
    /**
     * Update pending commit offset for a partition
     */
    private updatePendingCommit;
    /**
     * Start heartbeat timer
     */
    private startHeartbeat;
    /**
     * Stop heartbeat timer
     */
    private stopHeartbeat;
    /**
     * Leave consumer group
     */
    private leaveGroup;
    /**
     * Run the consumer loop
     *
     * Continuously fetches messages from assigned partitions and calls handlers.
     *
     * @param handlers - Message handlers (eachMessage or eachBatch)
     */
    run(handlers: {
        eachMessage?: (payload: {
            topic: string;
            partition: number;
            message: KafkaLakeMessage<T>;
        }) => Promise<void>;
        eachBatch?: (payload: {
            topic: string;
            partition: number;
            messages: KafkaLakeMessage<T>[];
        }) => Promise<void>;
    }): Promise<void>;
    /**
     * Manually commit offsets
     */
    commit(): Promise<void>;
    /**
     * Stop the consumer
     */
    stop(): Promise<void>;
    /**
     * Disconnect from the consumer group
     */
    disconnect(): Promise<void>;
    /**
     * Check if consumer is running
     */
    isRunning(): boolean;
    /**
     * Get current partition assignments
     */
    getAssignments(): PartitionAssignment[];
}
/**
 * Environment bindings for ShareGroup (cloud mode)
 */
export interface ShareGroupEnv {
    /** Durable Object namespace for partitions */
    PARTITION: DurableObjectNamespace;
    /** Durable Object namespace for consumer groups */
    CONSUMER_GROUP: DurableObjectNamespace;
}
/**
 * Share Group client for per-message acknowledgment
 *
 * Provides KIP-932 style message acquisition with explicit ACK/NACK.
 * Unlike consumer groups, share groups don't assign partitions exclusively -
 * multiple workers can process messages from the same partition.
 *
 * @typeParam T - Type of message payloads
 *
 * @example
 * ```typescript
 * const shareGroup = new ShareGroup<Task>({
 *   groupId: 'worker-pool',
 *   topics: ['tasks'],
 *   maxInflight: 10,
 *   acquisitionTimeout: 30000
 * }, env)
 *
 * const messages = await shareGroup.acquire({ maxMessages: 5 })
 *
 * for (const msg of messages) {
 *   try {
 *     await processTask(msg._value)
 *     await shareGroup.accept(msg._acquisitionId)
 *   } catch (err) {
 *     // Return to queue for retry
 *     await shareGroup.release(msg._acquisitionId)
 *   }
 * }
 *
 * // Clean up on shutdown
 * await shareGroup.disconnect()
 * ```
 */
export declare class ShareGroup<T = unknown> {
    private config;
    private memberId;
    private env?;
    private acquired;
    constructor(config: ShareGroupConfig, env?: ShareGroupEnv);
    /**
     * Get the member ID for this share group client
     */
    getMemberId(): string;
    /**
     * Acquire messages for processing
     *
     * @param options - Acquisition options
     * @returns Array of acquired messages
     */
    acquire(options?: {
        maxMessages?: number;
        topic?: string;
    }): Promise<AcquiredMessage<T>[]>;
    /**
     * Accept a processed message
     *
     * @param acquisitionIdOrOffset - Acquisition ID or message offset
     */
    accept(acquisitionIdOrOffset: string | bigint): Promise<void>;
    /**
     * Release a message for retry
     *
     * @param acquisitionIdOrOffset - Acquisition ID or message offset
     */
    release(acquisitionIdOrOffset: string | bigint): Promise<void>;
    /**
     * Reject a message (send to DLQ)
     *
     * @param acquisitionIdOrOffset - Acquisition ID or message offset
     * @param error - Optional error message for tracking
     */
    reject(acquisitionIdOrOffset: string | bigint, error?: string): Promise<void>;
    /**
     * Get currently acquired messages
     */
    getAcquired(): AcquiredMessage<T>[];
    /**
     * Get count of in-flight messages
     */
    getInflightCount(): number;
    /**
     * Find acquisition ID by message offset
     */
    private findAcquisitionIdByOffset;
    /**
     * Disconnect and release all acquired messages
     */
    disconnect(): Promise<void>;
}
export default ConsumerGroupDO;
//# sourceMappingURL=index.d.ts.map