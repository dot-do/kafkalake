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
import { noopLogger } from '../logging/index.js';
import { toOffset, toTimestampNs, toPartitionId } from '../types/branded-types.js';
import { ConsumerError, ValidationError } from '../errors.js';
import { DEFAULT_CONFIG } from '../config.js';
import { validateJoinRequest, validateCommitRequest, validateAcquireRequest, validateAcknowledgeRequest, validateLeaveRequest, validateHeartbeatRequest, validateSetPartitionCountRequest, validateReleaseAllRequest, validateSeedMessagesRequest, validateSetTimeoutRequest, validateClaimPartitionsRequest, validateSyncAssignmentsRequest, validateErrorResponse, validateJoinResponse, validateAssignmentsResponse, validateOffsetsResponse, validatePartitionMetadataResponse, validatePartitionReadResponse, validateHeartbeatResponse, validateAcquireGroupResponse, } from '../validation/request-validators.js';
import { topicOffsetsToJson, jsonToTopicOffsets, } from '../utils/offset-utils.js';
import { matchTopicPattern } from '../utils/topic-patterns.js';
import { CooperativeStickyAssignor, assignmentsToRecord, } from './rebalance.js';
import { ShareGroupStateManager, } from './share-state.js';
import { MemberNotFoundError, AcquisitionNotFoundError, NotAcquiredByClientError, GenerationMismatchError, RebalanceInProgressError, } from './errors.js';
// Re-export types and utilities from sub-modules
export { CooperativeStickyAssignor } from './rebalance.js';
export { ShareGroupStateManager } from './share-state.js';
export { ConsumerGroupError, MemberNotFoundError, AcquisitionNotFoundError, NotAcquiredByClientError, GenerationMismatchError, RebalanceInProgressError, ConsumerGroupErrorCode, isConsumerGroupError, } from './errors.js';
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
export class ConsumerGroupDO {
    state;
    env;
    // Group state
    groupId = '';
    members = new Map();
    offsets = new Map(); // topic -> partition -> offset
    generation = 0;
    // Partition claims for optimistic concurrency control
    // Key format: `${topic}:${partition}` -> PartitionClaim
    partitionClaims = new Map();
    // Rebalance lock to prevent concurrent rebalances
    rebalanceInProgress = false;
    // Topic partition counts (cached)
    topicPartitionCounts = new Map();
    // Share group state manager
    shareState = new ShareGroupStateManager();
    // Heartbeat timeout (default: 30 seconds)
    heartbeatTimeout = DEFAULT_CONFIG.consumer.sessionTimeoutMs;
    // Rebalance assignor
    assignor = new CooperativeStickyAssignor();
    // Structured logger
    logger = noopLogger;
    constructor(state, env) {
        this.state = state;
        this.env = env;
        this.state.blockConcurrencyWhile(async () => {
            await this.loadState();
        });
    }
    // ==================== State Persistence ====================
    /**
     * Load group state from durable storage
     */
    async loadState() {
        const groupId = await this.state.storage.get('groupId');
        if (groupId)
            this.groupId = groupId;
        const generation = await this.state.storage.get('generation');
        if (generation)
            this.generation = generation;
        const offsets = await this.state.storage.get('offsets');
        if (offsets) {
            this.offsets = jsonToTopicOffsets(offsets);
        }
        // Load topic partition counts
        const partitionCounts = await this.state.storage.get('topicPartitionCounts');
        if (partitionCounts) {
            this.topicPartitionCounts = new Map(Object.entries(partitionCounts));
        }
        // Load partition claims
        const partitionClaims = await this.state.storage.get('partitionClaims');
        if (partitionClaims) {
            this.partitionClaims = new Map(Object.entries(partitionClaims));
        }
        // Load share group state
        const trackedMessages = await this.state.storage.get('trackedMessages');
        if (trackedMessages) {
            this.shareState.deserializeTracked(trackedMessages);
        }
        const inFlightData = await this.state.storage.get('inFlight');
        if (inFlightData) {
            this.shareState.deserializeInFlight(inFlightData);
        }
        const timeout = await this.state.storage.get('acquisitionTimeout');
        if (timeout)
            this.shareState.setAcquisitionTimeout(timeout);
        const heartbeatTimeout = await this.state.storage.get('heartbeatTimeout');
        if (heartbeatTimeout)
            this.heartbeatTimeout = heartbeatTimeout;
        const releasedData = await this.state.storage.get('releasedMessages');
        if (releasedData) {
            this.shareState.deserializeReleased(releasedData);
        }
        // Schedule alarm if there are in-flight messages
        if (this.shareState.hasInFlightMessages()) {
            await this.scheduleTimeoutAlarm();
        }
    }
    /**
     * Save group state to durable storage
     */
    async saveState() {
        await this.state.storage.put('groupId', this.groupId);
        await this.state.storage.put('generation', this.generation);
        await this.state.storage.put('offsets', topicOffsetsToJson(this.offsets));
        await this.state.storage.put('topicPartitionCounts', Object.fromEntries(this.topicPartitionCounts));
        await this.state.storage.put('partitionClaims', Object.fromEntries(this.partitionClaims));
        // Save share group state
        await this.state.storage.put('trackedMessages', this.shareState.serializeTracked());
        await this.state.storage.put('inFlight', this.shareState.serializeInFlight());
        await this.state.storage.put('acquisitionTimeout', this.shareState.getAcquisitionTimeout());
        await this.state.storage.put('heartbeatTimeout', this.heartbeatTimeout);
        await this.state.storage.put('releasedMessages', this.shareState.serializeReleased());
    }
    // ==================== Group Membership ====================
    /**
     * Initialize the consumer group with a group ID
     *
     * @param groupId - Unique identifier for this consumer group
     */
    async initialize(groupId) {
        if (!this.groupId) {
            this.groupId = groupId;
            await this.saveState();
        }
    }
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
    async join(memberId, clientId, topics) {
        const memberTopics = topics ?? [];
        // Create or update member
        const member = {
            memberId,
            clientId,
            joinedAt: Date.now(),
            lastHeartbeat: Date.now(),
            assignedPartitions: new Map(),
            subscribedTopics: memberTopics,
        };
        this.members.set(memberId, member);
        // Trigger rebalance
        this.generation++;
        await this.rebalance();
        await this.saveState();
        // First member is the leader
        const memberIds = Array.from(this.members.keys());
        const leaderId = memberIds[0] ?? memberId;
        return {
            generation: this.generation,
            leaderId,
            memberId,
            members: memberIds,
        };
    }
    /**
     * Leave the consumer group
     *
     * Removes a member and triggers a rebalance to reassign their partitions.
     *
     * @param memberId - The member ID to remove
     */
    async leave(memberId) {
        this.members.delete(memberId);
        this.generation++;
        await this.rebalance();
        await this.saveState();
    }
    /**
     * Process a heartbeat from a member
     *
     * Updates the member's last heartbeat timestamp to prevent timeout removal.
     *
     * @param memberId - The member sending the heartbeat
     * @returns Current generation number
     * @throws MemberNotFoundError if member doesn't exist
     */
    async heartbeat(memberId) {
        const member = this.members.get(memberId);
        if (!member) {
            throw new MemberNotFoundError(memberId);
        }
        member.lastHeartbeat = Date.now();
        return { generation: this.generation };
    }
    /**
     * Set the heartbeat timeout duration
     *
     * @param timeout - Timeout in milliseconds
     */
    async setHeartbeatTimeout(timeout) {
        this.heartbeatTimeout = timeout;
        await this.saveState();
    }
    /**
     * Check for heartbeat timeouts and remove stale members
     *
     * Should be called periodically to clean up disconnected members.
     *
     * @returns List of removed member IDs and current generation
     */
    async checkHeartbeatTimeouts() {
        const now = Date.now();
        const removedMembers = [];
        for (const [memberId, member] of this.members) {
            if (now - member.lastHeartbeat > this.heartbeatTimeout) {
                removedMembers.push(memberId);
            }
        }
        if (removedMembers.length > 0) {
            for (const memberId of removedMembers) {
                this.members.delete(memberId);
            }
            this.generation++;
            await this.rebalance();
            await this.saveState();
        }
        return { removedMembers, generation: this.generation };
    }
    // ==================== Partition Management ====================
    /**
     * Set the partition count for a topic
     *
     * Required before rebalancing can properly assign partitions.
     *
     * @param topic - Topic name
     * @param partitionCount - Number of partitions
     */
    async setTopicPartitionCount(topic, partitionCount) {
        this.topicPartitionCounts.set(topic, partitionCount);
        await this.saveState();
    }
    /**
     * Get the partition count for a topic
     *
     * @param topic - Topic name
     * @returns Partition count (defaults to 1 if not set)
     */
    getTopicPartitionCount(topic) {
        return this.topicPartitionCounts.get(topic) ?? 1;
    }
    /**
     * Get partition assignments for a member
     *
     * @param memberId - The member ID
     * @returns Map of topic to assigned partition IDs
     * @throws MemberNotFoundError if member doesn't exist
     */
    async getAssignments(memberId) {
        const member = this.members.get(memberId);
        if (!member) {
            throw new MemberNotFoundError(memberId);
        }
        return assignmentsToRecord(member.assignedPartitions);
    }
    // ==================== Rebalancing ====================
    /**
     * Collect the union of all topics subscribed by any group member.
     *
     * Iterates over every member's subscription list and deduplicates
     * topic names using a Set. Used during rebalancing to determine
     * which topics need partition assignment.
     *
     * @returns Deduplicated array of topic names from all members
     */
    getAllSubscribedTopics() {
        const topics = new Set();
        for (const member of this.members.values()) {
            for (const topic of member.subscribedTopics) {
                topics.add(topic);
            }
        }
        return Array.from(topics);
    }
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
    async rebalance() {
        if (this.members.size === 0) {
            // Clear all claims when no members remain
            this.partitionClaims.clear();
            return;
        }
        const topics = this.getAllSubscribedTopics();
        if (topics.length === 0)
            return;
        // Set rebalance lock to prevent concurrent claim operations.
        // Because Durable Objects serialize inbound requests through the
        // input gate, this flag will be visible to any claimPartitions()
        // call that is dispatched after the current rebalance begins but
        // before it completes.
        this.rebalanceInProgress = true;
        try {
            // Build topic configs
            const topicConfigs = topics.map(topic => ({
                topic,
                partitionCount: this.getTopicPartitionCount(topic),
            }));
            // Build member configs
            const rebalanceMembers = Array.from(this.members.values()).map(m => ({
                memberId: m.memberId,
                subscribedTopics: m.subscribedTopics,
                currentAssignments: m.assignedPartitions,
            }));
            // Run the assignment algorithm
            const result = this.assignor.assign(topicConfigs, rebalanceMembers);
            // Collect all newly assigned partitions
            const newAssignments = new Set();
            // Apply new assignments to members and update claims atomically.
            // By updating all claims within the same synchronous block we
            // ensure no interleaved claimPartitions call can observe a
            // partially-updated state.
            for (const [memberId, assignments] of result) {
                const member = this.members.get(memberId);
                if (member) {
                    member.assignedPartitions = assignments;
                    // Update partition claims for this member
                    for (const [topic, partitions] of assignments) {
                        for (const partition of partitions) {
                            const claimKey = `${topic}:${partition}`;
                            newAssignments.add(claimKey);
                            // Update the claim with the new generation
                            this.partitionClaims.set(claimKey, {
                                memberId,
                                claimedAtGeneration: this.generation,
                                claimedAt: Date.now(),
                            });
                        }
                    }
                }
            }
            // Remove claims for partitions that are no longer assigned
            for (const claimKey of this.partitionClaims.keys()) {
                if (!newAssignments.has(claimKey)) {
                    this.partitionClaims.delete(claimKey);
                }
            }
        }
        finally {
            this.rebalanceInProgress = false;
        }
    }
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
    async claimPartitions(memberId, generation, topic, partitions) {
        // Check if rebalance is in progress
        if (this.rebalanceInProgress) {
            throw new RebalanceInProgressError();
        }
        // Validate member exists
        const member = this.members.get(memberId);
        if (!member) {
            throw new MemberNotFoundError(memberId);
        }
        // Check generation - reject stale requests
        if (generation !== this.generation) {
            throw new GenerationMismatchError(generation, this.generation);
        }
        const claimed = [];
        for (const partition of partitions) {
            const claimKey = `${topic}:${partition}`;
            const existingClaim = this.partitionClaims.get(claimKey);
            // Check if this partition is assigned to this member
            const assignedPartitions = member.assignedPartitions.get(topic) ?? [];
            if (!assignedPartitions.includes(partition)) {
                // Partition not assigned to this member, skip
                continue;
            }
            // Check if partition is already claimed by another member at current generation
            if (existingClaim && existingClaim.memberId !== memberId && existingClaim.claimedAtGeneration === this.generation) {
                // Already claimed by another member at current generation, skip
                continue;
            }
            // Claim the partition
            this.partitionClaims.set(claimKey, {
                memberId,
                claimedAtGeneration: this.generation,
                claimedAt: Date.now(),
            });
            claimed.push(partition);
        }
        if (claimed.length > 0) {
            await this.saveState();
        }
        return { claimed, generation: this.generation };
    }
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
    async syncAssignments(memberId, generation) {
        const member = this.members.get(memberId);
        if (!member) {
            throw new MemberNotFoundError(memberId);
        }
        // If generation doesn't match, tell the client to rejoin
        if (generation !== this.generation) {
            throw new GenerationMismatchError(generation, this.generation);
        }
        const validAssignments = {};
        for (const [topic, partitions] of member.assignedPartitions) {
            const validPartitions = [];
            for (const partition of partitions) {
                const claimKey = `${topic}:${partition}`;
                const claim = this.partitionClaims.get(claimKey);
                // Partition is valid if:
                // 1. No claim exists (fresh assignment)
                // 2. Claim exists and belongs to this member
                // 3. Claim exists from an older generation (stale claim)
                if (!claim || claim.memberId === memberId || claim.claimedAtGeneration < this.generation) {
                    validPartitions.push(partition);
                }
            }
            if (validPartitions.length > 0) {
                validAssignments[topic] = validPartitions.sort((a, b) => a - b);
            }
        }
        return { assignments: validAssignments, generation: this.generation };
    }
    /**
     * Get partition claim status for debugging
     *
     * @param topic - Topic to check
     * @param partition - Partition to check
     * @returns Claim information or null if not claimed
     */
    getPartitionClaim(topic, partition) {
        const claimKey = `${topic}:${partition}`;
        return this.partitionClaims.get(claimKey) ?? null;
    }
    // ==================== Offset Management ====================
    /**
     * Commit offsets for consumed messages
     *
     * @param memberId - The member committing offsets
     * @param offsets - Map of topic -> partition -> offset
     * @throws MemberNotFoundError if member doesn't exist
     */
    async commitOffsets(memberId, offsets) {
        if (!this.members.has(memberId)) {
            throw new MemberNotFoundError(memberId);
        }
        for (const [topic, partitions] of Object.entries(offsets)) {
            if (!this.offsets.has(topic)) {
                this.offsets.set(topic, new Map());
            }
            const topicOffsets = this.offsets.get(topic);
            if (!topicOffsets)
                continue;
            for (const [partition, offset] of Object.entries(partitions)) {
                topicOffsets.set(parseInt(partition), offset);
            }
        }
        await this.saveState();
    }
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
    async batchCommitOffsets(memberId, offsets) {
        if (!this.members.has(memberId)) {
            throw new MemberNotFoundError(memberId);
        }
        // Snapshot current offsets for rollback
        const previousOffsets = new Map();
        for (const [topic, partitionMap] of this.offsets) {
            previousOffsets.set(topic, new Map(partitionMap));
        }
        try {
            // Apply all offset changes in memory
            for (const [topic, partitions] of Object.entries(offsets)) {
                if (!this.offsets.has(topic)) {
                    this.offsets.set(topic, new Map());
                }
                const topicOffsets = this.offsets.get(topic);
                if (!topicOffsets)
                    continue;
                for (const [partition, offset] of Object.entries(partitions)) {
                    topicOffsets.set(parseInt(partition), offset);
                }
            }
            // Persist atomically - Durable Object storage.put() within a single
            // I/O context is automatically coalesced into one batch write.
            // We only write the offsets key to minimize the blast radius.
            await this.state.storage.put('offsets', topicOffsetsToJson(this.offsets));
        }
        catch (error) {
            // Rollback in-memory state to the snapshot
            this.offsets = previousOffsets;
            throw new ConsumerError(`Atomic offset commit failed, rolled back: ${error instanceof Error ? error.message : 'Unknown error'}`);
        }
    }
    /**
     * Fetch committed offsets for topics
     *
     * @param topics - Topics to fetch offsets for
     * @returns Map of topic -> partition -> offset
     */
    async fetchOffsets(topics) {
        const result = {};
        for (const topic of topics) {
            const partitions = this.offsets.get(topic);
            if (partitions) {
                result[topic] = Object.fromEntries(partitions);
            }
        }
        return result;
    }
    // ==================== Share Group Methods ====================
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
    async acquire(memberId, topic, partition, maxMessages) {
        const acquired = [];
        const now = Date.now();
        // Get in-flight offsets to avoid double-delivery
        const inFlightOffsets = this.shareState.getInFlightOffsets(topic, partition);
        // First, re-acquire released messages (using stored message data)
        const releasedMessages = this.shareState.getReleasedMessages(topic, partition);
        for (const released of releasedMessages) {
            if (acquired.length >= maxMessages)
                break;
            // Skip if already in-flight
            if (inFlightOffsets.has(released.offset.toString()))
                continue;
            const inFlight = this.shareState.trackAcquired(released.message, topic, memberId, released.attempts + 1);
            acquired.push({
                ...released.message,
                _acquisitionId: inFlight.acquisitionId,
                _acquiredAt: inFlight.acquiredAt,
            });
            this.shareState.removeReleasedMessage(topic, partition, released.offset);
            inFlightOffsets.add(released.message._offset.toString());
        }
        // Then fetch new messages from the committed offset
        if (acquired.length < maxMessages) {
            const partitionId = this.env.PARTITION.idFromName(`${topic}-${partition}`);
            const partitionStub = this.env.PARTITION.get(partitionId);
            // Get current offset for this group
            const topicOffsets = this.offsets.get(topic) ?? new Map();
            const startOffset = topicOffsets.get(partition) ?? 0n;
            // Fetch more messages than needed to account for in-flight filtering
            const fetchCount = (maxMessages - acquired.length) * 2 + 10;
            const response = await partitionStub.fetch(new Request(`http://partition/read?startOffset=${startOffset}&maxMessages=${fetchCount}`));
            const rawResponseBody = await response.json();
            const responseBody = validatePartitionReadResponse(rawResponseBody);
            const rawMessages = responseBody.messages;
            // Convert string offsets/timestamps to BigInt
            const messages = rawMessages.map(msg => ({
                ...msg,
                _offset: toOffset(typeof msg._offset === 'bigint' ? msg._offset : BigInt(msg._offset)),
                _ts: toTimestampNs(typeof msg._ts === 'bigint' ? msg._ts : BigInt(msg._ts)),
                _partition: toPartitionId(msg._partition),
            }));
            // Filter and acquire new messages
            for (const msg of messages) {
                if (acquired.length >= maxMessages)
                    break;
                // Skip if already in-flight
                if (inFlightOffsets.has(msg._offset.toString()))
                    continue;
                const inFlight = this.shareState.trackAcquired(msg, topic, memberId);
                acquired.push({
                    ...msg,
                    _acquisitionId: inFlight.acquisitionId,
                    _acquiredAt: inFlight.acquiredAt,
                });
                inFlightOffsets.add(msg._offset.toString());
            }
        }
        // Schedule alarm for timeout if we acquired messages
        if (acquired.length > 0) {
            await this.scheduleTimeoutAlarm();
            await this.saveState();
        }
        return acquired;
    }
    /**
     * Accept a message (acknowledge successful processing)
     *
     * @param acquisitionId - The acquisition identifier
     * @throws AcquisitionNotFoundError if acquisition doesn't exist
     */
    async accept(acquisitionId) {
        const result = this.shareState.accept(acquisitionId);
        // Advance committed offset
        if (!this.offsets.has(result.topic)) {
            this.offsets.set(result.topic, new Map());
        }
        const topicOffsets = this.offsets.get(result.topic);
        if (topicOffsets) {
            topicOffsets.set(result.partition, result.offset + 1n);
        }
        await this.saveState();
    }
    /**
     * Release a message (return to queue for retry)
     *
     * @param acquisitionId - The acquisition identifier
     * @throws AcquisitionNotFoundError if acquisition doesn't exist
     */
    async release(acquisitionId) {
        this.shareState.release(acquisitionId);
        await this.saveState();
    }
    /**
     * Reject a message (send to DLQ)
     *
     * @param acquisitionId - The acquisition identifier
     * @throws AcquisitionNotFoundError if acquisition doesn't exist
     */
    async reject(acquisitionId) {
        const result = this.shareState.reject(acquisitionId);
        // Advance committed offset to skip the message
        if (!this.offsets.has(result.topic)) {
            this.offsets.set(result.topic, new Map());
        }
        const rejectTopicOffsets = this.offsets.get(result.topic);
        if (rejectTopicOffsets) {
            rejectTopicOffsets.set(result.partition, result.offset + 1n);
        }
        await this.saveState();
    }
    /**
     * Accept with member validation
     *
     * @param acquisitionId - The acquisition identifier
     * @param memberId - The member attempting to accept
     * @throws NotAcquiredByClientError if message not acquired by this member
     */
    async acceptShare(acquisitionId, memberId) {
        const inFlight = this.shareState.getInFlight(acquisitionId);
        if (!inFlight) {
            throw new AcquisitionNotFoundError(acquisitionId);
        }
        if (inFlight.acquiredBy !== memberId) {
            throw new NotAcquiredByClientError(acquisitionId, memberId);
        }
        return await this.accept(acquisitionId);
    }
    /**
     * Release with member validation
     *
     * @param acquisitionId - The acquisition identifier
     * @param memberId - The member attempting to release
     * @throws NotAcquiredByClientError if message not acquired by this member
     */
    async releaseShare(acquisitionId, memberId) {
        const inFlight = this.shareState.getInFlight(acquisitionId);
        if (!inFlight) {
            throw new AcquisitionNotFoundError(acquisitionId);
        }
        if (inFlight.acquiredBy !== memberId) {
            throw new NotAcquiredByClientError(acquisitionId, memberId);
        }
        return await this.release(acquisitionId);
    }
    /**
     * Reject with member validation and error reason
     *
     * @param acquisitionId - The acquisition identifier
     * @param memberId - The member attempting to reject
     * @param error - Optional error message for tracking
     * @throws NotAcquiredByClientError if message not acquired by this member
     */
    async rejectShare(acquisitionId, memberId, error) {
        const inFlight = this.shareState.getInFlight(acquisitionId);
        if (!inFlight) {
            throw new AcquisitionNotFoundError(acquisitionId);
        }
        if (inFlight.acquiredBy !== memberId) {
            throw new NotAcquiredByClientError(acquisitionId, memberId);
        }
        // Note: error is handled by the reject method in shareState
        return await this.reject(acquisitionId);
    }
    /**
     * Release all messages acquired by a member
     *
     * Used when a member disconnects or leaves the group.
     *
     * @param memberId - The member ID
     */
    async releaseAllForMember(memberId) {
        this.shareState.releaseAllForMember(memberId);
        await this.saveState();
    }
    /**
     * Check for timed-out acquisitions and release them
     *
     * @returns Number of messages released
     */
    async checkTimeouts() {
        const released = this.shareState.checkTimeouts((topic, partition, offset) => {
            if (!this.offsets.has(topic)) {
                this.offsets.set(topic, new Map());
            }
            const timeoutTopicOffsets = this.offsets.get(topic);
            if (timeoutTopicOffsets) {
                timeoutTopicOffsets.set(partition, offset);
            }
        });
        if (released > 0) {
            await this.saveState();
        }
        // Reschedule alarm if there are remaining in-flight messages
        if (this.shareState.hasInFlightMessages()) {
            await this.scheduleTimeoutAlarm();
        }
        return released;
    }
    /**
     * Seed messages for share group (used for testing)
     *
     * @param topic - Topic name
     * @param messages - Messages to seed
     */
    async seedMessages(topic, messages) {
        this.shareState.seedMessages(topic, messages);
        await this.saveState();
    }
    /**
     * Set acquisition timeout
     *
     * @param timeout - Timeout in milliseconds
     */
    async setAcquisitionTimeout(timeout) {
        this.shareState.setAcquisitionTimeout(timeout);
        await this.saveState();
        // Reschedule alarm if there are in-flight messages
        if (this.shareState.hasInFlightMessages()) {
            await this.scheduleTimeoutAlarm();
        }
    }
    /**
     * Schedule DO alarm for acquisition timeout enforcement
     */
    async scheduleTimeoutAlarm() {
        const earliestTimeout = this.shareState.getEarliestTimeout();
        if (earliestTimeout !== Infinity) {
            const now = Date.now();
            const alarmTime = Math.max(earliestTimeout, now + 100);
            await this.state.storage.setAlarm(alarmTime);
        }
    }
    /**
     * DO alarm handler - triggered by scheduled alarms for timeout enforcement
     */
    async alarm() {
        await this.checkTimeouts();
    }
    /**
     * Get share group state for debugging
     */
    async getShareGroupState() {
        return await this.shareState.getStateSnapshot();
    }
    // ==================== HTTP Handler ====================
    /**
     * HTTP fetch handler for the Durable Object
     *
     * Routes requests to appropriate methods based on path and method.
     */
    async fetch(request) {
        const url = new URL(request.url);
        const path = url.pathname;
        try {
            // Group membership endpoints
            if (request.method === 'POST' && path === '/join') {
                // Parse and validate request body
                const rawBody = await request.json();
                const body = validateJoinRequest(rawBody);
                await this.initialize(body.groupId);
                const result = await this.join(body.memberId, body.clientId, body.topics);
                return Response.json(result);
            }
            if (request.method === 'POST' && path === '/leave') {
                const rawBody = await request.json();
                const body = validateLeaveRequest(rawBody);
                await this.leave(body.memberId);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/heartbeat') {
                const rawBody = await request.json();
                const body = validateHeartbeatRequest(rawBody);
                const result = await this.heartbeat(body.memberId);
                return Response.json(result);
            }
            // Offset management endpoints
            if (request.method === 'POST' && path === '/commit') {
                // Parse and validate request body
                const rawBody = await request.json();
                const body = validateCommitRequest(rawBody);
                const offsets = Object.fromEntries(Array.from(jsonToTopicOffsets(body.offsets).entries()).map(([topic, partMap]) => [
                    topic,
                    Object.fromEntries(partMap),
                ]));
                await this.commitOffsets(body.memberId, offsets);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/batch-commit') {
                // Parse and validate request body (same shape as /commit)
                const rawBody = await request.json();
                const body = validateCommitRequest(rawBody);
                const offsets = Object.fromEntries(Array.from(jsonToTopicOffsets(body.offsets).entries()).map(([topic, partMap]) => [
                    topic,
                    Object.fromEntries(partMap),
                ]));
                await this.batchCommitOffsets(body.memberId, offsets);
                return Response.json({ success: true });
            }
            if (request.method === 'GET' && path === '/offsets') {
                const topics = url.searchParams.get('topics')?.split(',') ?? [];
                const offsets = await this.fetchOffsets(topics);
                const result = {};
                for (const [topic, partitions] of Object.entries(offsets)) {
                    result[topic] = {};
                    for (const [p, o] of Object.entries(partitions)) {
                        result[topic][parseInt(p)] = o.toString();
                    }
                }
                return Response.json(result);
            }
            // Partition management endpoints
            if (request.method === 'POST' && path === '/set-partition-count') {
                const rawBody = await request.json();
                const body = validateSetPartitionCountRequest(rawBody);
                await this.setTopicPartitionCount(body.topic, body.partitionCount);
                return Response.json({ success: true });
            }
            if (request.method === 'GET' && path === '/partition-count') {
                const topic = url.searchParams.get('topic');
                if (!topic) {
                    return Response.json({ error: 'Missing topic parameter' }, { status: 400 });
                }
                const partitionCount = this.getTopicPartitionCount(topic);
                return Response.json({ partitionCount });
            }
            if (request.method === 'GET' && path === '/assignments') {
                const memberId = url.searchParams.get('memberId');
                if (!memberId) {
                    return Response.json({ error: 'Missing memberId parameter' }, { status: 400 });
                }
                try {
                    const assignments = await this.getAssignments(memberId);
                    return Response.json({ assignments });
                }
                catch (error) {
                    return Response.json({ error: error instanceof Error ? error.message : 'Unknown error' }, { status: 400 });
                }
            }
            // Partition claim endpoint for optimistic concurrency control
            if (request.method === 'POST' && path === '/claim-partitions') {
                const rawBody = await request.json();
                const body = validateClaimPartitionsRequest(rawBody);
                try {
                    const result = await this.claimPartitions(body.memberId, body.generation, body.topic, body.partitions);
                    return Response.json(result);
                }
                catch (error) {
                    if (error instanceof GenerationMismatchError) {
                        return Response.json({ error: error.message, code: 'GENERATION_MISMATCH', currentGeneration: this.generation }, { status: 409 });
                    }
                    if (error instanceof RebalanceInProgressError) {
                        return Response.json({ error: error.message, code: 'REBALANCE_IN_PROGRESS' }, { status: 409 });
                    }
                    if (error instanceof MemberNotFoundError) {
                        return Response.json({ error: error.message, code: 'MEMBER_NOT_FOUND' }, { status: 404 });
                    }
                    throw error;
                }
            }
            // Sync assignments endpoint for verifying partition ownership
            if (request.method === 'POST' && path === '/sync-assignments') {
                const rawBody = await request.json();
                const body = validateSyncAssignmentsRequest(rawBody);
                try {
                    const result = await this.syncAssignments(body.memberId, body.generation);
                    return Response.json(result);
                }
                catch (error) {
                    if (error instanceof GenerationMismatchError) {
                        return Response.json({ error: error.message, code: 'GENERATION_MISMATCH', currentGeneration: this.generation }, { status: 409 });
                    }
                    if (error instanceof MemberNotFoundError) {
                        return Response.json({ error: error.message, code: 'MEMBER_NOT_FOUND' }, { status: 404 });
                    }
                    throw error;
                }
            }
            // Share group endpoints
            if (request.method === 'POST' && path === '/acquire') {
                // Parse and validate request body
                const rawBody = await request.json();
                const body = validateAcquireRequest(rawBody);
                const messages = await this.acquire(body.memberId, body.topic, body.partition, body.maxMessages);
                const serializedMessages = messages.map(m => ({
                    ...m,
                    _offset: Number(m._offset),
                    _ts: Number(m._ts),
                }));
                return Response.json({ messages: serializedMessages });
            }
            if (request.method === 'POST' && path === '/accept') {
                // Parse and validate request body
                const rawBody = await request.json();
                const body = validateAcknowledgeRequest(rawBody);
                await this.accept(body.acquisitionId);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/release') {
                // Parse and validate request body
                const rawBody = await request.json();
                const body = validateAcknowledgeRequest(rawBody);
                await this.release(body.acquisitionId);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/reject') {
                // Parse and validate request body
                const rawBody = await request.json();
                const body = validateAcknowledgeRequest(rawBody);
                await this.reject(body.acquisitionId);
                return Response.json({ success: true });
            }
            // Extended share group endpoints with member validation
            if (request.method === 'POST' && path === '/share/accept') {
                // Parse and validate request body
                const rawBody = await request.json();
                const body = validateAcknowledgeRequest(rawBody);
                if (!body.memberId) {
                    throw new ValidationError('Field "memberId" is required for share group operations');
                }
                await this.acceptShare(body.acquisitionId, body.memberId);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/share/release') {
                // Parse and validate request body
                const rawBody = await request.json();
                const body = validateAcknowledgeRequest(rawBody);
                if (!body.memberId) {
                    throw new ValidationError('Field "memberId" is required for share group operations');
                }
                await this.releaseShare(body.acquisitionId, body.memberId);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/share/reject') {
                // Parse and validate request body
                const rawBody = await request.json();
                const body = validateAcknowledgeRequest(rawBody);
                if (!body.memberId) {
                    throw new ValidationError('Field "memberId" is required for share group operations');
                }
                await this.rejectShare(body.acquisitionId, body.memberId, body.error);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/share/release-all') {
                const rawBody = await request.json();
                const body = validateReleaseAllRequest(rawBody);
                await this.releaseAllForMember(body.memberId);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/share/check-timeouts') {
                const released = await this.checkTimeouts();
                return Response.json({ released });
            }
            if (request.method === 'POST' && path === '/share/seed') {
                const rawBody = await request.json();
                const body = validateSeedMessagesRequest(rawBody);
                const messages = body.messages.map(m => ({
                    _offset: toOffset(BigInt(m._offset)),
                    _ts: toTimestampNs(BigInt(m._ts)),
                    _partition: toPartitionId(m._partition),
                    _value: m._value,
                }));
                await this.seedMessages(body.topic, messages);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/share/set-timeout') {
                const rawBody = await request.json();
                const body = validateSetTimeoutRequest(rawBody);
                await this.setAcquisitionTimeout(body.timeout);
                return Response.json({ success: true });
            }
            if (request.method === 'GET' && path === '/share/state') {
                const state = await this.getShareGroupState();
                return Response.json(state);
            }
            // Heartbeat timeout management endpoints
            if (request.method === 'POST' && path === '/set-heartbeat-timeout') {
                const rawBody = await request.json();
                const body = validateSetTimeoutRequest(rawBody);
                await this.setHeartbeatTimeout(body.timeout);
                return Response.json({ success: true });
            }
            if (request.method === 'POST' && path === '/check-timeouts') {
                const result = await this.checkHeartbeatTimeouts();
                return Response.json(result);
            }
            // Debug endpoint
            if (request.method === 'GET' && path === '/state') {
                const memberList = Array.from(this.members.keys());
                const allAssignments = {};
                for (const [memberId, member] of this.members) {
                    allAssignments[memberId] = Object.fromEntries(member.assignedPartitions);
                }
                return Response.json({
                    generation: this.generation,
                    members: memberList,
                    assignments: allAssignments,
                });
            }
            return new Response('Not Found', { status: 404 });
        }
        catch (error) {
            // Return 400 for validation errors
            if (error instanceof ValidationError) {
                return Response.json({ error: error.message, code: 'VALIDATION_ERROR' }, { status: 400 });
            }
            this.logger.error('ConsumerGroupDO error', error);
            return Response.json({ error: error instanceof Error ? error.message : 'Unknown error' }, { status: 500 });
        }
    }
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
export class Consumer {
    config;
    memberId;
    subscriptions = [];
    running = false;
    generation = 0;
    // Cloud mode bindings (optional)
    env;
    // Partition state
    assignments = [];
    offsets = new Map(); // topic -> partition -> offset
    // Auto-commit state
    lastCommitTime = 0;
    pendingCommits = new Map();
    // Heartbeat state
    heartbeatTimer;
    heartbeatIntervalMs = DEFAULT_CONFIG.consumer.heartbeatIntervalMs;
    // Pattern subscription state
    topicPattern;
    topicListResolver;
    // Structured logger
    logger;
    constructor(config, env, logger) {
        this.config = config;
        this.env = env;
        this.memberId = `consumer-${Date.now()}-${Math.random().toString(36).slice(2)}`;
        this.logger = logger ?? noopLogger;
    }
    /**
     * Subscribe to topics
     *
     * Supports both explicit topics and pattern-based subscription:
     * - `{ topics: ['events', 'logs'] }` - explicit topic list
     * - `{ topicPattern: 'events.*' }` - pattern-based (requires topicListResolver)
     *
     * @param options - Subscription options
     */
    async subscribe(options) {
        const topics = options.topics ?? [];
        // If topicPattern is provided and we have a topic resolver, resolve the pattern
        if (options.topicPattern && this.topicListResolver) {
            this.topicPattern = options.topicPattern;
            const allTopics = await this.topicListResolver();
            const matchedTopics = matchTopicPattern(allTopics, options.topicPattern);
            topics.push(...matchedTopics);
        }
        else if (options.topicPattern && !this.topicListResolver) {
            this.topicPattern = options.topicPattern;
        }
        this.subscriptions = topics;
        // Initialize offsets map for each topic
        for (const topic of topics) {
            if (!this.offsets.has(topic)) {
                this.offsets.set(topic, new Map());
            }
            if (!this.pendingCommits.has(topic)) {
                this.pendingCommits.set(topic, new Map());
            }
        }
    }
    /**
     * Set the topic list resolver function
     *
     * Required for pattern-based subscription.
     *
     * @param resolver - Function that returns available topic names
     */
    setTopicListResolver(resolver) {
        this.topicListResolver = resolver;
    }
    /**
     * Get the list of subscribed topics
     */
    getSubscribedTopics() {
        return [...this.subscriptions];
    }
    /**
     * Get the topic pattern (if set)
     */
    getTopicPattern() {
        return this.topicPattern;
    }
    /**
     * Join consumer group and get partition assignments
     */
    async joinGroup() {
        if (!this.env) {
            // Local mode: simple single-partition assignment
            this.assignments = this.subscriptions.map((topic) => ({
                topic,
                partition: 0,
                offset: this.config.fromBeginning ? 0n : -1n,
            }));
            this.generation = 1;
            return;
        }
        // Cloud mode: coordinate with ConsumerGroupDO
        const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
        const groupStub = this.env.CONSUMER_GROUP.get(groupId);
        const response = await groupStub.fetch(new Request('http://consumer-group/join', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                groupId: this.config.groupId,
                memberId: this.memberId,
                topics: this.subscriptions,
            }),
        }));
        if (!response.ok) {
            const rawError = await response.json();
            const error = validateErrorResponse(rawError);
            throw new ConsumerError(`Failed to join group: ${error.error}`);
        }
        const rawResult = await response.json();
        const result = validateJoinResponse(rawResult);
        this.memberId = result.memberId;
        this.generation = result.generation;
        // Fetch partition assignments
        const assignmentsResponse = await groupStub.fetch(new Request(`http://consumer-group/assignments?memberId=${encodeURIComponent(this.memberId)}`));
        if (assignmentsResponse.ok) {
            const rawAssignments = await assignmentsResponse.json();
            const assignmentsResult = validateAssignmentsResponse(rawAssignments);
            this.assignments = [];
            // Claim partitions using optimistic concurrency control.
            // This closes the race window between receiving assignments and
            // starting to consume: if a rebalance occurred in the meantime,
            // the generation will have changed and the claim is rejected.
            for (const [topic, partitions] of Object.entries(assignmentsResult.assignments)) {
                const claimResponse = await groupStub.fetch(new Request('http://consumer-group/claim-partitions', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        memberId: this.memberId,
                        generation: this.generation,
                        topic,
                        partitions,
                    }),
                }));
                if (claimResponse.ok) {
                    const claimResult = await claimResponse.json();
                    for (const partition of claimResult.claimed) {
                        this.assignments.push({
                            topic,
                            partition,
                            offset: this.config.fromBeginning ? 0n : -1n,
                        });
                    }
                }
                else if (claimResponse.status === 409) {
                    // Generation mismatch or rebalance in progress - rejoin
                    this.logger.warn('Partition claim rejected (generation mismatch or rebalance), rejoining group');
                    return await this.joinGroup();
                }
                else {
                    // Fallback: use assignments without claiming
                    for (const partition of partitions) {
                        this.assignments.push({
                            topic,
                            partition,
                            offset: this.config.fromBeginning ? 0n : -1n,
                        });
                    }
                }
            }
        }
        else {
            // Fallback: assign partition 0 for each topic
            this.assignments = this.subscriptions.map((topic) => ({
                topic,
                partition: 0,
                offset: this.config.fromBeginning ? 0n : -1n,
            }));
        }
        // Fetch committed offsets
        await this.fetchCommittedOffsets();
    }
    /**
     * Fetch committed offsets for assigned partitions
     */
    async fetchCommittedOffsets() {
        if (!this.env)
            return;
        const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
        const groupStub = this.env.CONSUMER_GROUP.get(groupId);
        const topicsParam = this.subscriptions.join(',');
        const response = await groupStub.fetch(new Request(`http://consumer-group/offsets?topics=${topicsParam}`));
        if (response.ok) {
            const rawResult = await response.json();
            const result = validateOffsetsResponse(rawResult);
            for (const [topic, partitions] of Object.entries(result)) {
                if (!this.offsets.has(topic)) {
                    this.offsets.set(topic, new Map());
                }
                const topicOffsets = this.offsets.get(topic);
                if (!topicOffsets)
                    continue;
                for (const [partition, offset] of Object.entries(partitions)) {
                    topicOffsets.set(parseInt(partition), BigInt(offset));
                }
            }
            // Update assignments with committed offsets
            for (const assignment of this.assignments) {
                const topicOffsets = this.offsets.get(assignment.topic);
                if (topicOffsets?.has(assignment.partition)) {
                    assignment.offset = topicOffsets.get(assignment.partition) ?? assignment.offset;
                }
            }
        }
    }
    /**
     * Fetch messages from a partition
     */
    async fetchMessages(topic, partition, startOffset, maxMessages) {
        if (!this.env)
            return [];
        const partitionId = this.env.PARTITION.idFromName(`${topic}-${partition}`);
        const partitionStub = this.env.PARTITION.get(partitionId);
        // If offset is -1 (latest), get high watermark first
        let offset = startOffset;
        if (offset === -1n) {
            const metaResponse = await partitionStub.fetch(new Request('http://partition/metadata'));
            const rawMeta = await metaResponse.json();
            const meta = validatePartitionMetadataResponse(rawMeta);
            offset = BigInt(meta.highWatermark);
        }
        const response = await partitionStub.fetch(new Request(`http://partition/read?startOffset=${offset}&maxMessages=${maxMessages}`));
        if (!response.ok) {
            throw new ConsumerError(`Failed to fetch messages: ${response.statusText}`);
        }
        const rawResult = await response.json();
        const result = validatePartitionReadResponse(rawResult);
        return result.messages.map((msg) => ({
            ...msg,
            _offset: typeof msg._offset === 'bigint' ? msg._offset : BigInt(msg._offset),
            _ts: typeof msg._ts === 'bigint' ? msg._ts : BigInt(msg._ts),
        }));
    }
    /**
     * Commit offsets to consumer group
     */
    async commitOffsets() {
        if (this.pendingCommits.size === 0)
            return;
        if (!this.env) {
            this.pendingCommits.clear();
            return;
        }
        const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
        const groupStub = this.env.CONSUMER_GROUP.get(groupId);
        const offsets = {};
        for (const [topic, partitions] of this.pendingCommits) {
            offsets[topic] = {};
            for (const [partition, offset] of partitions) {
                offsets[topic][partition] = offset.toString();
            }
        }
        const response = await groupStub.fetch(new Request('http://consumer-group/commit', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ memberId: this.memberId, offsets }),
        }));
        if (!response.ok) {
            const rawError = await response.json();
            const error = validateErrorResponse(rawError);
            throw new ConsumerError(`Failed to commit offsets: ${error.error}`);
        }
        this.pendingCommits.clear();
        this.lastCommitTime = Date.now();
    }
    /**
     * Update pending commit offset for a partition
     */
    updatePendingCommit(topic, partition, offset) {
        if (!this.pendingCommits.has(topic)) {
            this.pendingCommits.set(topic, new Map());
        }
        const pendingTopicCommits = this.pendingCommits.get(topic);
        if (pendingTopicCommits) {
            pendingTopicCommits.set(partition, offset);
        }
    }
    /**
     * Start heartbeat timer
     */
    startHeartbeat() {
        if (!this.env)
            return;
        this.heartbeatTimer = setInterval(async () => {
            if (!this.running)
                return;
            try {
                if (!this.env)
                    return;
                const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
                const groupStub = this.env.CONSUMER_GROUP.get(groupId);
                const response = await groupStub.fetch(new Request('http://consumer-group/heartbeat', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ memberId: this.memberId }),
                }));
                if (!response.ok) {
                    this.logger.warn('Heartbeat failed, will rejoin group');
                    await this.joinGroup();
                }
                const rawResult = await response.json();
                const result = validateHeartbeatResponse(rawResult);
                if (result.generation !== this.generation) {
                    await this.joinGroup();
                }
            }
            catch (error) {
                this.logger.error('Heartbeat error', error);
            }
        }, this.heartbeatIntervalMs);
    }
    /**
     * Stop heartbeat timer
     */
    stopHeartbeat() {
        if (this.heartbeatTimer) {
            clearInterval(this.heartbeatTimer);
            this.heartbeatTimer = undefined;
        }
    }
    /**
     * Leave consumer group
     */
    async leaveGroup() {
        if (!this.env)
            return;
        try {
            const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
            const groupStub = this.env.CONSUMER_GROUP.get(groupId);
            await groupStub.fetch(new Request('http://consumer-group/leave', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ memberId: this.memberId }),
            }));
        }
        catch (error) {
            this.logger.error('Error leaving group', error);
        }
    }
    /**
     * Run the consumer loop
     *
     * Continuously fetches messages from assigned partitions and calls handlers.
     *
     * @param handlers - Message handlers (eachMessage or eachBatch)
     */
    async run(handlers) {
        if (!handlers.eachMessage && !handlers.eachBatch) {
            throw new ConsumerError('Either eachMessage or eachBatch handler is required');
        }
        if (this.subscriptions.length === 0) {
            throw new ConsumerError('No topics subscribed. Call subscribe() before run()');
        }
        this.running = true;
        try {
            await this.joinGroup();
            this.startHeartbeat();
            const maxBatchSize = this.config.maxBatchSize ?? DEFAULT_CONFIG.consumer.maxBatchSize;
            const autoCommitInterval = this.config.autoCommitInterval ?? DEFAULT_CONFIG.consumer.autoCommitIntervalMs;
            const pollIntervalMs = DEFAULT_CONFIG.consumer.runPollIntervalMs;
            while (this.running) {
                let messagesProcessed = 0;
                for (const assignment of this.assignments) {
                    if (!this.running)
                        break;
                    try {
                        let currentOffset = assignment.offset;
                        const topicOffsets = this.offsets.get(assignment.topic);
                        if (topicOffsets?.has(assignment.partition)) {
                            currentOffset = topicOffsets.get(assignment.partition) ?? currentOffset;
                        }
                        const messages = await this.fetchMessages(assignment.topic, assignment.partition, currentOffset, maxBatchSize);
                        if (messages.length === 0)
                            continue;
                        if (handlers.eachBatch) {
                            await handlers.eachBatch({
                                topic: assignment.topic,
                                partition: assignment.partition,
                                messages,
                            });
                            const lastMessage = messages[messages.length - 1];
                            if (!lastMessage)
                                continue;
                            const nextOffset = lastMessage._offset + 1n;
                            if (!this.offsets.has(assignment.topic)) {
                                this.offsets.set(assignment.topic, new Map());
                            }
                            const batchTopicOffsets = this.offsets.get(assignment.topic);
                            if (batchTopicOffsets) {
                                batchTopicOffsets.set(assignment.partition, nextOffset);
                            }
                            this.updatePendingCommit(assignment.topic, assignment.partition, nextOffset);
                            messagesProcessed += messages.length;
                        }
                        else if (handlers.eachMessage) {
                            for (const message of messages) {
                                if (!this.running)
                                    break;
                                await handlers.eachMessage({
                                    topic: assignment.topic,
                                    partition: assignment.partition,
                                    message,
                                });
                                const nextOffset = message._offset + 1n;
                                if (!this.offsets.has(assignment.topic)) {
                                    this.offsets.set(assignment.topic, new Map());
                                }
                                const msgTopicOffsets = this.offsets.get(assignment.topic);
                                if (msgTopicOffsets) {
                                    msgTopicOffsets.set(assignment.partition, nextOffset);
                                }
                                this.updatePendingCommit(assignment.topic, assignment.partition, nextOffset);
                                messagesProcessed++;
                            }
                        }
                    }
                    catch (error) {
                        this.logger.error('Error processing partition', error, { topic: assignment.topic, partition: assignment.partition });
                    }
                }
                // Auto-commit if interval elapsed
                const now = Date.now();
                if (now - this.lastCommitTime >= autoCommitInterval) {
                    try {
                        await this.commitOffsets();
                    }
                    catch (error) {
                        this.logger.error('Auto-commit failed', error);
                    }
                }
                if (messagesProcessed === 0) {
                    await new Promise((resolve) => setTimeout(resolve, pollIntervalMs));
                }
            }
            await this.commitOffsets();
        }
        finally {
            this.stopHeartbeat();
            await this.leaveGroup();
        }
    }
    /**
     * Manually commit offsets
     */
    async commit() {
        await this.commitOffsets();
    }
    /**
     * Stop the consumer
     */
    async stop() {
        this.running = false;
    }
    /**
     * Disconnect from the consumer group
     */
    async disconnect() {
        this.running = false;
        this.stopHeartbeat();
        await this.leaveGroup();
    }
    /**
     * Check if consumer is running
     */
    isRunning() {
        return this.running;
    }
    /**
     * Get current partition assignments
     */
    getAssignments() {
        return [...this.assignments];
    }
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
export class ShareGroup {
    config;
    memberId;
    env;
    acquired = new Map();
    constructor(config, env) {
        this.config = {
            acquisitionTimeout: DEFAULT_CONFIG.shareGroup.acquisitionTimeoutMs,
            maxInflight: DEFAULT_CONFIG.shareGroup.maxInflight,
            ...config,
        };
        this.memberId = `share-${Date.now()}-${Math.random().toString(36).slice(2)}`;
        this.env = env;
    }
    /**
     * Get the member ID for this share group client
     */
    getMemberId() {
        return this.memberId;
    }
    /**
     * Acquire messages for processing
     *
     * @param options - Acquisition options
     * @returns Array of acquired messages
     */
    async acquire(options = {}) {
        if (!this.env)
            return [];
        const maxMessages = Math.min(options.maxMessages ?? 10, this.config.maxInflight - this.acquired.size);
        if (maxMessages <= 0)
            return [];
        const topic = options.topic ?? (this.config.topics?.[0] ?? 'events');
        const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
        const groupStub = this.env.CONSUMER_GROUP.get(groupId);
        const response = await groupStub.fetch(new Request('http://consumer-group/acquire', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                memberId: this.memberId,
                topic,
                partition: 0,
                maxMessages,
            }),
        }));
        if (!response.ok) {
            const rawError = await response.json();
            const error = validateErrorResponse(rawError);
            throw new ConsumerError(`Failed to acquire messages: ${error.error}`);
        }
        const rawResult = await response.json();
        const result = validateAcquireGroupResponse(rawResult);
        const messages = result.messages.map((msg) => ({
            ...msg,
            _offset: typeof msg._offset === 'bigint' ? msg._offset : BigInt(msg._offset),
            _ts: typeof msg._ts === 'bigint' ? msg._ts : BigInt(msg._ts),
        }));
        for (const msg of messages) {
            this.acquired.set(msg._acquisitionId, msg);
        }
        return messages;
    }
    /**
     * Accept a processed message
     *
     * @param acquisitionIdOrOffset - Acquisition ID or message offset
     */
    async accept(acquisitionIdOrOffset) {
        const acquisitionId = typeof acquisitionIdOrOffset === 'bigint'
            ? this.findAcquisitionIdByOffset(acquisitionIdOrOffset)
            : acquisitionIdOrOffset;
        if (!acquisitionId) {
            throw new AcquisitionNotFoundError(String(acquisitionIdOrOffset));
        }
        if (!this.acquired.has(acquisitionId)) {
            throw new NotAcquiredByClientError(acquisitionId, this.memberId);
        }
        if (!this.env) {
            this.acquired.delete(acquisitionId);
            return;
        }
        const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
        const groupStub = this.env.CONSUMER_GROUP.get(groupId);
        const response = await groupStub.fetch(new Request('http://consumer-group/share/accept', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ acquisitionId, memberId: this.memberId }),
        }));
        if (!response.ok) {
            const rawError = await response.json();
            const error = validateErrorResponse(rawError);
            throw new ConsumerError(error.error);
        }
        this.acquired.delete(acquisitionId);
    }
    /**
     * Release a message for retry
     *
     * @param acquisitionIdOrOffset - Acquisition ID or message offset
     */
    async release(acquisitionIdOrOffset) {
        const acquisitionId = typeof acquisitionIdOrOffset === 'bigint'
            ? this.findAcquisitionIdByOffset(acquisitionIdOrOffset)
            : acquisitionIdOrOffset;
        if (!acquisitionId) {
            throw new AcquisitionNotFoundError(String(acquisitionIdOrOffset));
        }
        if (!this.acquired.has(acquisitionId)) {
            throw new NotAcquiredByClientError(acquisitionId, this.memberId);
        }
        if (!this.env) {
            this.acquired.delete(acquisitionId);
            return;
        }
        const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
        const groupStub = this.env.CONSUMER_GROUP.get(groupId);
        const response = await groupStub.fetch(new Request('http://consumer-group/share/release', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ acquisitionId, memberId: this.memberId }),
        }));
        if (!response.ok) {
            const rawError = await response.json();
            const error = validateErrorResponse(rawError);
            throw new ConsumerError(error.error);
        }
        this.acquired.delete(acquisitionId);
    }
    /**
     * Reject a message (send to DLQ)
     *
     * @param acquisitionIdOrOffset - Acquisition ID or message offset
     * @param error - Optional error message for tracking
     */
    async reject(acquisitionIdOrOffset, error) {
        const acquisitionId = typeof acquisitionIdOrOffset === 'bigint'
            ? this.findAcquisitionIdByOffset(acquisitionIdOrOffset)
            : acquisitionIdOrOffset;
        if (!acquisitionId) {
            throw new AcquisitionNotFoundError(String(acquisitionIdOrOffset));
        }
        if (!this.acquired.has(acquisitionId)) {
            throw new NotAcquiredByClientError(acquisitionId, this.memberId);
        }
        if (!this.env) {
            this.acquired.delete(acquisitionId);
            return;
        }
        const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
        const groupStub = this.env.CONSUMER_GROUP.get(groupId);
        const response = await groupStub.fetch(new Request('http://consumer-group/share/reject', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ acquisitionId, memberId: this.memberId, error }),
        }));
        if (!response.ok) {
            const rawError = await response.json();
            const errorMsg = validateErrorResponse(rawError);
            throw new ConsumerError(errorMsg.error);
        }
        this.acquired.delete(acquisitionId);
    }
    /**
     * Get currently acquired messages
     */
    getAcquired() {
        return Array.from(this.acquired.values());
    }
    /**
     * Get count of in-flight messages
     */
    getInflightCount() {
        return this.acquired.size;
    }
    /**
     * Find acquisition ID by message offset
     */
    findAcquisitionIdByOffset(offset) {
        for (const msg of this.acquired.values()) {
            if (msg._offset === offset) {
                return msg._acquisitionId;
            }
        }
        return null;
    }
    /**
     * Disconnect and release all acquired messages
     */
    async disconnect() {
        if (!this.env) {
            this.acquired.clear();
            return;
        }
        const groupId = this.env.CONSUMER_GROUP.idFromName(this.config.groupId);
        const groupStub = this.env.CONSUMER_GROUP.get(groupId);
        try {
            await groupStub.fetch(new Request('http://consumer-group/share/release-all', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ memberId: this.memberId }),
            }));
        }
        catch {
            // Ignore errors during disconnect
        }
        this.acquired.clear();
    }
}
export default ConsumerGroupDO;
//# sourceMappingURL=index.js.map