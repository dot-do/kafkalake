/**
 * Partition Rebalancing for Consumer Groups
 *
 * Implements a cooperative sticky assignment strategy that:
 * 1. Distributes partitions evenly across members
 * 2. Preserves previous assignments when possible to minimize rebalancing churn
 * 3. Assigns each partition to exactly one member
 *
 * @module consumer/rebalance
 */
/**
 * Partition assignment for a member across topics
 *
 * Maps topic names to their assigned partition IDs
 */
export type MemberAssignments = Map<string, number[]>;
/**
 * Result of a rebalance operation
 *
 * Maps member IDs to their new partition assignments
 */
export type RebalanceResult = Map<string, MemberAssignments>;
/**
 * Configuration for a topic's partitions
 */
export interface TopicPartitionConfig {
    /** Topic name */
    topic: string;
    /** Total number of partitions */
    partitionCount: number;
}
/**
 * Current member state for rebalancing
 */
export interface RebalanceMember {
    /** Unique member identifier */
    memberId: string;
    /** Topics this member is subscribed to */
    subscribedTopics: string[];
    /** Current partition assignments (before rebalance) */
    currentAssignments: MemberAssignments;
}
/**
 * Cooperative Sticky Partition Assignor
 *
 * Implements the cooperative sticky assignment protocol that:
 * - Minimizes partition movement during rebalancing
 * - Ensures balanced distribution across members
 * - Supports incremental rebalancing without stop-the-world
 *
 * @example
 * ```typescript
 * const assignor = new CooperativeStickyAssignor()
 *
 * const result = assignor.assign(
 *   [{ topic: 'events', partitionCount: 6 }],
 *   [
 *     { memberId: 'm1', subscribedTopics: ['events'], currentAssignments: new Map() },
 *     { memberId: 'm2', subscribedTopics: ['events'], currentAssignments: new Map() },
 *   ]
 * )
 * ```
 */
export declare class CooperativeStickyAssignor {
    /**
     * Assign partitions to members using cooperative sticky strategy
     *
     * @param topics - Topics with their partition counts
     * @param members - Members participating in the rebalance
     * @returns Map of member ID to their new assignments
     */
    assign(topics: TopicPartitionConfig[], members: RebalanceMember[]): RebalanceResult;
    /**
     * Assign partitions for a single topic
     *
     * Uses a four-phase approach:
     * 1. Calculate target partition count for each member
     * 2. Let members keep partitions up to their target (preserves assignments)
     * 3. Collect unassigned partitions
     * 4. Distribute unassigned partitions to members who need more
     *
     * @param topic - Topic name
     * @param partitionCount - Total partitions in topic
     * @param members - Members subscribed to this topic
     * @returns Map of member ID to partition list
     */
    private assignTopic;
    /**
     * Calculate target partition count for each member
     *
     * @param memberIds - List of member IDs
     * @param baseCount - Minimum partitions per member
     * @param extraPartitions - Number of members that get one extra partition
     * @returns Map of member ID to target partition count
     */
    private calculateTargetCounts;
    /**
     * Preserve existing assignments up to target count
     *
     * Members keep their current partitions up to their target count.
     * This minimizes partition movement during rebalancing.
     *
     * @param topic - Topic name
     * @param members - Members with their current assignments
     * @param targetCounts - Target partition count per member
     * @returns Map of member ID to preserved partitions
     */
    private preserveAssignments;
    /**
     * Collect partitions that are not assigned to any member
     *
     * @param partitionCount - Total number of partitions
     * @param currentAssignments - Current member assignments
     * @returns Array of unassigned partition IDs
     */
    private collectUnassigned;
    /**
     * Distribute unassigned partitions to members who need more
     *
     * @param memberIds - List of member IDs (in order)
     * @param targetCounts - Target partition count per member
     * @param assignments - Current assignments (modified in place)
     * @param unassigned - Partitions to distribute
     */
    private distributeUnassigned;
}
/**
 * Get partition count for a topic from a partition count map
 *
 * @param topicPartitionCounts - Map of topic to partition count
 * @param topic - Topic name
 * @param defaultCount - Default count if not found (default: 1)
 * @returns Partition count for the topic
 */
export declare function getPartitionCount(topicPartitionCounts: Map<string, number>, topic: string, defaultCount?: number): number;
/**
 * Convert assignments result to a simple record format
 *
 * @param assignments - Map-based assignments
 * @returns Record-based assignments for JSON serialization
 */
export declare function assignmentsToRecord(assignments: MemberAssignments): Record<string, number[]>;
/**
 * Convert record-based assignments to Map format
 *
 * @param record - Record-based assignments
 * @returns Map-based assignments
 */
export declare function recordToAssignments(record: Record<string, number[]>): MemberAssignments;
//# sourceMappingURL=rebalance.d.ts.map