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
export type MemberAssignments = Map<string, number[]>

/**
 * Result of a rebalance operation
 *
 * Maps member IDs to their new partition assignments
 */
export type RebalanceResult = Map<string, MemberAssignments>

/**
 * Configuration for a topic's partitions
 */
export interface TopicPartitionConfig {
  /** Topic name */
  topic: string
  /** Total number of partitions */
  partitionCount: number
}

/**
 * Current member state for rebalancing
 */
export interface RebalanceMember {
  /** Unique member identifier */
  memberId: string
  /** Topics this member is subscribed to */
  subscribedTopics: string[]
  /** Current partition assignments (before rebalance) */
  currentAssignments: MemberAssignments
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
export class CooperativeStickyAssignor {
  /**
   * Assign partitions to members using cooperative sticky strategy
   *
   * @param topics - Topics with their partition counts
   * @param members - Members participating in the rebalance
   * @returns Map of member ID to their new assignments
   */
  assign(
    topics: TopicPartitionConfig[],
    members: RebalanceMember[]
  ): RebalanceResult {
    const result: RebalanceResult = new Map()

    // Initialize empty assignments for all members
    for (const member of members) {
      result.set(member.memberId, new Map())
    }

    if (members.length === 0) {
      return result
    }

    // Process each topic independently
    for (const { topic, partitionCount } of topics) {
      // Find members subscribed to this topic
      const subscribedMembers = members.filter(m =>
        m.subscribedTopics.includes(topic)
      )

      if (subscribedMembers.length === 0) {
        continue
      }

      const assignments = this.assignTopic(
        topic,
        partitionCount,
        subscribedMembers
      )

      // Merge into result
      for (const [memberId, partitions] of assignments) {
        const memberAssignments = result.get(memberId)!
        memberAssignments.set(topic, partitions)
      }
    }

    return result
  }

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
  private assignTopic(
    topic: string,
    partitionCount: number,
    members: RebalanceMember[]
  ): Map<string, number[]> {
    const memberIds = members.map(m => m.memberId)
    const memberCount = memberIds.length

    // Phase 1: Calculate target partition counts
    // Each member gets floor(partitions/members), first N members get one extra
    const baseCount = Math.floor(partitionCount / memberCount)
    const extraPartitions = partitionCount % memberCount
    const targetCounts = this.calculateTargetCounts(
      memberIds,
      baseCount,
      extraPartitions
    )

    // Phase 2: Preserve existing assignments up to target count
    // This minimizes churn by letting members keep their current partitions
    const newAssignments = this.preserveAssignments(
      topic,
      members,
      targetCounts
    )

    // Phase 3: Collect unassigned partitions
    // These are partitions from departed members or excess from overloaded members
    const unassignedPartitions = this.collectUnassigned(
      partitionCount,
      newAssignments
    )

    // Phase 4: Distribute unassigned partitions
    // Give partitions to members who haven't reached their target
    this.distributeUnassigned(
      memberIds,
      targetCounts,
      newAssignments,
      unassignedPartitions
    )

    // Sort partition lists for consistent ordering
    for (const partitions of newAssignments.values()) {
      partitions.sort((a, b) => a - b)
    }

    return newAssignments
  }

  /**
   * Calculate target partition count for each member
   *
   * @param memberIds - List of member IDs
   * @param baseCount - Minimum partitions per member
   * @param extraPartitions - Number of members that get one extra partition
   * @returns Map of member ID to target partition count
   */
  private calculateTargetCounts(
    memberIds: string[],
    baseCount: number,
    extraPartitions: number
  ): Map<string, number> {
    const targetCounts = new Map<string, number>()

    for (let i = 0; i < memberIds.length; i++) {
      // First N members get one extra partition
      const target = baseCount + (i < extraPartitions ? 1 : 0)
      targetCounts.set(memberIds[i]!, target)
    }

    return targetCounts
  }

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
  private preserveAssignments(
    topic: string,
    members: RebalanceMember[],
    targetCounts: Map<string, number>
  ): Map<string, number[]> {
    const newAssignments = new Map<string, number[]>()

    for (const member of members) {
      const target = targetCounts.get(member.memberId) ?? 0
      const current = member.currentAssignments.get(topic) ?? []

      // Keep partitions up to the target count
      const kept = current.slice(0, target)
      newAssignments.set(member.memberId, kept)
    }

    return newAssignments
  }

  /**
   * Collect partitions that are not assigned to any member
   *
   * @param partitionCount - Total number of partitions
   * @param currentAssignments - Current member assignments
   * @returns Array of unassigned partition IDs
   */
  private collectUnassigned(
    partitionCount: number,
    currentAssignments: Map<string, number[]>
  ): number[] {
    const assigned = new Set<number>()

    for (const partitions of currentAssignments.values()) {
      for (const p of partitions) {
        assigned.add(p)
      }
    }

    const unassigned: number[] = []
    for (let p = 0; p < partitionCount; p++) {
      if (!assigned.has(p)) {
        unassigned.push(p)
      }
    }

    return unassigned
  }

  /**
   * Distribute unassigned partitions to members who need more
   *
   * @param memberIds - List of member IDs (in order)
   * @param targetCounts - Target partition count per member
   * @param assignments - Current assignments (modified in place)
   * @param unassigned - Partitions to distribute
   */
  private distributeUnassigned(
    memberIds: string[],
    targetCounts: Map<string, number>,
    assignments: Map<string, number[]>,
    unassigned: number[]
  ): void {
    let unassignedIdx = 0

    for (const memberId of memberIds) {
      const current = assignments.get(memberId)!
      const target = targetCounts.get(memberId) ?? 0

      while (current.length < target && unassignedIdx < unassigned.length) {
        current.push(unassigned[unassignedIdx]!)
        unassignedIdx++
      }
    }
  }
}

/**
 * Get partition count for a topic from a partition count map
 *
 * @param topicPartitionCounts - Map of topic to partition count
 * @param topic - Topic name
 * @param defaultCount - Default count if not found (default: 1)
 * @returns Partition count for the topic
 */
export function getPartitionCount(
  topicPartitionCounts: Map<string, number>,
  topic: string,
  defaultCount = 1
): number {
  return topicPartitionCounts.get(topic) ?? defaultCount
}

/**
 * Convert assignments result to a simple record format
 *
 * @param assignments - Map-based assignments
 * @returns Record-based assignments for JSON serialization
 */
export function assignmentsToRecord(
  assignments: MemberAssignments
): Record<string, number[]> {
  const result: Record<string, number[]> = {}
  for (const [topic, partitions] of assignments) {
    result[topic] = [...partitions]
  }
  return result
}

/**
 * Convert record-based assignments to Map format
 *
 * @param record - Record-based assignments
 * @returns Map-based assignments
 */
export function recordToAssignments(
  record: Record<string, number[]>
): MemberAssignments {
  const result = new Map<string, number[]>()
  for (const [topic, partitions] of Object.entries(record)) {
    result.set(topic, [...partitions])
  }
  return result
}
