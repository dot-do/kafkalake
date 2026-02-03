/**
 * Partitioner types for KafkaLake
 */
/**
 * Custom partitioner interface for user-defined partition strategies.
 *
 * Partitioners determine which partition a message is routed to based on its key
 * and the total number of partitions. Implementations must return a partition number
 * between 0 and `partitionCount - 1`, or -1 to indicate round-robin should be used.
 *
 * KafkaLake provides two built-in partitioners:
 * - {@link hashPartitioner} (default): Consistent key-based hashing using Java-style hashCode
 * - {@link roundRobinPartitioner}: Stateful round-robin distribution across partitions
 *
 * @example Using a built-in partitioner
 * ```typescript
 * import { createClient, roundRobinPartitioner } from '@dotdo/kafkalake'
 *
 * const client = createClient({
 *   partitioner: roundRobinPartitioner(),
 * })
 * ```
 *
 * @example Custom partitioner based on key prefix
 * ```typescript
 * const prefixPartitioner: Partitioner = {
 *   partition(key, partitionCount) {
 *     if (key === undefined) return -1 // fall back to round-robin
 *     const prefix = String(key).split('-')[0]
 *     if (prefix === 'priority') return 0         // priority messages to partition 0
 *     if (prefix === 'bulk') return partitionCount - 1  // bulk to last partition
 *     return Math.abs(hashCode(String(key))) % partitionCount
 *   }
 * }
 *
 * const client = createClient({ partitioner: prefixPartitioner })
 * ```
 *
 * @example Region-aware partitioner
 * ```typescript
 * const regionPartitioner: Partitioner = {
 *   partition(key, partitionCount) {
 *     if (key === undefined) return -1
 *     const region = String(key).slice(0, 2) // e.g., "us-user-123" -> "us"
 *     const regionMap: Record<string, number> = { us: 0, eu: 1, ap: 2 }
 *     return (regionMap[region] ?? 0) % partitionCount
 *   }
 * }
 * ```
 */
export interface Partitioner {
    /**
     * Determine the partition for a message based on its key.
     *
     * @param key - The message key (string, number, Uint8Array, or undefined if no key)
     * @param partitionCount - Total number of partitions for the topic
     * @returns Partition number (0-indexed), or -1 to use round-robin fallback
     */
    partition(key: string | number | Uint8Array | undefined, partitionCount: number): number;
}
/**
 * Metrics snapshot for a single partition, used by split policies
 * to determine whether a partition should be split.
 */
export interface PartitionMetrics {
    /** Topic name */
    topic: string;
    /** Partition ID */
    partition: number;
    /** Requests per second (produce + consume) over the observation window */
    rps: number;
    /** Average produce latency in milliseconds over the observation window */
    avgProduceLatencyMs: number;
    /** P99 produce latency in milliseconds over the observation window */
    p99ProduceLatencyMs: number;
    /** Current number of messages in the buffer (pending flush) */
    bufferSize: number;
    /** Maximum buffer capacity */
    bufferCapacity: number;
    /** Buffer utilization ratio (0.0 - 1.0) */
    bufferUtilization: number;
    /** Number of times backpressure was applied in the observation window */
    backpressureEvents: number;
    /** Total bytes written in the observation window */
    bytesPerSecond: number;
    /** Observation window duration in milliseconds */
    observationWindowMs: number;
    /** Timestamp when these metrics were collected */
    collectedAt: number;
}
/**
 * Result of a split decision evaluation.
 */
export interface SplitDecision {
    /** Whether the partition should be split */
    shouldSplit: boolean;
    /** Human-readable reason for the decision */
    reason: string;
    /** Suggested number of new partitions to create (default: 2 = binary split) */
    suggestedSplitFactor: number;
    /** Urgency level: 'low' for proactive, 'high' for immediate */
    urgency: 'low' | 'high';
}
/**
 * Policy interface that determines when a partition should be split.
 *
 * Implementations evaluate partition metrics and return a split decision.
 * Multiple policies can be composed via the SplitCoordinator.
 *
 * @example Custom RPS-based policy
 * ```typescript
 * const highRpsPolicy: SplitPolicy = {
 *   name: 'high-rps',
 *   evaluate(metrics) {
 *     if (metrics.rps > 50000) {
 *       return {
 *         shouldSplit: true,
 *         reason: `RPS ${metrics.rps} exceeds 50000`,
 *         suggestedSplitFactor: 2,
 *         urgency: 'high',
 *       }
 *     }
 *     return { shouldSplit: false, reason: 'RPS within limits', suggestedSplitFactor: 2, urgency: 'low' }
 *   }
 * }
 * ```
 */
export interface SplitPolicy {
    /** Policy name for logging and diagnostics */
    readonly name: string;
    /** Evaluate whether a partition should be split based on its metrics */
    evaluate(metrics: PartitionMetrics): SplitDecision;
}
/**
 * State of a partition split operation.
 */
export type SplitState = 'idle' | 'evaluating' | 'preparing' | 'splitting' | 'migrating' | 'completing' | 'completed' | 'failed';
/**
 * Record of a completed or in-progress split operation.
 */
export interface SplitRecord {
    /** Unique ID for this split operation */
    splitId: string;
    /** Topic being split */
    topic: string;
    /** Source partition that is being split */
    sourcePartition: number;
    /** Target partition IDs created by the split */
    targetPartitions: number[];
    /** Current state of the split */
    state: SplitState;
    /** Policy that triggered the split */
    triggeredBy: string;
    /** The split decision that triggered this operation */
    decision: SplitDecision;
    /** Offset at which the split boundary is set */
    splitOffset: bigint;
    /** Timestamp when the split was initiated */
    initiatedAt: number;
    /** Timestamp when the split completed (0 if not yet complete) */
    completedAt: number;
    /** Error message if the split failed */
    error?: string;
}
/**
 * Configuration for partition auto-splitting behavior.
 *
 * @example Default configuration
 * ```typescript
 * const config: PartitionSplitConfig = {
 *   enabled: true,
 *   evaluationIntervalMs: 30000,
 *   cooldownMs: 300000,
 *   maxPartitionsPerTopic: 256,
 *   maxSplitFactor: 4,
 *   rpsThreshold: 10000,
 *   bufferUtilizationThreshold: 0.85,
 *   backpressureThreshold: 5,
 *   latencyThresholdMs: 500,
 * }
 * ```
 */
export interface PartitionSplitConfig {
    /** Whether auto-splitting is enabled (default: false) */
    enabled: boolean;
    /** How often to evaluate split policies in ms (default: 30000) */
    evaluationIntervalMs: number;
    /** Minimum time between splits of the same partition in ms (default: 300000 = 5 min) */
    cooldownMs: number;
    /** Maximum total partitions per topic (default: 256) */
    maxPartitionsPerTopic: number;
    /** Maximum split factor per operation (default: 4) */
    maxSplitFactor: number;
    /** RPS threshold above which a split is recommended (default: 10000) */
    rpsThreshold: number;
    /** Buffer utilization threshold (0.0-1.0) above which a split is recommended (default: 0.85) */
    bufferUtilizationThreshold: number;
    /** Number of backpressure events in an observation window that triggers a split (default: 5) */
    backpressureThreshold: number;
    /** P99 produce latency in ms above which a split is recommended (default: 500) */
    latencyThresholdMs: number;
}
//# sourceMappingURL=partitioner-types.d.ts.map