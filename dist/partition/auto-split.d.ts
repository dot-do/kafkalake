/**
 * Partition Auto-Split Module
 *
 * Provides automatic partition splitting when a Durable Object becomes a
 * throughput bottleneck. The module consists of:
 *
 * - **SplitPolicy** implementations that evaluate partition metrics
 * - **DefaultSplitPolicy** combining RPS, buffer utilization, backpressure, and latency checks
 * - **SplitCoordinator** that manages the split lifecycle and enforces cooldowns
 *
 * ## How It Works
 *
 * 1. The SplitCoordinator periodically collects PartitionMetrics from each DO
 * 2. Registered SplitPolicy instances evaluate the metrics
 * 3. If any policy recommends a split, the coordinator initiates a split operation
 * 4. The split follows a state machine: evaluating -> preparing -> splitting -> migrating -> completing -> completed
 * 5. Cooldown prevents rapid re-splitting of the same partition
 *
 * @module partition/auto-split
 */
import type { PartitionMetrics, SplitDecision, SplitPolicy, SplitState, SplitRecord, PartitionSplitConfig } from '../types/partitioner-types.js';
export type { PartitionMetrics, SplitDecision, SplitPolicy, SplitState, SplitRecord, PartitionSplitConfig, };
/**
 * Default configuration for partition auto-splitting.
 */
export declare const DEFAULT_SPLIT_CONFIG: Readonly<PartitionSplitConfig>;
/**
 * Split policy that triggers when requests per second exceed a threshold.
 *
 * This is the primary throughput-based signal: if a single partition DO
 * is handling more RPS than the threshold, splitting will distribute
 * the load across multiple DOs.
 */
export declare class RpsSplitPolicy implements SplitPolicy {
    readonly name = "rps-threshold";
    private readonly threshold;
    constructor(threshold?: number);
    evaluate(metrics: PartitionMetrics): SplitDecision;
}
/**
 * Split policy that triggers when the buffer is consistently near capacity.
 *
 * A consistently full buffer indicates the partition DO cannot flush fast
 * enough to keep up with incoming writes, suggesting the need to split
 * the write load.
 */
export declare class BufferUtilizationSplitPolicy implements SplitPolicy {
    readonly name = "buffer-utilization";
    private readonly threshold;
    constructor(threshold?: number);
    evaluate(metrics: PartitionMetrics): SplitDecision;
}
/**
 * Split policy that triggers when backpressure events are frequent.
 *
 * Frequent backpressure means producers are being slowed down because
 * the partition cannot keep up, which directly impacts application latency.
 */
export declare class BackpressureSplitPolicy implements SplitPolicy {
    readonly name = "backpressure";
    private readonly threshold;
    constructor(threshold?: number);
    evaluate(metrics: PartitionMetrics): SplitDecision;
}
/**
 * Split policy that triggers when produce latency is too high.
 *
 * High P99 latency indicates the partition DO is overloaded, even if
 * the buffer is not full (e.g., due to SQLite contention or R2 flush overhead).
 */
export declare class LatencySplitPolicy implements SplitPolicy {
    readonly name = "latency";
    private readonly thresholdMs;
    constructor(thresholdMs?: number);
    evaluate(metrics: PartitionMetrics): SplitDecision;
}
/**
 * Composite policy that combines RPS, buffer utilization, backpressure,
 * and latency checks. Returns a split recommendation if ANY sub-policy
 * triggers, selecting the highest urgency and largest split factor.
 *
 * This is the recommended default policy for production use.
 *
 * @example Using with custom thresholds
 * ```typescript
 * const policy = new DefaultSplitPolicy({
 *   rpsThreshold: 20000,
 *   bufferUtilizationThreshold: 0.9,
 *   backpressureThreshold: 10,
 *   latencyThresholdMs: 1000,
 * })
 * ```
 */
export declare class DefaultSplitPolicy implements SplitPolicy {
    readonly name = "default";
    private readonly policies;
    constructor(config?: Partial<PartitionSplitConfig>);
    evaluate(metrics: PartitionMetrics): SplitDecision;
}
/**
 * Manages the partition split lifecycle.
 *
 * The coordinator is responsible for:
 * - Periodically evaluating split policies against partition metrics
 * - Enforcing cooldown periods between splits
 * - Tracking split history and state
 * - Capping the total number of partitions per topic
 *
 * The coordinator does NOT perform the actual data migration -- that is
 * the responsibility of the caller (e.g., the topic router or admin API).
 * The coordinator only decides WHEN and HOW to split and tracks the state.
 *
 * @example Basic usage
 * ```typescript
 * const coordinator = new SplitCoordinator({
 *   enabled: true,
 *   rpsThreshold: 10000,
 * })
 *
 * // Periodically feed metrics
 * const decision = coordinator.evaluate('my-topic', 0, metrics)
 * if (decision.shouldSplit) {
 *   const record = coordinator.initiateSplit('my-topic', 0, decision, splitOffset)
 *   // ... perform actual split ...
 *   coordinator.completeSplit(record.splitId)
 * }
 * ```
 */
export declare class SplitCoordinator {
    private readonly config;
    private readonly policy;
    private readonly splitHistory;
    private readonly lastSplitTime;
    private readonly currentPartitionCounts;
    private splitCounter;
    constructor(config?: Partial<PartitionSplitConfig>, policy?: SplitPolicy);
    /**
     * Set the current partition count for a topic.
     * Used for enforcing maxPartitionsPerTopic.
     */
    setPartitionCount(topic: string, count: number): void;
    /**
     * Get the current partition count for a topic.
     */
    getPartitionCount(topic: string): number;
    /**
     * Evaluate whether a partition should be split.
     *
     * Returns a no-split decision if:
     * - Auto-splitting is disabled
     * - The partition is in cooldown
     * - The topic is at max partitions
     *
     * Otherwise delegates to the configured policy.
     */
    evaluate(topic: string, partition: number, metrics: PartitionMetrics): SplitDecision;
    /**
     * Initiate a split operation and record it.
     *
     * @param topic - Topic being split
     * @param partition - Source partition ID
     * @param decision - The split decision that triggered this
     * @param splitOffset - Offset boundary for the split
     * @param targetPartitions - IDs of the new partitions to create
     * @returns The split record
     */
    initiateSplit(topic: string, partition: number, decision: SplitDecision, splitOffset: bigint, targetPartitions: number[]): SplitRecord;
    /**
     * Transition a split to the 'splitting' state (data is being redistributed).
     */
    transitionToSplitting(splitId: string): void;
    /**
     * Transition a split to the 'migrating' state (consumers are being rebalanced).
     */
    transitionToMigrating(splitId: string): void;
    /**
     * Mark a split operation as completed.
     */
    completeSplit(splitId: string): void;
    /**
     * Mark a split operation as failed.
     */
    failSplit(splitId: string, error: string): void;
    /**
     * Get the full split history for a partition.
     */
    getHistory(topic: string, partition: number): SplitRecord[];
    /**
     * Get all active (non-completed, non-failed) split operations.
     */
    getActiveSplits(): SplitRecord[];
    /**
     * Get a specific split record by ID.
     */
    getSplit(splitId: string): SplitRecord | undefined;
    private updateSplitState;
    private findRecord;
}
/**
 * Create a PartitionMetrics snapshot for testing or manual evaluation.
 */
export declare function createPartitionMetrics(overrides?: Partial<PartitionMetrics>): PartitionMetrics;
//# sourceMappingURL=auto-split.d.ts.map