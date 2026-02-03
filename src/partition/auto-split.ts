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

import type {
  PartitionMetrics,
  SplitDecision,
  SplitPolicy,
  SplitState,
  SplitRecord,
  PartitionSplitConfig,
} from '../types/partitioner-types.js'

// Re-export types for convenience
export type {
  PartitionMetrics,
  SplitDecision,
  SplitPolicy,
  SplitState,
  SplitRecord,
  PartitionSplitConfig,
}

// =============================================================================
// Default Configuration
// =============================================================================

/**
 * Default configuration for partition auto-splitting.
 */
export const DEFAULT_SPLIT_CONFIG: Readonly<PartitionSplitConfig> = {
  enabled: false,
  evaluationIntervalMs: 30_000,
  cooldownMs: 300_000,
  maxPartitionsPerTopic: 256,
  maxSplitFactor: 4,
  rpsThreshold: 10_000,
  bufferUtilizationThreshold: 0.85,
  backpressureThreshold: 5,
  latencyThresholdMs: 500,
}

// =============================================================================
// Built-in Split Policies
// =============================================================================

/**
 * Split policy that triggers when requests per second exceed a threshold.
 *
 * This is the primary throughput-based signal: if a single partition DO
 * is handling more RPS than the threshold, splitting will distribute
 * the load across multiple DOs.
 */
export class RpsSplitPolicy implements SplitPolicy {
  readonly name = 'rps-threshold'
  private readonly threshold: number

  constructor(threshold: number = DEFAULT_SPLIT_CONFIG.rpsThreshold) {
    this.threshold = threshold
  }

  evaluate(metrics: PartitionMetrics): SplitDecision {
    if (metrics.rps > this.threshold) {
      const factor = Math.min(
        Math.ceil(metrics.rps / this.threshold),
        4
      )
      return {
        shouldSplit: true,
        reason: `RPS ${metrics.rps} exceeds threshold ${this.threshold}`,
        suggestedSplitFactor: factor,
        urgency: metrics.rps > this.threshold * 2 ? 'high' : 'low',
      }
    }

    return noSplit('RPS within acceptable range')
  }
}

/**
 * Split policy that triggers when the buffer is consistently near capacity.
 *
 * A consistently full buffer indicates the partition DO cannot flush fast
 * enough to keep up with incoming writes, suggesting the need to split
 * the write load.
 */
export class BufferUtilizationSplitPolicy implements SplitPolicy {
  readonly name = 'buffer-utilization'
  private readonly threshold: number

  constructor(threshold: number = DEFAULT_SPLIT_CONFIG.bufferUtilizationThreshold) {
    this.threshold = threshold
  }

  evaluate(metrics: PartitionMetrics): SplitDecision {
    if (metrics.bufferUtilization > this.threshold) {
      return {
        shouldSplit: true,
        reason: `Buffer utilization ${(metrics.bufferUtilization * 100).toFixed(1)}% exceeds threshold ${(this.threshold * 100).toFixed(1)}%`,
        suggestedSplitFactor: 2,
        urgency: metrics.bufferUtilization > 0.95 ? 'high' : 'low',
      }
    }

    return noSplit('Buffer utilization within acceptable range')
  }
}

/**
 * Split policy that triggers when backpressure events are frequent.
 *
 * Frequent backpressure means producers are being slowed down because
 * the partition cannot keep up, which directly impacts application latency.
 */
export class BackpressureSplitPolicy implements SplitPolicy {
  readonly name = 'backpressure'
  private readonly threshold: number

  constructor(threshold: number = DEFAULT_SPLIT_CONFIG.backpressureThreshold) {
    this.threshold = threshold
  }

  evaluate(metrics: PartitionMetrics): SplitDecision {
    if (metrics.backpressureEvents >= this.threshold) {
      return {
        shouldSplit: true,
        reason: `${metrics.backpressureEvents} backpressure events in observation window (threshold: ${this.threshold})`,
        suggestedSplitFactor: 2,
        urgency: 'high',
      }
    }

    return noSplit('Backpressure within acceptable range')
  }
}

/**
 * Split policy that triggers when produce latency is too high.
 *
 * High P99 latency indicates the partition DO is overloaded, even if
 * the buffer is not full (e.g., due to SQLite contention or R2 flush overhead).
 */
export class LatencySplitPolicy implements SplitPolicy {
  readonly name = 'latency'
  private readonly thresholdMs: number

  constructor(thresholdMs: number = DEFAULT_SPLIT_CONFIG.latencyThresholdMs) {
    this.thresholdMs = thresholdMs
  }

  evaluate(metrics: PartitionMetrics): SplitDecision {
    if (metrics.p99ProduceLatencyMs > this.thresholdMs) {
      return {
        shouldSplit: true,
        reason: `P99 produce latency ${metrics.p99ProduceLatencyMs}ms exceeds threshold ${this.thresholdMs}ms`,
        suggestedSplitFactor: 2,
        urgency: metrics.p99ProduceLatencyMs > this.thresholdMs * 2 ? 'high' : 'low',
      }
    }

    return noSplit('Latency within acceptable range')
  }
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
export class DefaultSplitPolicy implements SplitPolicy {
  readonly name = 'default'
  private readonly policies: SplitPolicy[]

  constructor(config: Partial<PartitionSplitConfig> = {}) {
    const resolved = { ...DEFAULT_SPLIT_CONFIG, ...config }
    this.policies = [
      new RpsSplitPolicy(resolved.rpsThreshold),
      new BufferUtilizationSplitPolicy(resolved.bufferUtilizationThreshold),
      new BackpressureSplitPolicy(resolved.backpressureThreshold),
      new LatencySplitPolicy(resolved.latencyThresholdMs),
    ]
  }

  evaluate(metrics: PartitionMetrics): SplitDecision {
    const triggered: SplitDecision[] = []

    for (const policy of this.policies) {
      const decision = policy.evaluate(metrics)
      if (decision.shouldSplit) {
        triggered.push(decision)
      }
    }

    if (triggered.length === 0) {
      return noSplit('All metrics within acceptable range')
    }

    // Pick the highest urgency and largest split factor
    const hasHigh = triggered.some(d => d.urgency === 'high')
    const maxFactor = Math.max(...triggered.map(d => d.suggestedSplitFactor))
    const reasons = triggered.map(d => d.reason).join('; ')

    return {
      shouldSplit: true,
      reason: reasons,
      suggestedSplitFactor: maxFactor,
      urgency: hasHigh ? 'high' : 'low',
    }
  }
}

// =============================================================================
// Split Coordinator
// =============================================================================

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
export class SplitCoordinator {
  private readonly config: Readonly<PartitionSplitConfig>
  private readonly policy: SplitPolicy
  private readonly splitHistory: Map<string, SplitRecord[]> = new Map()
  private readonly lastSplitTime: Map<string, number> = new Map()
  private readonly currentPartitionCounts: Map<string, number> = new Map()
  private splitCounter = 0

  constructor(config: Partial<PartitionSplitConfig> = {}, policy?: SplitPolicy) {
    this.config = { ...DEFAULT_SPLIT_CONFIG, ...config }
    this.policy = policy ?? new DefaultSplitPolicy(this.config)
  }

  /**
   * Set the current partition count for a topic.
   * Used for enforcing maxPartitionsPerTopic.
   */
  setPartitionCount(topic: string, count: number): void {
    this.currentPartitionCounts.set(topic, count)
  }

  /**
   * Get the current partition count for a topic.
   */
  getPartitionCount(topic: string): number {
    return this.currentPartitionCounts.get(topic) ?? 1
  }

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
  evaluate(topic: string, partition: number, metrics: PartitionMetrics): SplitDecision {
    if (!this.config.enabled) {
      return noSplit('Auto-splitting is disabled')
    }

    const partitionKey = `${topic}:${partition}`

    // Enforce cooldown
    const lastSplit = this.lastSplitTime.get(partitionKey)
    if (lastSplit !== undefined) {
      const elapsed = Date.now() - lastSplit
      if (elapsed < this.config.cooldownMs) {
        return noSplit(`Partition in cooldown (${Math.round((this.config.cooldownMs - elapsed) / 1000)}s remaining)`)
      }
    }

    // Enforce max partitions
    const currentCount = this.getPartitionCount(topic)
    if (currentCount >= this.config.maxPartitionsPerTopic) {
      return noSplit(`Topic at max partitions (${this.config.maxPartitionsPerTopic})`)
    }

    // Delegate to policy
    const decision = this.policy.evaluate(metrics)

    // Cap the split factor to not exceed max partitions or maxSplitFactor
    if (decision.shouldSplit) {
      const maxAllowed = this.config.maxPartitionsPerTopic - currentCount
      const cappedFactor = Math.min(
        decision.suggestedSplitFactor,
        this.config.maxSplitFactor,
        maxAllowed + 1 // +1 because source partition is replaced
      )

      return {
        ...decision,
        suggestedSplitFactor: Math.max(cappedFactor, 2), // At least binary split
      }
    }

    return decision
  }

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
  initiateSplit(
    topic: string,
    partition: number,
    decision: SplitDecision,
    splitOffset: bigint,
    targetPartitions: number[],
  ): SplitRecord {
    const splitId = `split-${++this.splitCounter}-${Date.now()}`
    const partitionKey = `${topic}:${partition}`

    const record: SplitRecord = {
      splitId,
      topic,
      sourcePartition: partition,
      targetPartitions,
      state: 'preparing',
      triggeredBy: this.policy.name,
      decision,
      splitOffset,
      initiatedAt: Date.now(),
      completedAt: 0,
    }

    // Track in history
    const history = this.splitHistory.get(partitionKey) ?? []
    history.push(record)
    this.splitHistory.set(partitionKey, history)

    // Update cooldown
    this.lastSplitTime.set(partitionKey, Date.now())

    // Update partition count
    const currentCount = this.getPartitionCount(topic)
    this.currentPartitionCounts.set(topic, currentCount + targetPartitions.length)

    return record
  }

  /**
   * Transition a split to the 'splitting' state (data is being redistributed).
   */
  transitionToSplitting(splitId: string): void {
    this.updateSplitState(splitId, 'splitting')
  }

  /**
   * Transition a split to the 'migrating' state (consumers are being rebalanced).
   */
  transitionToMigrating(splitId: string): void {
    this.updateSplitState(splitId, 'migrating')
  }

  /**
   * Mark a split operation as completed.
   */
  completeSplit(splitId: string): void {
    const record = this.findRecord(splitId)
    if (record) {
      record.state = 'completed'
      record.completedAt = Date.now()
    }
  }

  /**
   * Mark a split operation as failed.
   */
  failSplit(splitId: string, error: string): void {
    const record = this.findRecord(splitId)
    if (record) {
      record.state = 'failed'
      record.completedAt = Date.now()
      record.error = error
    }
  }

  /**
   * Get the full split history for a partition.
   */
  getHistory(topic: string, partition: number): SplitRecord[] {
    return this.splitHistory.get(`${topic}:${partition}`) ?? []
  }

  /**
   * Get all active (non-completed, non-failed) split operations.
   */
  getActiveSplits(): SplitRecord[] {
    const active: SplitRecord[] = []
    for (const records of this.splitHistory.values()) {
      for (const record of records) {
        if (record.state !== 'completed' && record.state !== 'failed') {
          active.push(record)
        }
      }
    }
    return active
  }

  /**
   * Get a specific split record by ID.
   */
  getSplit(splitId: string): SplitRecord | undefined {
    return this.findRecord(splitId)
  }

  // ---------------------------------------------------------------------------
  // Internal helpers
  // ---------------------------------------------------------------------------

  private updateSplitState(splitId: string, state: SplitState): void {
    const record = this.findRecord(splitId)
    if (record) {
      record.state = state
    }
  }

  private findRecord(splitId: string): SplitRecord | undefined {
    for (const records of this.splitHistory.values()) {
      const found = records.find(r => r.splitId === splitId)
      if (found) return found
    }
    return undefined
  }
}

// =============================================================================
// Helpers
// =============================================================================

/**
 * Create a no-split decision with the given reason.
 */
function noSplit(reason: string): SplitDecision {
  return {
    shouldSplit: false,
    reason,
    suggestedSplitFactor: 2,
    urgency: 'low',
  }
}

/**
 * Create a PartitionMetrics snapshot for testing or manual evaluation.
 */
export function createPartitionMetrics(
  overrides: Partial<PartitionMetrics> = {},
): PartitionMetrics {
  return {
    topic: 'test-topic',
    partition: 0,
    rps: 0,
    avgProduceLatencyMs: 0,
    p99ProduceLatencyMs: 0,
    bufferSize: 0,
    bufferCapacity: 1000,
    bufferUtilization: 0,
    backpressureEvents: 0,
    bytesPerSecond: 0,
    observationWindowMs: 30_000,
    collectedAt: Date.now(),
    ...overrides,
  }
}
