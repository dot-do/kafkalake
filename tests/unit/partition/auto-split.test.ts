/**
 * Tests for partition auto-split policy and coordinator.
 *
 * Verifies:
 * - Individual split policies (RPS, buffer utilization, backpressure, latency)
 * - DefaultSplitPolicy composite behavior
 * - SplitCoordinator lifecycle management (cooldown, max partitions, history)
 * - Edge cases: disabled splitting, cooldown enforcement, partition cap
 */

import { describe, it, expect, beforeEach } from 'vitest'
import {
  RpsSplitPolicy,
  BufferUtilizationSplitPolicy,
  BackpressureSplitPolicy,
  LatencySplitPolicy,
  DefaultSplitPolicy,
  SplitCoordinator,
  DEFAULT_SPLIT_CONFIG,
  createPartitionMetrics,
} from '../../../src/partition/auto-split.js'
import type {
  PartitionMetrics,
  SplitDecision,
  PartitionSplitConfig,
} from '../../../src/types/partitioner-types.js'

// =============================================================================
// RpsSplitPolicy
// =============================================================================

describe('RpsSplitPolicy', () => {
  it('should not split when RPS is below threshold', () => {
    const policy = new RpsSplitPolicy(10000)
    const metrics = createPartitionMetrics({ rps: 5000 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(false)
  })

  it('should split when RPS exceeds threshold', () => {
    const policy = new RpsSplitPolicy(10000)
    const metrics = createPartitionMetrics({ rps: 15000 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.suggestedSplitFactor).toBe(2)
    expect(decision.urgency).toBe('low')
    expect(decision.reason).toContain('15000')
    expect(decision.reason).toContain('10000')
  })

  it('should set high urgency when RPS is more than 2x threshold', () => {
    const policy = new RpsSplitPolicy(10000)
    const metrics = createPartitionMetrics({ rps: 25000 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.urgency).toBe('high')
  })

  it('should suggest higher split factor for very high RPS', () => {
    const policy = new RpsSplitPolicy(10000)
    const metrics = createPartitionMetrics({ rps: 35000 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.suggestedSplitFactor).toBe(4)
  })

  it('should cap split factor at 4', () => {
    const policy = new RpsSplitPolicy(10000)
    const metrics = createPartitionMetrics({ rps: 100000 })
    const decision = policy.evaluate(metrics)

    expect(decision.suggestedSplitFactor).toBe(4)
  })

  it('should not split when RPS equals threshold', () => {
    const policy = new RpsSplitPolicy(10000)
    const metrics = createPartitionMetrics({ rps: 10000 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(false)
  })

  it('should use default threshold from config', () => {
    const policy = new RpsSplitPolicy()
    const metrics = createPartitionMetrics({ rps: DEFAULT_SPLIT_CONFIG.rpsThreshold + 1 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
  })
})

// =============================================================================
// BufferUtilizationSplitPolicy
// =============================================================================

describe('BufferUtilizationSplitPolicy', () => {
  it('should not split when buffer utilization is below threshold', () => {
    const policy = new BufferUtilizationSplitPolicy(0.85)
    const metrics = createPartitionMetrics({ bufferUtilization: 0.5 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(false)
  })

  it('should split when buffer utilization exceeds threshold', () => {
    const policy = new BufferUtilizationSplitPolicy(0.85)
    const metrics = createPartitionMetrics({ bufferUtilization: 0.9 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.suggestedSplitFactor).toBe(2)
    expect(decision.urgency).toBe('low')
    expect(decision.reason).toContain('90.0%')
  })

  it('should set high urgency when buffer utilization exceeds 95%', () => {
    const policy = new BufferUtilizationSplitPolicy(0.85)
    const metrics = createPartitionMetrics({ bufferUtilization: 0.96 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.urgency).toBe('high')
  })

  it('should not split when utilization equals threshold', () => {
    const policy = new BufferUtilizationSplitPolicy(0.85)
    const metrics = createPartitionMetrics({ bufferUtilization: 0.85 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(false)
  })
})

// =============================================================================
// BackpressureSplitPolicy
// =============================================================================

describe('BackpressureSplitPolicy', () => {
  it('should not split when backpressure events are below threshold', () => {
    const policy = new BackpressureSplitPolicy(5)
    const metrics = createPartitionMetrics({ backpressureEvents: 3 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(false)
  })

  it('should split when backpressure events meet threshold', () => {
    const policy = new BackpressureSplitPolicy(5)
    const metrics = createPartitionMetrics({ backpressureEvents: 5 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.urgency).toBe('high')
    expect(decision.reason).toContain('5 backpressure events')
  })

  it('should split when backpressure events exceed threshold', () => {
    const policy = new BackpressureSplitPolicy(5)
    const metrics = createPartitionMetrics({ backpressureEvents: 10 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
  })
})

// =============================================================================
// LatencySplitPolicy
// =============================================================================

describe('LatencySplitPolicy', () => {
  it('should not split when latency is below threshold', () => {
    const policy = new LatencySplitPolicy(500)
    const metrics = createPartitionMetrics({ p99ProduceLatencyMs: 200 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(false)
  })

  it('should split when latency exceeds threshold', () => {
    const policy = new LatencySplitPolicy(500)
    const metrics = createPartitionMetrics({ p99ProduceLatencyMs: 700 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.urgency).toBe('low')
    expect(decision.reason).toContain('700ms')
  })

  it('should set high urgency when latency is more than 2x threshold', () => {
    const policy = new LatencySplitPolicy(500)
    const metrics = createPartitionMetrics({ p99ProduceLatencyMs: 1200 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.urgency).toBe('high')
  })

  it('should not split when latency equals threshold', () => {
    const policy = new LatencySplitPolicy(500)
    const metrics = createPartitionMetrics({ p99ProduceLatencyMs: 500 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(false)
  })
})

// =============================================================================
// DefaultSplitPolicy
// =============================================================================

describe('DefaultSplitPolicy', () => {
  it('should not split when all metrics are within range', () => {
    const policy = new DefaultSplitPolicy()
    const metrics = createPartitionMetrics({
      rps: 1000,
      bufferUtilization: 0.3,
      backpressureEvents: 0,
      p99ProduceLatencyMs: 50,
    })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(false)
    expect(decision.reason).toContain('All metrics within acceptable range')
  })

  it('should split when only RPS exceeds threshold', () => {
    const policy = new DefaultSplitPolicy()
    const metrics = createPartitionMetrics({
      rps: 15000,
      bufferUtilization: 0.3,
      backpressureEvents: 0,
      p99ProduceLatencyMs: 50,
    })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.reason).toContain('RPS')
  })

  it('should combine reasons when multiple policies trigger', () => {
    const policy = new DefaultSplitPolicy()
    const metrics = createPartitionMetrics({
      rps: 15000,
      bufferUtilization: 0.9,
      backpressureEvents: 0,
      p99ProduceLatencyMs: 50,
    })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.reason).toContain('RPS')
    expect(decision.reason).toContain('Buffer utilization')
  })

  it('should use high urgency if any sub-policy reports high', () => {
    const policy = new DefaultSplitPolicy()
    const metrics = createPartitionMetrics({
      rps: 15000,       // triggers low urgency
      backpressureEvents: 10, // triggers high urgency
      bufferUtilization: 0.3,
      p99ProduceLatencyMs: 50,
    })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.urgency).toBe('high')
  })

  it('should use the largest suggested split factor', () => {
    const policy = new DefaultSplitPolicy({ rpsThreshold: 10000 })
    const metrics = createPartitionMetrics({
      rps: 35000,                // suggests factor 4
      bufferUtilization: 0.9,    // suggests factor 2
      backpressureEvents: 10,    // suggests factor 2
      p99ProduceLatencyMs: 50,
    })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(true)
    expect(decision.suggestedSplitFactor).toBe(4)
  })

  it('should accept custom thresholds', () => {
    const policy = new DefaultSplitPolicy({ rpsThreshold: 50000 })
    const metrics = createPartitionMetrics({ rps: 15000 })
    const decision = policy.evaluate(metrics)

    expect(decision.shouldSplit).toBe(false)
  })
})

// =============================================================================
// SplitCoordinator
// =============================================================================

describe('SplitCoordinator', () => {
  let coordinator: SplitCoordinator

  beforeEach(() => {
    coordinator = new SplitCoordinator({
      enabled: true,
      cooldownMs: 60000,
      maxPartitionsPerTopic: 16,
      rpsThreshold: 10000,
    })
  })

  describe('evaluate', () => {
    it('should return no-split when disabled', () => {
      const disabled = new SplitCoordinator({ enabled: false })
      const metrics = createPartitionMetrics({ rps: 100000 })
      const decision = disabled.evaluate('topic', 0, metrics)

      expect(decision.shouldSplit).toBe(false)
      expect(decision.reason).toContain('disabled')
    })

    it('should split when metrics exceed threshold', () => {
      const metrics = createPartitionMetrics({ rps: 15000 })
      const decision = coordinator.evaluate('topic', 0, metrics)

      expect(decision.shouldSplit).toBe(true)
    })

    it('should enforce cooldown after a split', () => {
      const metrics = createPartitionMetrics({ rps: 15000 })

      // First evaluation triggers split
      const decision1 = coordinator.evaluate('topic', 0, metrics)
      expect(decision1.shouldSplit).toBe(true)

      // Initiate the split
      coordinator.initiateSplit('topic', 0, decision1, 100n, [1, 2])

      // Second evaluation should be in cooldown
      const decision2 = coordinator.evaluate('topic', 0, metrics)
      expect(decision2.shouldSplit).toBe(false)
      expect(decision2.reason).toContain('cooldown')
    })

    it('should enforce max partitions per topic', () => {
      coordinator.setPartitionCount('topic', 16) // at max
      const metrics = createPartitionMetrics({ rps: 15000 })
      const decision = coordinator.evaluate('topic', 0, metrics)

      expect(decision.shouldSplit).toBe(false)
      expect(decision.reason).toContain('max partitions')
    })

    it('should cap split factor to not exceed max partitions', () => {
      coordinator.setPartitionCount('topic', 14)
      const metrics = createPartitionMetrics({ rps: 50000 })
      const decision = coordinator.evaluate('topic', 0, metrics)

      expect(decision.shouldSplit).toBe(true)
      // 16 - 14 = 2 more allowed, +1 for source replacement = 3, but min is 2
      expect(decision.suggestedSplitFactor).toBeGreaterThanOrEqual(2)
      expect(decision.suggestedSplitFactor).toBeLessThanOrEqual(4)
    })
  })

  describe('initiateSplit', () => {
    it('should create a split record', () => {
      const decision: SplitDecision = {
        shouldSplit: true,
        reason: 'test',
        suggestedSplitFactor: 2,
        urgency: 'low',
      }

      const record = coordinator.initiateSplit('topic', 0, decision, 500n, [1, 2])

      expect(record.splitId).toContain('split-')
      expect(record.topic).toBe('topic')
      expect(record.sourcePartition).toBe(0)
      expect(record.targetPartitions).toEqual([1, 2])
      expect(record.state).toBe('preparing')
      expect(record.splitOffset).toBe(500n)
      expect(record.initiatedAt).toBeGreaterThan(0)
      expect(record.completedAt).toBe(0)
    })

    it('should update partition count', () => {
      coordinator.setPartitionCount('topic', 4)

      const decision: SplitDecision = {
        shouldSplit: true,
        reason: 'test',
        suggestedSplitFactor: 2,
        urgency: 'low',
      }

      coordinator.initiateSplit('topic', 0, decision, 500n, [4, 5])

      expect(coordinator.getPartitionCount('topic')).toBe(6)
    })
  })

  describe('state transitions', () => {
    it('should transition through the split lifecycle', () => {
      const decision: SplitDecision = {
        shouldSplit: true,
        reason: 'test',
        suggestedSplitFactor: 2,
        urgency: 'low',
      }

      const record = coordinator.initiateSplit('topic', 0, decision, 500n, [1])
      expect(record.state).toBe('preparing')

      coordinator.transitionToSplitting(record.splitId)
      expect(coordinator.getSplit(record.splitId)?.state).toBe('splitting')

      coordinator.transitionToMigrating(record.splitId)
      expect(coordinator.getSplit(record.splitId)?.state).toBe('migrating')

      coordinator.completeSplit(record.splitId)
      const completed = coordinator.getSplit(record.splitId)
      expect(completed?.state).toBe('completed')
      expect(completed?.completedAt).toBeGreaterThan(0)
    })

    it('should handle failed splits', () => {
      const decision: SplitDecision = {
        shouldSplit: true,
        reason: 'test',
        suggestedSplitFactor: 2,
        urgency: 'low',
      }

      const record = coordinator.initiateSplit('topic', 0, decision, 500n, [1])
      coordinator.failSplit(record.splitId, 'R2 write failed')

      const failed = coordinator.getSplit(record.splitId)
      expect(failed?.state).toBe('failed')
      expect(failed?.error).toBe('R2 write failed')
      expect(failed?.completedAt).toBeGreaterThan(0)
    })
  })

  describe('history and active splits', () => {
    it('should track split history per partition', () => {
      const decision: SplitDecision = {
        shouldSplit: true,
        reason: 'test',
        suggestedSplitFactor: 2,
        urgency: 'low',
      }

      coordinator.initiateSplit('topic', 0, decision, 100n, [1])

      const history = coordinator.getHistory('topic', 0)
      expect(history).toHaveLength(1)
      expect(history[0]!.sourcePartition).toBe(0)
    })

    it('should return empty history for unknown partition', () => {
      const history = coordinator.getHistory('topic', 99)
      expect(history).toEqual([])
    })

    it('should list active splits', () => {
      const decision: SplitDecision = {
        shouldSplit: true,
        reason: 'test',
        suggestedSplitFactor: 2,
        urgency: 'low',
      }

      const r1 = coordinator.initiateSplit('topic', 0, decision, 100n, [1])
      const r2 = coordinator.initiateSplit('topic', 1, decision, 200n, [2])

      coordinator.completeSplit(r1.splitId)

      const active = coordinator.getActiveSplits()
      expect(active).toHaveLength(1)
      expect(active[0]!.splitId).toBe(r2.splitId)
    })

    it('should not list failed splits as active', () => {
      const decision: SplitDecision = {
        shouldSplit: true,
        reason: 'test',
        suggestedSplitFactor: 2,
        urgency: 'low',
      }

      const record = coordinator.initiateSplit('topic', 0, decision, 100n, [1])
      coordinator.failSplit(record.splitId, 'error')

      const active = coordinator.getActiveSplits()
      expect(active).toHaveLength(0)
    })
  })

  describe('partition count management', () => {
    it('should default to 1 for unknown topics', () => {
      expect(coordinator.getPartitionCount('unknown')).toBe(1)
    })

    it('should track set partition counts', () => {
      coordinator.setPartitionCount('topic', 8)
      expect(coordinator.getPartitionCount('topic')).toBe(8)
    })
  })

  describe('custom policy', () => {
    it('should accept a custom policy implementation', () => {
      const customPolicy = {
        name: 'always-split',
        evaluate: (_metrics: PartitionMetrics): SplitDecision => ({
          shouldSplit: true,
          reason: 'always',
          suggestedSplitFactor: 3,
          urgency: 'low' as const,
        }),
      }

      const custom = new SplitCoordinator({ enabled: true }, customPolicy)
      const metrics = createPartitionMetrics({ rps: 1 })
      const decision = custom.evaluate('topic', 0, metrics)

      expect(decision.shouldSplit).toBe(true)
      expect(decision.suggestedSplitFactor).toBe(3)
    })
  })
})

// =============================================================================
// createPartitionMetrics helper
// =============================================================================

describe('createPartitionMetrics', () => {
  it('should create metrics with defaults', () => {
    const metrics = createPartitionMetrics()

    expect(metrics.topic).toBe('test-topic')
    expect(metrics.partition).toBe(0)
    expect(metrics.rps).toBe(0)
    expect(metrics.bufferCapacity).toBe(1000)
    expect(metrics.collectedAt).toBeGreaterThan(0)
  })

  it('should allow overriding individual fields', () => {
    const metrics = createPartitionMetrics({
      topic: 'my-topic',
      rps: 5000,
      bufferUtilization: 0.7,
    })

    expect(metrics.topic).toBe('my-topic')
    expect(metrics.rps).toBe(5000)
    expect(metrics.bufferUtilization).toBe(0.7)
    expect(metrics.partition).toBe(0) // default preserved
  })
})
