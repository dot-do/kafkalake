/**
 * Performance Regression Tests for KafkaLake
 *
 * These tests measure latency percentiles for core KafkaLake operations and
 * compare them against established baselines to detect performance regressions.
 *
 * Run with: npm run test:regression
 *
 * ## Interpreting Results
 *
 * Each test outputs:
 * - Current p50/p95/p99 latencies
 * - Comparison against baseline p99
 * - Regression percentage (positive = slower, negative = faster)
 * - PASS/FAIL status based on threshold
 *
 * ## Updating Baselines
 *
 * When intentional changes affect performance:
 *
 * 1. Run tests to see new measurements:
 *    ```bash
 *    npm run test:regression
 *    ```
 *
 * 2. Update BASELINES in regression-detector.ts with new values.
 *    Add 10-20% headroom for CI environment variance.
 *
 * 3. Document changes in commit message explaining why baselines changed.
 *
 * ## CI Integration
 *
 * These tests are designed to fail on significant regressions. If a legitimate
 * change causes performance degradation:
 *
 * 1. Analyze if the degradation is acceptable for the feature/fix
 * 2. Update baselines with appropriate justification
 * 3. Consider if the degradation can be mitigated in future work
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'
import {
  checkRegression,
  measureLatencies,
  formatRegressionResult,
  summarizeRegressions,
  BASELINES,
  type RegressionResult,
} from './regression-detector.js'
import { uniqueTestId } from '../lib/unique-id.js'

// Test configuration
const ITERATIONS = 50 // Number of iterations per measurement
const WARMUP_ITERATIONS = 5 // Warmup iterations (discarded)

describe('Performance Regression Tests', () => {
  let kafka: LocalKafkaLake
  const allResults: RegressionResult[] = []

  beforeEach(() => {
    LocalStorage.clearAllInstances()
    kafka = new LocalKafkaLake({ persist: false })
  })

  afterEach(() => {
    LocalStorage.clearAllInstances()
  })

  // ===========================================================================
  // PRODUCE OPERATIONS
  // ===========================================================================

  describe('Produce Operations', () => {
    it('should not regress on produce.single', async () => {
      const topic = `regression-produce-single-${uniqueTestId()}`

      const measurements = await measureLatencies(
        async () => {
          await kafka.produce(topic, {
            id: Math.random().toString(36).slice(2),
            timestamp: Date.now(),
            data: 'regression-test-payload',
          })
        },
        ITERATIONS,
        WARMUP_ITERATIONS
      )

      const result = checkRegression('produce.single', measurements)
      allResults.push(result)

      console.log(formatRegressionResult(result))

      expect(result.passed).toBe(true)
    })

    it('should not regress on produce.batch', async () => {
      const topic = `regression-produce-batch-${uniqueTestId()}`

      const measurements = await measureLatencies(
        async () => {
          const messages = Array.from({ length: 100 }, (_, i) => ({
            id: `msg-${i}`,
            timestamp: Date.now(),
            data: `batch-message-${i}`,
          }))
          await kafka.produceMany(topic, messages)
        },
        ITERATIONS,
        WARMUP_ITERATIONS
      )

      const result = checkRegression('produce.batch', measurements)
      allResults.push(result)

      console.log(formatRegressionResult(result))

      expect(result.passed).toBe(true)
    })
  })

  // ===========================================================================
  // CONSUME OPERATIONS
  // ===========================================================================

  describe('Consume Operations', () => {
    it('should not regress on consume.single', async () => {
      // Pre-populate with enough messages for all iterations
      const topic = `regression-consume-single-${uniqueTestId()}`
      const totalMessages = ITERATIONS + WARMUP_ITERATIONS + 10
      const messages = Array.from({ length: totalMessages }, (_, i) => ({
        id: `msg-${i}`,
        data: `consume-test-${i}`,
      }))
      await kafka.produceMany(topic, messages)

      const measurements = await measureLatencies(
        async () => {
          const iter = kafka.consumeIterator(topic, {
            groupId: `regression-group-${uniqueTestId()}`,
            fromBeginning: true,
            maxWaitMs: 10,
            maxBatchSize: 1,
          })
          for await (const _msg of iter) {
            break // consume just one message
          }
        },
        ITERATIONS,
        WARMUP_ITERATIONS
      )

      const result = checkRegression('consume.single', measurements)
      allResults.push(result)

      console.log(formatRegressionResult(result))

      expect(result.passed).toBe(true)
    })

    it('should not regress on consume.batch', async () => {
      // Pre-populate topic
      const topic = `regression-consume-batch-${uniqueTestId()}`
      const messages = Array.from({ length: 1000 }, (_, i) => ({
        id: `msg-${i}`,
        data: `batch-consume-${i}`,
      }))
      await kafka.produceMany(topic, messages)

      const measurements = await measureLatencies(
        async () => {
          let count = 0
          for await (const _msg of kafka.consume(topic)) {
            count++
            if (count >= 100) break
          }
        },
        ITERATIONS,
        WARMUP_ITERATIONS
      )

      const result = checkRegression('consume.batch', measurements)
      allResults.push(result)

      console.log(formatRegressionResult(result))

      expect(result.passed).toBe(true)
    })
  })

  // ===========================================================================
  // QUERY OPERATIONS
  // ===========================================================================

  describe('Query Operations', () => {
    it('should not regress on find.unfiltered', async () => {
      // Pre-populate topic
      const topic = `regression-find-unfiltered-${uniqueTestId()}`
      const messages = Array.from({ length: 500 }, (_, i) => ({
        id: `msg-${i}`,
        category: ['a', 'b', 'c', 'd'][i % 4],
        value: Math.random() * 100,
      }))
      await kafka.produceMany(topic, messages)

      const measurements = await measureLatencies(
        async () => {
          const results = []
          for await (const msg of kafka.find(topic)) {
            results.push(msg)
          }
        },
        ITERATIONS,
        WARMUP_ITERATIONS
      )

      const result = checkRegression('find.unfiltered', measurements)
      allResults.push(result)

      console.log(formatRegressionResult(result))

      expect(result.passed).toBe(true)
    })

    it('should not regress on find.filtered', async () => {
      // Pre-populate topic
      const topic = `regression-find-filtered-${uniqueTestId()}`
      const messages = Array.from({ length: 500 }, (_, i) => ({
        id: `msg-${i}`,
        category: i % 5 === 0 ? 'target' : 'other',
        value: Math.random() * 100,
      }))
      await kafka.produceMany(topic, messages)

      const measurements = await measureLatencies(
        async () => {
          const results = []
          for await (const msg of kafka.find(topic, { category: 'target' })) {
            results.push(msg)
          }
        },
        ITERATIONS,
        WARMUP_ITERATIONS
      )

      const result = checkRegression('find.filtered', measurements)
      allResults.push(result)

      console.log(formatRegressionResult(result))

      expect(result.passed).toBe(true)
    })
  })

  // ===========================================================================
  // AGGREGATION OPERATIONS
  // ===========================================================================

  describe('Aggregation Operations', () => {
    it('should not regress on aggregate.simple', async () => {
      // Pre-populate topic
      const topic = `regression-aggregate-simple-${uniqueTestId()}`
      const messages = Array.from({ length: 500 }, (_, i) => ({
        id: `msg-${i}`,
        category: ['electronics', 'clothing', 'food', 'books'][i % 4],
        price: Math.round(Math.random() * 1000) / 10,
      }))
      await kafka.produceMany(topic, messages)

      const measurements = await measureLatencies(
        async () => {
          await kafka.aggregate(topic, [
            { $group: { _id: '$category', count: { $count: {} } } },
          ])
        },
        ITERATIONS,
        WARMUP_ITERATIONS
      )

      const result = checkRegression('aggregate.simple', measurements)
      allResults.push(result)

      console.log(formatRegressionResult(result))

      expect(result.passed).toBe(true)
    })

    it('should not regress on aggregate.complex', async () => {
      // Pre-populate topic
      const topic = `regression-aggregate-complex-${uniqueTestId()}`
      const messages = Array.from({ length: 500 }, (_, i) => ({
        id: `msg-${i}`,
        category: ['electronics', 'clothing', 'food', 'books'][i % 4],
        price: Math.round(Math.random() * 1000) / 10,
        quantity: Math.floor(Math.random() * 10) + 1,
        active: i % 2 === 0,
      }))
      await kafka.produceMany(topic, messages)

      const measurements = await measureLatencies(
        async () => {
          await kafka.aggregate(topic, [
            { $match: { active: true } },
            {
              $group: {
                _id: '$category',
                totalRevenue: { $sum: '$price' },
                avgPrice: { $avg: '$price' },
                count: { $count: {} },
              },
            },
            { $sort: { totalRevenue: -1 } },
          ])
        },
        ITERATIONS,
        WARMUP_ITERATIONS
      )

      const result = checkRegression('aggregate.complex', measurements)
      allResults.push(result)

      console.log(formatRegressionResult(result))

      expect(result.passed).toBe(true)
    })
  })

  // ===========================================================================
  // SUMMARY
  // ===========================================================================

  describe('Regression Summary', () => {
    it('should report overall regression status', () => {
      console.log('\n========== REGRESSION TEST SUMMARY ==========')

      // Print all baselines for reference
      console.log('\nConfigured Baselines:')
      for (const baseline of BASELINES) {
        console.log(
          `  ${baseline.metric}: p50=${baseline.p50Ms}ms p95=${baseline.p95Ms}ms p99=${baseline.p99Ms}ms (threshold: ${baseline.threshold}%)`
        )
      }

      // Print results collected from previous tests
      if (allResults.length > 0) {
        console.log('\nResults:')
        for (const result of allResults) {
          console.log(formatRegressionResult(result))
          console.log('')
        }

        const summary = summarizeRegressions(allResults)
        console.log(`\nTotal: ${summary.passed}/${summary.total} passed`)

        if (!summary.allPassed) {
          console.log(`Failed metrics: ${summary.failedMetrics.join(', ')}`)
        }
      }

      console.log('==============================================\n')

      // This test always passes - it's just for reporting
      expect(true).toBe(true)
    })
  })
})

/**
 * ## How to Update Baselines
 *
 * When performance changes are intentional (new features, optimizations, etc.):
 *
 * ### Step 1: Run Tests and Collect Measurements
 *
 * ```bash
 * npm run test:regression
 * ```
 *
 * Look at the output for current p50/p95/p99 values.
 *
 * ### Step 2: Update regression-detector.ts
 *
 * Edit the BASELINES array:
 *
 * ```typescript
 * export const BASELINES: PerformanceBaseline[] = [
 *   {
 *     metric: 'produce.single',
 *     p50Ms: <new_p50>,   // Add ~10-20% headroom
 *     p95Ms: <new_p95>,
 *     p99Ms: <new_p99>,
 *     threshold: 20,      // Adjust if needed
 *   },
 *   // ... other baselines
 * ]
 * ```
 *
 * ### Step 3: Run Multiple Times
 *
 * Run the tests 3-5 times to ensure values are stable:
 *
 * ```bash
 * for i in {1..5}; do npm run test:regression; done
 * ```
 *
 * ### Step 4: Consider CI Environment
 *
 * CI runners are typically slower than local machines. Add extra headroom:
 * - Local p99: 10ms -> Baseline: 15-20ms
 * - This prevents flaky tests in CI
 *
 * ### Step 5: Document Changes
 *
 * In your commit message, explain:
 * - Why baselines changed
 * - What feature/fix caused the change
 * - Whether the change is acceptable
 *
 * Example commit message:
 * ```
 * perf: update baselines after adding encryption layer
 *
 * The new encryption layer adds ~5ms to produce operations.
 * This is acceptable given the security benefits.
 *
 * Updated baselines:
 * - produce.single: p99 20ms -> 25ms
 * - produce.batch: p99 50ms -> 65ms
 * ```
 */
