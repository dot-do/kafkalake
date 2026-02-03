/**
 * Predicate Pushdown Performance Comparison Tests
 *
 * Compares the performance of different filter strategies in KafkaLake:
 *
 * 1. **Pushdown-eligible filters** - Simple equality and range filters on value
 *    fields that, when backed by Parquet storage, can leverage column statistics
 *    and row group skipping. In local in-memory mode, these are still the fastest
 *    filter path due to simple comparisons.
 *
 * 2. **Post-filter (non-pushdown) queries** - Complex filters using operators
 *    like $regex, $in with many values, or deeply nested conditions that cannot
 *    benefit from Parquet statistics and must evaluate every row.
 *
 * 3. **Skip/limit optimization** - Using skip/limit options to avoid scanning
 *    the entire dataset, simulating the effect of offset-based pushdown.
 *
 * These benchmarks document the relative cost of different filter strategies
 * and serve as regression detection for query performance.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'
import type { KafkaLakeMessage } from '../../src/types.js'

// Conservative thresholds for CI environments
const THRESHOLDS = {
  // Simple equality filter on 5000 messages
  EQUALITY_FILTER_5000_MS: 2000,
  // Complex multi-condition filter on 5000 messages
  COMPLEX_FILTER_5000_MS: 3000,
  // Regex filter on 5000 messages (most expensive)
  REGEX_FILTER_5000_MS: 5000,
  // Skip/limit scan on 5000 messages
  SKIP_LIMIT_5000_MS: 500,
}

/**
 * Helper to measure execution time
 */
async function measureTime<T>(fn: () => Promise<T>): Promise<{ result: T; durationMs: number }> {
  const start = performance.now()
  const result = await fn()
  const end = performance.now()
  return { result, durationMs: end - start }
}

/**
 * Measure latency percentiles by running a function multiple times.
 */
interface LatencyStats {
  p50: number
  p95: number
  p99: number
  min: number
  max: number
  avg: number
}

async function measureLatencies(
  fn: () => Promise<void>,
  iterations: number,
  warmupIterations = 3,
): Promise<LatencyStats> {
  for (let i = 0; i < warmupIterations; i++) {
    await fn()
  }

  const latencies: number[] = []

  for (let i = 0; i < iterations; i++) {
    const start = performance.now()
    await fn()
    const end = performance.now()
    latencies.push(end - start)
  }

  latencies.sort((a, b) => a - b)

  const sum = latencies.reduce((acc, val) => acc + val, 0)
  const percentile = (p: number) => {
    const index = Math.ceil((p / 100) * latencies.length) - 1
    return latencies[Math.max(0, index)]
  }

  return {
    p50: percentile(50),
    p95: percentile(95),
    p99: percentile(99),
    min: latencies[0],
    max: latencies[latencies.length - 1],
    avg: sum / latencies.length,
  }
}

function formatLatencyStats(label: string, stats: LatencyStats): string {
  return [
    `${label}:`,
    `  min=${stats.min.toFixed(3)}ms  avg=${stats.avg.toFixed(3)}ms  max=${stats.max.toFixed(3)}ms`,
    `  p50=${stats.p50.toFixed(3)}ms  p95=${stats.p95.toFixed(3)}ms  p99=${stats.p99.toFixed(3)}ms`,
  ].join('\n')
}

describe('Predicate Pushdown Performance Comparison', () => {
  let kafka: LocalKafkaLake

  beforeEach(() => {
    LocalStorage.clearAllInstances()
    kafka = new LocalKafkaLake({ persist: false })
  })

  afterEach(() => {
    LocalStorage.clearAllInstances()
  })

  // ===========================================================================
  // 1. PUSHDOWN-ELIGIBLE vs NON-PUSHDOWN FILTER COMPARISON
  // ===========================================================================

  describe('Pushdown-Eligible vs Non-Pushdown Filter Throughput', () => {
    beforeEach(async () => {
      // Produce 5000 messages with varied data
      for (let batch = 0; batch < 50; batch++) {
        const messages = Array.from({ length: 100 }, (_, i) => ({
          index: batch * 100 + i,
          category: ['electronics', 'clothing', 'food', 'books', 'toys'][i % 5],
          action: i % 10 === 0 ? 'purchase' : 'click',
          region: ['us-east', 'us-west', 'eu-central', 'ap-south'][i % 4],
          amount: Math.round(Math.random() * 1000) / 10,
          tags: [`tag-${i % 20}`, `group-${i % 5}`],
          email: `user${batch * 100 + i}@example.com`,
          timestamp: Date.now(),
        }))
        await kafka.produceMany('pushdown-perf', messages)
      }
    })

    it('should benchmark find() with simple equality filter (pushdown-eligible)', async () => {
      const results: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        // Simple equality: pushdown-eligible in Parquet (column statistics)
        for await (const msg of kafka.find('pushdown-perf', { category: 'electronics' })) {
          results.push(msg)
        }
      })

      console.log(`Simple equality filter (1000 of 5000): ${durationMs.toFixed(2)}ms`)
      console.log(`  Results: ${results.length}`)
      console.log(`  Throughput: ${(results.length / (durationMs / 1000)).toFixed(0)} msgs/sec`)

      expect(durationMs).toBeLessThan(THRESHOLDS.EQUALITY_FILTER_5000_MS)
      expect(results.length).toBe(1000)
    })

    it('should benchmark find() with $regex filter (non-pushdown)', async () => {
      const results: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        // Regex: cannot be pushed down, must evaluate every row
        for await (const msg of kafka.find('pushdown-perf', {
          email: { $regex: '^user[0-4]\\d{2}@' },
        })) {
          results.push(msg)
        }
      })

      console.log(`Regex filter (non-pushdown): ${durationMs.toFixed(2)}ms`)
      console.log(`  Results: ${results.length}`)

      expect(durationMs).toBeLessThan(THRESHOLDS.REGEX_FILTER_5000_MS)
      expect(results.length).toBeGreaterThan(0)
    })

    it('should benchmark find() with multi-condition filter (partially pushable)', async () => {
      const results: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        // Multiple conditions: equality is pushdown-eligible, range requires scan
        for await (const msg of kafka.find('pushdown-perf', {
          category: 'electronics',
          amount: { $gte: 50 },
        })) {
          results.push(msg)
        }
      })

      console.log(`Multi-condition filter (equality + range): ${durationMs.toFixed(2)}ms`)
      console.log(`  Results: ${results.length}`)

      expect(durationMs).toBeLessThan(THRESHOLDS.COMPLEX_FILTER_5000_MS)
      expect(results.length).toBeGreaterThan(0)
    })

    it('should benchmark find() with $in filter (non-pushdown)', async () => {
      const results: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        // $in with multiple values: harder to push down than simple equality
        for await (const msg of kafka.find('pushdown-perf', {
          category: { $in: ['electronics', 'food'] },
        })) {
          results.push(msg)
        }
      })

      console.log(`$in filter (2 values, ~2000 of 5000): ${durationMs.toFixed(2)}ms`)
      console.log(`  Results: ${results.length}`)

      expect(durationMs).toBeLessThan(THRESHOLDS.COMPLEX_FILTER_5000_MS)
      expect(results.length).toBe(2000)
    })

    it('should benchmark find() with skip/limit (offset-based pushdown)', async () => {
      const results: KafkaLakeMessage[] = []

      const { durationMs } = await measureTime(async () => {
        // skip/limit avoids full scan -- analogous to offset-based pushdown
        for await (const msg of kafka.find('pushdown-perf', {}, { skip: 2000, limit: 1000 })) {
          results.push(msg)
        }
      })

      console.log(`Skip/limit (offset-based, 1000 of 5000): ${durationMs.toFixed(2)}ms`)
      console.log(`  Results: ${results.length}`)

      expect(durationMs).toBeLessThan(THRESHOLDS.SKIP_LIMIT_5000_MS)
      expect(results.length).toBe(1000)
    })

    it('should compare all filter strategies side by side', async () => {
      // No filter baseline
      const noFilter = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('pushdown-perf')) {
          count++
        }
        return count
      })

      // Simple equality (pushdown-eligible)
      const equalityFilter = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('pushdown-perf', { category: 'electronics' })) {
          count++
        }
        return count
      })

      // Range filter (pushdown-eligible)
      const rangeFilter = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('pushdown-perf', { amount: { $gte: 50 } })) {
          count++
        }
        return count
      })

      // $in filter (non-pushdown)
      const inFilter = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('pushdown-perf', {
          category: { $in: ['electronics', 'food', 'toys'] },
        })) {
          count++
        }
        return count
      })

      // $regex filter (non-pushdown)
      const regexFilter = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('pushdown-perf', {
          email: { $regex: '@example\\.com$' },
        })) {
          count++
        }
        return count
      })

      // Multi-condition (partially pushable)
      const multiFilter = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('pushdown-perf', {
          category: 'electronics',
          action: 'purchase',
          amount: { $gte: 25 },
        })) {
          count++
        }
        return count
      })

      // Skip/limit (offset pushdown simulation)
      const skipLimit = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('pushdown-perf', {}, { skip: 2000, limit: 1000 })) {
          count++
        }
        return count
      })

      console.log('\n========== FILTER STRATEGY COMPARISON (5000 messages) ==========')
      console.log(`No filter (baseline):          ${noFilter.durationMs.toFixed(2)}ms (${noFilter.result} results)`)
      console.log(`Simple equality (pushdown):    ${equalityFilter.durationMs.toFixed(2)}ms (${equalityFilter.result} results)`)
      console.log(`Range $gte (pushdown):         ${rangeFilter.durationMs.toFixed(2)}ms (${rangeFilter.result} results)`)
      console.log(`$in 3 values (non-pushdown):   ${inFilter.durationMs.toFixed(2)}ms (${inFilter.result} results)`)
      console.log(`$regex (non-pushdown):         ${regexFilter.durationMs.toFixed(2)}ms (${regexFilter.result} results)`)
      console.log(`Multi-condition (mixed):       ${multiFilter.durationMs.toFixed(2)}ms (${multiFilter.result} results)`)
      console.log(`Skip/limit (offset pushdown):  ${skipLimit.durationMs.toFixed(2)}ms (${skipLimit.result} results)`)
      console.log('')
      if (noFilter.durationMs > 0) {
        console.log('Relative to baseline:')
        console.log(`  Equality:    ${(equalityFilter.durationMs / noFilter.durationMs).toFixed(3)}x`)
        console.log(`  Range:       ${(rangeFilter.durationMs / noFilter.durationMs).toFixed(3)}x`)
        console.log(`  $in:         ${(inFilter.durationMs / noFilter.durationMs).toFixed(3)}x`)
        console.log(`  $regex:      ${(regexFilter.durationMs / noFilter.durationMs).toFixed(3)}x`)
        console.log(`  Multi:       ${(multiFilter.durationMs / noFilter.durationMs).toFixed(3)}x`)
        console.log(`  Skip/limit:  ${(skipLimit.durationMs / noFilter.durationMs).toFixed(3)}x`)
      }
      console.log('================================================================\n')

      expect(noFilter.result).toBe(5000)
      expect(equalityFilter.result).toBe(1000)
      expect(skipLimit.result).toBe(1000)
    })
  })

  // ===========================================================================
  // 2. LATENCY PERCENTILE COMPARISON
  // ===========================================================================

  describe('Pushdown vs Non-Pushdown Latency Percentiles', () => {
    beforeEach(async () => {
      // Produce 2000 messages for latency tests
      for (let batch = 0; batch < 20; batch++) {
        const messages = Array.from({ length: 100 }, (_, i) => ({
          index: batch * 100 + i,
          category: ['electronics', 'clothing', 'food', 'books'][i % 4],
          status: i % 3 === 0 ? 'active' : 'inactive',
          email: `user${batch * 100 + i}@test.com`,
          value: Math.random() * 100,
        }))
        await kafka.produceMany('pushdown-latency', messages)
      }
    })

    it('should measure simple equality filter latency percentiles', async () => {
      const iterations = 50

      const stats = await measureLatencies(async () => {
        for await (const _msg of kafka.find('pushdown-latency', {
          category: 'electronics',
        })) {
          // iterate all matching messages
        }
      }, iterations)

      console.log(formatLatencyStats('Simple equality (pushdown-eligible, 500 of 2000)', stats))

      expect(stats.min).toBeLessThanOrEqual(stats.p50)
      expect(stats.p50).toBeLessThanOrEqual(stats.p95)
      expect(stats.p95).toBeLessThanOrEqual(stats.p99)
      expect(stats.p99).toBeLessThanOrEqual(stats.max)
    })

    it('should measure $regex filter latency percentiles', async () => {
      const iterations = 50

      const stats = await measureLatencies(async () => {
        for await (const _msg of kafka.find('pushdown-latency', {
          email: { $regex: '^user1\\d{2}@' },
        })) {
          // iterate all matching messages
        }
      }, iterations)

      console.log(formatLatencyStats('Regex filter (non-pushdown, partial match of 2000)', stats))

      expect(stats.min).toBeLessThanOrEqual(stats.p50)
      expect(stats.p50).toBeLessThanOrEqual(stats.p95)
      expect(stats.p95).toBeLessThanOrEqual(stats.p99)
      expect(stats.p99).toBeLessThanOrEqual(stats.max)
    })

    it('should measure multi-condition filter latency percentiles', async () => {
      const iterations = 50

      const stats = await measureLatencies(async () => {
        for await (const _msg of kafka.find('pushdown-latency', {
          category: 'electronics',
          status: 'active',
        })) {
          // iterate matching messages
        }
      }, iterations)

      console.log(formatLatencyStats('Multi-condition filter (2 equality checks)', stats))

      expect(stats.min).toBeLessThanOrEqual(stats.p50)
      expect(stats.p50).toBeLessThanOrEqual(stats.p95)
      expect(stats.p95).toBeLessThanOrEqual(stats.p99)
      expect(stats.p99).toBeLessThanOrEqual(stats.max)
    })

    it('should produce latency comparison report', async () => {
      const iterations = 30

      // No filter
      const baselineStats = await measureLatencies(async () => {
        for await (const _msg of kafka.find('pushdown-latency')) {
          // iterate
        }
      }, iterations)

      // Simple equality (pushdown-eligible)
      const equalityStats = await measureLatencies(async () => {
        for await (const _msg of kafka.find('pushdown-latency', {
          category: 'electronics',
        })) {
          // iterate
        }
      }, iterations)

      // Range comparison (pushdown-eligible)
      const rangeStats = await measureLatencies(async () => {
        for await (const _msg of kafka.find('pushdown-latency', {
          value: { $gte: 50 },
        })) {
          // iterate
        }
      }, iterations)

      // Regex (non-pushdown)
      const regexStats = await measureLatencies(async () => {
        for await (const _msg of kafka.find('pushdown-latency', {
          email: { $regex: '@test\\.com$' },
        })) {
          // iterate
        }
      }, iterations)

      // Skip/limit
      const skipLimitStats = await measureLatencies(async () => {
        for await (const _msg of kafka.find('pushdown-latency', {}, { skip: 500, limit: 500 })) {
          // iterate
        }
      }, iterations)

      console.log('\n========== LATENCY PERCENTILE COMPARISON ==========')
      console.log(formatLatencyStats('Baseline (no filter, all 2000)', baselineStats))
      console.log(formatLatencyStats('Equality (pushdown, 500 of 2000)', equalityStats))
      console.log(formatLatencyStats('Range $gte (pushdown, ~1000)', rangeStats))
      console.log(formatLatencyStats('Regex (non-pushdown, ~2000)', regexStats))
      console.log(formatLatencyStats('Skip/limit (500 of 2000)', skipLimitStats))
      console.log('')
      console.log('Avg latency ratios (vs baseline):')
      if (baselineStats.avg > 0) {
        console.log(`  Equality:    ${(equalityStats.avg / baselineStats.avg).toFixed(3)}x`)
        console.log(`  Range:       ${(rangeStats.avg / baselineStats.avg).toFixed(3)}x`)
        console.log(`  Regex:       ${(regexStats.avg / baselineStats.avg).toFixed(3)}x`)
        console.log(`  Skip/limit:  ${(skipLimitStats.avg / baselineStats.avg).toFixed(3)}x`)
      }
      console.log('====================================================\n')

      // All stats should have valid percentile ordering
      for (const stats of [baselineStats, equalityStats, rangeStats, regexStats, skipLimitStats]) {
        expect(stats.min).toBeLessThanOrEqual(stats.p50)
        expect(stats.p50).toBeLessThanOrEqual(stats.p95)
        expect(stats.p95).toBeLessThanOrEqual(stats.p99)
        expect(stats.p99).toBeLessThanOrEqual(stats.max)
        expect(stats.avg).toBeGreaterThanOrEqual(0)
      }
    })
  })

  // ===========================================================================
  // 3. SCALING BEHAVIOR
  // ===========================================================================

  describe('Scaling: Filter Strategy Performance at Different Dataset Sizes', () => {
    it('should compare filter strategies scaling across dataset sizes', async () => {
      const sizes = [500, 1000, 2000, 5000]
      const report: Array<{
        size: number
        equalityMs: number
        equalityCount: number
        regexMs: number
        regexCount: number
        skipLimitMs: number
        skipLimitCount: number
      }> = []

      for (const size of sizes) {
        // Fresh instance for each size
        LocalStorage.clearAllInstances()
        const kl = new LocalKafkaLake({ persist: false })

        // Produce messages
        const batchSize = 100
        for (let batch = 0; batch < size / batchSize; batch++) {
          const messages = Array.from({ length: batchSize }, (_, i) => ({
            index: batch * batchSize + i,
            category: ['A', 'B', 'C', 'D', 'E'][i % 5],
            email: `user${batch * batchSize + i}@example.com`,
            value: Math.random() * 100,
          }))
          await kl.produceMany('scale-test', messages)
        }

        const targetCount = Math.floor(size * 0.2) // 20% of rows

        // Equality filter (pushdown-eligible): category 'A' = 20%
        const equality = await measureTime(async () => {
          let count = 0
          for await (const _msg of kl.find('scale-test', { category: 'A' })) {
            count++
          }
          return count
        })

        // Regex filter (non-pushdown)
        const regex = await measureTime(async () => {
          let count = 0
          for await (const _msg of kl.find('scale-test', {
            email: { $regex: '@example\\.com$' },
          })) {
            count++
          }
          return count
        })

        // Skip/limit (offset pushdown)
        const skipLimit = await measureTime(async () => {
          let count = 0
          for await (const _msg of kl.find('scale-test', {}, { limit: targetCount })) {
            count++
          }
          return count
        })

        report.push({
          size,
          equalityMs: equality.durationMs,
          equalityCount: equality.result,
          regexMs: regex.durationMs,
          regexCount: regex.result,
          skipLimitMs: skipLimit.durationMs,
          skipLimitCount: skipLimit.result,
        })
      }

      console.log('\n========== SCALING COMPARISON ==========')
      console.log('Size   | Equality (ms) | Regex (ms)    | Skip/Limit (ms) | Regex/Equality')
      console.log('-------|---------------|---------------|-----------------|---------------')
      for (const r of report) {
        const ratio = r.equalityMs > 0 ? (r.regexMs / r.equalityMs).toFixed(2) : 'N/A'
        console.log(
          `${String(r.size).padStart(6)} | ${r.equalityMs.toFixed(2).padStart(13)} | ${r.regexMs.toFixed(2).padStart(13)} | ${r.skipLimitMs.toFixed(2).padStart(15)} | ${ratio}`,
        )
      }
      console.log('=========================================\n')

      // Verify all queries returned expected results
      for (const r of report) {
        expect(r.equalityCount).toBe(Math.floor(r.size * 0.2))
        expect(r.regexCount).toBe(r.size) // all emails match
        expect(r.skipLimitCount).toBe(Math.floor(r.size * 0.2))
      }
    })
  })

  // ===========================================================================
  // 4. SELECTIVITY IMPACT
  // ===========================================================================

  describe('Selectivity Impact on Filter Performance', () => {
    beforeEach(async () => {
      // Produce 3000 messages
      for (let batch = 0; batch < 30; batch++) {
        const messages = Array.from({ length: 100 }, (_, i) => ({
          index: batch * 100 + i,
          type: ['pageview', 'click', 'purchase', 'signup'][i % 4],
          region: ['us', 'eu', 'asia'][i % 3],
          amount: (i % 100) + 1,
        }))
        await kafka.produceMany('selectivity-perf', messages)
      }
    })

    it('should benchmark high-selectivity vs low-selectivity filters', async () => {
      // High selectivity (few matches): purchase + asia = ~1/12 = ~8.3%
      const highSelectivity = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('selectivity-perf', {
          type: 'purchase',
          region: 'asia',
        })) {
          count++
        }
        return count
      })

      // Medium selectivity: single equality = 25%
      const medSelectivity = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('selectivity-perf', {
          type: 'click',
        })) {
          count++
        }
        return count
      })

      // Low selectivity (most match): $ne excludes 25%
      const lowSelectivity = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('selectivity-perf', {
          type: { $ne: 'purchase' },
        })) {
          count++
        }
        return count
      })

      // No filter baseline
      const baseline = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('selectivity-perf')) {
          count++
        }
        return count
      })

      console.log('\n========== SELECTIVITY IMPACT ==========')
      console.log(`No filter (baseline):               ${baseline.durationMs.toFixed(2)}ms (${baseline.result} results)`)
      console.log(`High selectivity (~8%, 2 conditions): ${highSelectivity.durationMs.toFixed(2)}ms (${highSelectivity.result} results)`)
      console.log(`Medium selectivity (~25%, equality):  ${medSelectivity.durationMs.toFixed(2)}ms (${medSelectivity.result} results)`)
      console.log(`Low selectivity (~75%, $ne):          ${lowSelectivity.durationMs.toFixed(2)}ms (${lowSelectivity.result} results)`)
      console.log('=========================================\n')

      expect(baseline.result).toBe(3000)
      expect(highSelectivity.result).toBeGreaterThan(0)
      expect(medSelectivity.result).toBe(750)
      expect(lowSelectivity.result).toBe(2250)
      // High selectivity should return fewer results
      expect(highSelectivity.result).toBeLessThan(medSelectivity.result)
      expect(medSelectivity.result).toBeLessThan(lowSelectivity.result)
    })

    it('should compare pushdown-eligible vs non-pushdown at same selectivity', async () => {
      // Both return ~25% of rows but use different filter strategies

      // Pushdown-eligible: simple equality (can use column statistics)
      const pushdownEligible = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('selectivity-perf', { type: 'click' })) {
          count++
        }
        return count
      })

      // Non-pushdown: $in with values that match same proportion
      const nonPushdown = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('selectivity-perf', {
          type: { $in: ['click'] },
        })) {
          count++
        }
        return count
      })

      // Non-pushdown: comparison on numeric field (~25% match)
      const rangeFilter = await measureTime(async () => {
        let count = 0
        for await (const _msg of kafka.find('selectivity-perf', {
          amount: { $lte: 25 },
        })) {
          count++
        }
        return count
      })

      console.log('\n========== SAME SELECTIVITY, DIFFERENT STRATEGIES ==========')
      console.log(`Equality (pushdown-eligible):  ${pushdownEligible.durationMs.toFixed(2)}ms (${pushdownEligible.result} results)`)
      console.log(`$in single val (non-pushdown): ${nonPushdown.durationMs.toFixed(2)}ms (${nonPushdown.result} results)`)
      console.log(`Range $lte (pushdown-eligible): ${rangeFilter.durationMs.toFixed(2)}ms (${rangeFilter.result} results)`)
      console.log('=============================================================\n')

      // Both equality-style filters should return the same count
      expect(pushdownEligible.result).toBe(750)
      expect(nonPushdown.result).toBe(750)
      expect(rangeFilter.result).toBeGreaterThan(0)
    })
  })
})
