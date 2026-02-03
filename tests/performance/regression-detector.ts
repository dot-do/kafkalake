/**
 * Performance Regression Detection for KafkaLake
 *
 * This module provides tools for detecting performance regressions by comparing
 * current measurements against established baselines. It tracks latency percentiles
 * (p50, p95, p99) and fails tests when regression exceeds configurable thresholds.
 *
 * ## How to Update Baselines
 *
 * When intentional changes affect performance (e.g., adding new features that
 * increase latency, or optimizations that improve it), update the baselines:
 *
 * 1. Run the regression tests to see current measurements:
 *    ```bash
 *    npm run test:regression
 *    ```
 *
 * 2. Update the BASELINES array in this file with new values based on:
 *    - Multiple runs on representative hardware
 *    - CI environment performance (typically slower than local)
 *    - Add 10-20% headroom for environmental variance
 *
 * 3. Document the reason for baseline changes in your commit message.
 *
 * ## Adding New Baselines
 *
 * To track a new operation:
 * 1. Add a new entry to BASELINES with conservative p50/p95/p99 values
 * 2. Add corresponding test in regression.test.ts that calls checkRegression()
 * 3. Run tests multiple times to validate thresholds are appropriate
 */

/**
 * Performance baseline definition for a specific operation.
 * All latency values are in milliseconds.
 */
export interface PerformanceBaseline {
  /** Unique identifier for this metric (e.g., 'produce.single', 'find.filtered') */
  metric: string
  /** 50th percentile latency in milliseconds */
  p50Ms: number
  /** 95th percentile latency in milliseconds */
  p95Ms: number
  /** 99th percentile latency in milliseconds */
  p99Ms: number
  /** Maximum allowed regression percentage (e.g., 20 = 20% regression allowed) */
  threshold: number
}

/**
 * Result of comparing current performance against a baseline.
 */
export interface RegressionResult {
  /** The metric being checked */
  metric: string
  /** The baseline p99 value in milliseconds */
  baseline: number
  /** The current measured p99 value in milliseconds */
  current: number
  /** Regression percentage (positive = slower, negative = faster) */
  regressionPercent: number
  /** Whether the test passed (regression within threshold) */
  passed: boolean
  /** All percentile stats from the measurements */
  stats: LatencyStats
}

/**
 * Latency statistics from a set of measurements.
 */
export interface LatencyStats {
  p50: number
  p95: number
  p99: number
  min: number
  max: number
  avg: number
}

/**
 * Default performance baselines for core KafkaLake operations.
 *
 * These values are conservative baselines suitable for CI environments.
 * Local development machines may see significantly better performance.
 *
 * Baseline philosophy:
 * - p50: Typical operation latency
 * - p95: Expected latency under moderate load
 * - p99: Maximum acceptable latency (used for regression detection)
 * - threshold: Allowable regression before failure
 */
export const BASELINES: PerformanceBaseline[] = [
  // Core produce operations
  {
    metric: 'produce.single',
    p50Ms: 5,
    p95Ms: 10,
    p99Ms: 20,
    threshold: 20, // 20% regression allowed
  },
  {
    metric: 'produce.batch',
    p50Ms: 10,
    p95Ms: 25,
    p99Ms: 50,
    threshold: 20,
  },

  // Core consume operations
  {
    metric: 'consume.single',
    p50Ms: 5,
    p95Ms: 10,
    p99Ms: 20,
    threshold: 20,
  },
  {
    metric: 'consume.batch',
    p50Ms: 15,
    p95Ms: 30,
    p99Ms: 50,
    threshold: 20,
  },

  // Query operations
  {
    metric: 'find.unfiltered',
    p50Ms: 15,
    p95Ms: 35,
    p99Ms: 75,
    threshold: 25, // queries have more variance
  },
  {
    metric: 'find.filtered',
    p50Ms: 20,
    p95Ms: 50,
    p99Ms: 100,
    threshold: 25,
  },

  // Aggregation operations
  {
    metric: 'aggregate.simple',
    p50Ms: 30,
    p95Ms: 75,
    p99Ms: 150,
    threshold: 30, // complex operations have more variance
  },
  {
    metric: 'aggregate.complex',
    p50Ms: 50,
    p95Ms: 125,
    p99Ms: 250,
    threshold: 30,
  },
]

/**
 * Get a baseline by metric name.
 *
 * @param metric - The metric identifier
 * @returns The baseline, or undefined if not found
 */
export function getBaseline(metric: string): PerformanceBaseline | undefined {
  return BASELINES.find((b) => b.metric === metric)
}

/**
 * Calculate latency percentiles from a set of measurements.
 *
 * @param measurements - Array of latency measurements in milliseconds
 * @returns Latency statistics including percentiles
 */
export function calculateStats(measurements: number[]): LatencyStats {
  if (measurements.length === 0) {
    return { p50: 0, p95: 0, p99: 0, min: 0, max: 0, avg: 0 }
  }

  const sorted = [...measurements].sort((a, b) => a - b)
  const sum = sorted.reduce((acc, val) => acc + val, 0)

  const percentile = (p: number): number => {
    const index = Math.ceil((p / 100) * sorted.length) - 1
    const result = sorted[Math.max(0, index)]
    return result ?? 0
  }

  return {
    p50: percentile(50),
    p95: percentile(95),
    p99: percentile(99),
    min: sorted[0] ?? 0,
    max: sorted[sorted.length - 1] ?? 0,
    avg: sum / sorted.length,
  }
}

/**
 * Check for performance regression by comparing measurements against a baseline.
 *
 * The comparison uses p99 latency as the primary metric. A regression is detected
 * when current p99 exceeds baseline p99 by more than the threshold percentage.
 *
 * @param metric - The metric identifier (must exist in BASELINES)
 * @param measurements - Array of latency measurements in milliseconds
 * @returns RegressionResult with comparison details
 * @throws Error if the metric is not found in BASELINES
 *
 * @example
 * ```typescript
 * const measurements = await measureOperation(100)
 * const result = checkRegression('produce.single', measurements)
 *
 * if (!result.passed) {
 *   console.log(`Regression detected: ${result.regressionPercent.toFixed(1)}%`)
 * }
 * ```
 */
export function checkRegression(
  metric: string,
  measurements: number[]
): RegressionResult {
  const baseline = getBaseline(metric)
  if (!baseline) {
    throw new Error(
      `No baseline found for metric: ${metric}. ` +
      `Available metrics: ${BASELINES.map((b) => b.metric).join(', ')}`
    )
  }

  const stats = calculateStats(measurements)
  const regressionPercent = ((stats.p99 - baseline.p99Ms) / baseline.p99Ms) * 100
  const passed = regressionPercent <= baseline.threshold

  return {
    metric,
    baseline: baseline.p99Ms,
    current: stats.p99,
    regressionPercent,
    passed,
    stats,
  }
}

/**
 * Format a regression result as a human-readable string.
 *
 * @param result - The regression result to format
 * @returns Formatted string with details
 */
export function formatRegressionResult(result: RegressionResult): string {
  const status = result.passed ? 'PASS' : 'FAIL'
  const direction = result.regressionPercent > 0 ? '+' : ''
  const baseline = getBaseline(result.metric)
  const thresholdInfo = baseline ? ` (threshold: ${baseline.threshold}%)` : ''

  return [
    `[${status}] ${result.metric}`,
    `  Baseline p99: ${result.baseline.toFixed(2)}ms`,
    `  Current  p99: ${result.current.toFixed(2)}ms`,
    `  Change:       ${direction}${result.regressionPercent.toFixed(1)}%${thresholdInfo}`,
    `  Stats:        p50=${result.stats.p50.toFixed(2)}ms p95=${result.stats.p95.toFixed(2)}ms p99=${result.stats.p99.toFixed(2)}ms`,
  ].join('\n')
}

/**
 * Run multiple measurements of an async operation with warmup.
 *
 * @param operation - The async operation to measure
 * @param iterations - Number of iterations to run (after warmup)
 * @param warmupIterations - Number of warmup iterations (default: 5)
 * @returns Array of latency measurements in milliseconds
 */
export async function measureLatencies(
  operation: () => Promise<void>,
  iterations: number,
  warmupIterations = 5
): Promise<number[]> {
  // Warmup phase - discard these timings
  for (let i = 0; i < warmupIterations; i++) {
    await operation()
  }

  // Measurement phase
  const measurements: number[] = []
  for (let i = 0; i < iterations; i++) {
    const start = performance.now()
    await operation()
    const end = performance.now()
    measurements.push(end - start)
  }

  return measurements
}

/**
 * Run multiple measurements of a sync operation with warmup.
 *
 * @param operation - The sync operation to measure
 * @param iterations - Number of iterations to run (after warmup)
 * @param warmupIterations - Number of warmup iterations (default: 5)
 * @returns Array of latency measurements in milliseconds
 */
export function measureLatenciesSync(
  operation: () => void,
  iterations: number,
  warmupIterations = 5
): number[] {
  // Warmup phase
  for (let i = 0; i < warmupIterations; i++) {
    operation()
  }

  // Measurement phase
  const measurements: number[] = []
  for (let i = 0; i < iterations; i++) {
    const start = performance.now()
    operation()
    const end = performance.now()
    measurements.push(end - start)
  }

  return measurements
}

/**
 * Check multiple regressions and return a summary.
 *
 * @param results - Array of regression results
 * @returns Summary object with pass/fail counts and overall status
 */
export function summarizeRegressions(results: RegressionResult[]): {
  passed: number
  failed: number
  total: number
  allPassed: boolean
  failedMetrics: string[]
} {
  const passed = results.filter((r) => r.passed).length
  const failed = results.length - passed
  const failedMetrics = results.filter((r) => !r.passed).map((r) => r.metric)

  return {
    passed,
    failed,
    total: results.length,
    allPassed: failed === 0,
    failedMetrics,
  }
}
