import { defineWorkersConfig } from '@cloudflare/vitest-pool-workers/config'

/**
 * Vitest config for unit tests that need workerd/miniflare.
 * Pure unit tests (validators, parsers, etc.) run in vitest.pure.config.ts
 * to avoid hitting workerd's ~1.6GB heap limit.
 */
export default defineWorkersConfig({
  test: {
    include: ['tests/unit/**/*.test.ts', 'tests/client/**/*.test.ts', 'tests/snippets/**/*.test.ts', 'tests/partition/**/*.test.ts', 'tests/share/**/*.test.ts', 'tests/consumer/**/*.test.ts'],
    exclude: [
      // Pure tests run in Node.js via vitest.pure.config.ts
      'tests/unit/filter-utils.test.ts',
      'tests/unit/filter-validator.test.ts',
      'tests/unit/request-validators.test.ts',
      'tests/unit/pipeline-validator.test.ts',
      'tests/unit/validation.test.ts',
      'tests/unit/type-guards.test.ts',
      'tests/unit/consumer-group-validation.test.ts',
      'tests/unit/serde.test.ts',
      'tests/unit/bigint-serialization.test.ts',
      'tests/unit/compression.test.ts',
      'tests/unit/branded-types.test.ts',
      'tests/unit/topic-patterns.test.ts',
      'tests/unit/errors.test.ts',
      'tests/unit/utils.test.ts',
      'tests/unit/dlq.test.ts',
      'tests/unit/observability.test.ts',
      'tests/unit/retry.test.ts',
      'tests/unit/timeout-config.test.ts',
      'tests/unit/wire-protocol/kafka-parser.test.ts',
      'tests/unit/wire-protocol/translator.test.ts',
      'tests/unit/wire-protocol/connection-pool.test.ts',
      'tests/unit/partitioner.test.ts',
      'tests/unit/aggregation-advanced.test.ts',
      'tests/unit/predicate-pushdown-advanced.test.ts',
      'tests/unit/api-versioning.test.ts',
      'tests/unit/pipeline-exhaustiveness.test.ts',
      'tests/unit/webhook-payload-size.test.ts',
      'tests/consumer/batch-commit.test.ts',
      'tests/client/produce-coalescer.test.ts',
    ],
    // Limit parallelism to prevent RAM exhaustion
    maxConcurrency: 1,
    fileParallelism: false,
    isolate: true,
    // Reduce teardown timeout to avoid hanging on cleanup
    teardownTimeout: 5000,
    poolOptions: {
      workers: {
        singleWorker: true,
        wrangler: { configPath: './wrangler.test.toml' },
        miniflare: {
          compatibilityDate: '2025-01-29',
          compatibilityFlags: ['nodejs_compat'],
        },
        // Disable isolated storage to prevent SQLite journal file cleanup issues
        // See: https://github.com/cloudflare/workers-sdk/issues/5629
        isolatedStorage: false,
      },
    },
  },
})
