import { defineConfig } from 'vitest/config'

/**
 * Vitest config for pure unit tests that don't need workerd/miniflare.
 * These tests run in Node.js and include:
 * - Validators and type guards
 * - Serialization/deserialization
 * - Protocol parsing
 * - Error handling
 * - Pure utility functions
 *
 * Running in Node.js avoids the workerd ~1.6GB heap limit.
 */
export default defineConfig({
  test: {
    include: [
      // Pure validation/parsing tests
      'tests/unit/filter-utils.test.ts',
      'tests/unit/filter-validator.test.ts',
      'tests/unit/request-validators.test.ts',
      'tests/unit/pipeline-validator.test.ts',
      'tests/unit/validation.test.ts',
      'tests/unit/type-guards.test.ts',
      'tests/unit/consumer-group-validation.test.ts',

      // Serialization tests
      'tests/unit/serde.test.ts',
      'tests/unit/bigint-serialization.test.ts',
      'tests/unit/compression.test.ts',
      // Note: cdc-format.test.ts needs workerd for BigInt handling

      // Type/brand tests
      'tests/unit/branded-types.test.ts',
      'tests/unit/topic-patterns.test.ts',

      // Error/utility tests
      'tests/unit/errors.test.ts',
      'tests/unit/utils.test.ts',
      'tests/unit/dlq.test.ts',
      'tests/unit/observability.test.ts',
      // Note: logging.test.ts needs workerd for console capture
      'tests/unit/retry.test.ts',
      'tests/unit/timeout-config.test.ts',

      // Protocol parsing tests
      'tests/unit/wire-protocol/kafka-parser.test.ts',
      'tests/unit/wire-protocol/translator.test.ts',
      'tests/unit/wire-protocol/connection-pool.test.ts',
      // Note: tcp-server.test.ts has timing-sensitive tests that need workerd

      // Pure algorithm tests
      'tests/unit/partitioner.test.ts',
      // Note: aggregation.test.ts needs workerd for BigInt handling
      'tests/unit/aggregation-advanced.test.ts',
      'tests/unit/predicate-pushdown-advanced.test.ts',
      'tests/unit/api-versioning.test.ts',
      'tests/unit/pipeline-exhaustiveness.test.ts',

      // Config tests
      'tests/unit/webhook-payload-size.test.ts',
      // Note: webhook-secret-validation.test.ts needs workerd crypto

      // Batch commit (pure logic)
      'tests/consumer/batch-commit.test.ts',

      // Coalescer tests
      'tests/client/produce-coalescer.test.ts',
    ],
    environment: 'node',
  },
})
