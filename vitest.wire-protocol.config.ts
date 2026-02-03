/**
 * Vitest configuration for wire protocol tests
 *
 * These tests run against KafkaLake's KafkaJS compatibility layer
 * to verify wire protocol proxy behavior. They use Node.js (not Workers)
 * to allow KafkaJS client usage.
 */

import { defineConfig } from 'vitest/config'

export default defineConfig({
  resolve: {
    alias: {
      'hyparquet': '@dotdo/hyparquet',
      'hyparquet-writer': '@dotdo/hyparquet-writer',
    },
  },
  test: {
    include: [
      'tests/wire-protocol/**/*.test.ts',
      'tests/compat/**/*.test.ts',
    ],
    // Wire protocol tests use Node.js environment
    environment: 'node',
    // Sequential execution to avoid port conflicts
    maxConcurrency: 1,
    fileParallelism: false,
    // Longer timeouts for network operations and complex consumer scenarios
    testTimeout: 60000,
    hookTimeout: 60000,
    // Teardown timeout
    teardownTimeout: 10000,
  },
})
