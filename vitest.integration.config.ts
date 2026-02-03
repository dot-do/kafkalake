import { defineWorkersConfig } from '@cloudflare/vitest-pool-workers/config'

export default defineWorkersConfig({
  test: {
    include: ['tests/integration/**/*.test.ts'],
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
        isolatedStorage: false, // Allow DO state to persist across tests for integration testing
      },
    },
  },
})
