import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    include: ['tests/performance/**/*.test.ts'],
    environment: 'node',
    // Performance tests need more time
    testTimeout: 120000, // 2 minutes per test
    // Run sequentially to get accurate timing
    pool: 'forks',
    poolOptions: {
      forks: {
        singleFork: true,
      },
    },
    maxConcurrency: 1,
    fileParallelism: false,
    isolate: true,
    // Show console output for timing information
    reporters: ['verbose'],
  },
})
