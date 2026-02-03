import { defineConfig } from 'vitest/config'

export default defineConfig({
  resolve: {
    alias: {
      'hyparquet': '@dotdo/hyparquet',
      'hyparquet-writer': '@dotdo/hyparquet-writer',
    },
  },
  test: {
    // Only include tests that work in Node.js environment (no Workers APIs)
    include: ['tests/local/**/*.test.ts'],
    environment: 'node',
    // Limit parallelism to prevent RAM exhaustion
    pool: 'forks',
    poolOptions: {
      forks: {
        singleFork: true,
      },
    },
    maxConcurrency: 1,
    fileParallelism: false,
    isolate: true,
  },
})
