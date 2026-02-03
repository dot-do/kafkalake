/**
 * Vitest setup for E2E tests
 *
 * When KAFKALAKE_API_KEY is not set, starts a mock API server
 * and provides mock credentials so remote API tests can run.
 */

import { beforeAll, afterAll } from 'vitest'
import { createMockApiServer, type MockApiServer } from './mock-api-server.js'

let mockServer: MockApiServer | null = null

beforeAll(async () => {
  // Only start mock server if no real API key is configured
  if (!process.env.KAFKALAKE_API_KEY) {
    mockServer = createMockApiServer()
    await mockServer.start()

    // Set environment variables so tests can use them
    process.env.KAFKALAKE_API_URL = mockServer.url
    process.env.KAFKALAKE_API_KEY = mockServer.apiKey
  }
})

afterAll(async () => {
  if (mockServer) {
    await mockServer.stop()
    mockServer = null

    // Clean up env vars
    delete process.env.KAFKALAKE_API_URL
    delete process.env.KAFKALAKE_API_KEY
  }
})
