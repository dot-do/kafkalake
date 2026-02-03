/**
 * Test utilities library for KafkaLake tests
 *
 * @example
 * ```typescript
 * import {
 *   createTestTopic,
 *   cleanupTestDir,
 *   waitFor,
 *   mockFetch,
 *   createTestMessages
 * } from '../lib/index.js'
 * ```
 */

export {
  // Topic utilities
  uniqueTestId,
  createTestTopic,
  createTestDir,

  // Cleanup utilities
  cleanupTestDir,
  cleanupTestDirs,

  // Async utilities
  waitFor,
  sleep,

  // Fetch mocking
  mockFetch,

  // Test data generation
  createTestMessages,
  createProduceMessages,

  // Factory patterns
  createMockClient,
  createBatchMessages,
  createTestConsumerGroup,

  // Assertion helpers
  collectAsync,
  createDeferred,
  assertOrderedByOffset,
  assertAllMatch,

  // Types
  type WaitForOptions,
  type MockResponseConfig,
  type MockFetchCall,
  type MockFetch,
  type CreateTestMessagesOptions,
  type CreateBatchMessagesOptions,
  type CreateTestConsumerGroupOptions,
} from './test-utils.js'

// DO stub helpers (integration tests only - requires cloudflare:test env)
export {
  getPartitionStub,
  getConsumerGroupStub,
  produceViaHttp,
  readViaHttp,
  getPartitionMetadata,
  flushViaHttp,
  findViaHttp,
  setupPartitionWithMessages,
} from './do-helpers.js'

// Wire protocol test helpers (for KafkaJS wire protocol proxy testing)
export {
  // Proxy cluster helpers
  createProxyCluster,
  createMockProxyCluster,

  // Topic helpers
  createTopic,
  createTestTopicName,

  // Message generation
  generateMessages,
  generateMessage,

  // Consumer helpers
  waitForMessages,
  waitForConsumerToJoinGroup,
  runConsumerWithCollector,

  // Assertion helpers
  assertMessagesInOrder,
  assertAllMessagesHaveKey,
  assertMessagesDistributed,

  // Utility functions
  retryWithBackoff,
  createTestGroupId,
  secureRandom,

  // Types
  type Message,
  type ConsumedMessage,
  type ProxyServer,
  type ProxyCluster,
  type GenerateMessagesOptions,
  type WaitForMessagesOptions,
  type WaitForConsumerToJoinGroupOptions,
} from './wire-protocol-helpers.js'
