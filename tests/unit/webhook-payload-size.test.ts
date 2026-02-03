/**
 * Unit tests for webhook payload size enforcement
 *
 * Tests that:
 * - Batches respect maxPayloadBytes configuration
 * - Large messages are delivered even if they exceed the limit (at least 1 per batch)
 * - Both message count AND byte size limits are enforced
 * - Default 1MB limit is applied when not configured
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { WebhookManager } from '../../src/webhook/index.js'
import type { KafkaLakeMessage } from '../../src/types.js'
import { DEFAULT_CONFIG } from '../../src/config.js'
import { deserializeBigInt } from '../../src/utils/bigint-serialization.js'

/**
 * Creates a trackable fetch function for testing.
 * Tracks call count and arguments without using vi.fn().
 */
interface FetchCall {
  url: string | URL | Request
  init?: RequestInit
}

interface TrackableFetch {
  fn: typeof fetch
  calls: FetchCall[]
  callCount: () => number
}

function createTrackableFetch(): TrackableFetch {
  const calls: FetchCall[] = []

  const fn = async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    calls.push({ url: input, init })
    return new Response('OK', { status: 200 })
  }

  return {
    fn: fn as typeof fetch,
    calls,
    callCount: () => calls.length,
  }
}

describe('Webhook Payload Size Enforcement', () => {
  let trackableFetch: TrackableFetch
  let originalFetch: typeof fetch

  beforeEach(() => {
    originalFetch = globalThis.fetch
    trackableFetch = createTrackableFetch()
    globalThis.fetch = trackableFetch.fn
  })

  afterEach(() => {
    globalThis.fetch = originalFetch
  })

  /**
   * Helper to create test messages with controllable size
   */
  function createTestMessage(
    offset: bigint,
    payloadSize: number = 100
  ): KafkaLakeMessage<{ data: string }> {
    // Create a message with a payload of approximately the requested size
    // The actual serialized size will be slightly larger due to metadata
    const data = 'x'.repeat(payloadSize)
    return {
      _offset: offset,
      _ts: BigInt(Date.now() * 1_000_000),
      _partition: 0,
      _value: { data },
    }
  }

  describe('maxPayloadBytes configuration', () => {
    it('should use default maxPayloadBytes of 1MB when not configured', () => {
      const manager = new WebhookManager('test-topic')

      const subscriptionId = manager.subscribe({
        webhookUrl: 'https://example.com/webhook',
        insecure: true,
      })

      const state = manager.getSubscription(subscriptionId)
      expect(state?.config.maxPayloadBytes).toBe(DEFAULT_CONFIG.webhook.defaultMaxPayloadBytes)
      expect(state?.config.maxPayloadBytes).toBe(1024 * 1024) // 1MB
    })

    it('should use custom maxPayloadBytes when configured', () => {
      const manager = new WebhookManager('test-topic')

      const subscriptionId = manager.subscribe({
        webhookUrl: 'https://example.com/webhook',
        maxPayloadBytes: 500 * 1024, // 500KB
        insecure: true,
      })

      const state = manager.getSubscription(subscriptionId)
      expect(state?.config.maxPayloadBytes).toBe(500 * 1024)
    })
  })

  describe('batch delivery based on payload size', () => {
    it('should deliver batch when payload size exceeds limit', async () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        id: 'test-sub',
        webhookUrl: 'https://example.com/webhook',
        batchSize: 100, // High message count limit
        maxPayloadBytes: 1000, // Low byte limit (1KB)
        insecure: true,
      })

      // Create messages that will exceed the byte limit
      // Each message is roughly 200 bytes when serialized
      const messages = [
        createTestMessage(0n, 200),
        createTestMessage(1n, 200),
        createTestMessage(2n, 200),
        createTestMessage(3n, 200),
        createTestMessage(4n, 200),
        createTestMessage(5n, 200),
      ]

      const results = await manager.processMessages(messages)

      // Should have triggered at least one delivery due to byte limit
      expect(trackableFetch.callCount()).toBeGreaterThan(0)
      expect(results.size).toBeGreaterThan(0)
    })

    it('should split batch when adding message would exceed byte limit', async () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        id: 'test-sub',
        webhookUrl: 'https://example.com/webhook',
        batchSize: 100, // High message count limit
        maxPayloadBytes: 500, // Very low byte limit
        insecure: true,
      })

      // Create 5 messages, each about 150 bytes serialized
      const messages = [
        createTestMessage(0n, 100),
        createTestMessage(1n, 100),
        createTestMessage(2n, 100),
        createTestMessage(3n, 100),
        createTestMessage(4n, 100),
      ]

      await manager.processMessages(messages)

      // Should have made multiple deliveries due to byte limit splits
      expect(trackableFetch.callCount()).toBeGreaterThanOrEqual(2)
    })

    it('should always deliver at least one message per batch (even if oversized)', async () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        id: 'test-sub',
        webhookUrl: 'https://example.com/webhook',
        batchSize: 100,
        maxPayloadBytes: 50, // Extremely low limit - less than a single message
        insecure: true,
      })

      // Create a single large message
      const messages = [createTestMessage(0n, 200)]

      await manager.processMessages(messages)

      // Should still deliver the message even though it exceeds the limit
      expect(trackableFetch.callCount()).toBe(1)

      // Verify the message was included in the delivery
      const call = trackableFetch.calls[0]
      const body = JSON.parse(call?.init?.body as string)
      expect(body.messages).toHaveLength(1)
    })

    it('should respect both message count AND byte size limits', async () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        id: 'test-sub',
        webhookUrl: 'https://example.com/webhook',
        batchSize: 3, // Low message count limit
        maxPayloadBytes: 10000, // High byte limit
        insecure: true,
      })

      // Create 6 small messages
      const messages = [
        createTestMessage(0n, 10),
        createTestMessage(1n, 10),
        createTestMessage(2n, 10),
        createTestMessage(3n, 10),
        createTestMessage(4n, 10),
        createTestMessage(5n, 10),
      ]

      await manager.processMessages(messages)

      // Should have triggered deliveries based on message count (3 per batch)
      expect(trackableFetch.callCount()).toBe(2)

      // Verify batch sizes
      const firstBatch = JSON.parse(trackableFetch.calls[0]?.init?.body as string)
      const secondBatch = JSON.parse(trackableFetch.calls[1]?.init?.body as string)
      expect(firstBatch.messages).toHaveLength(3)
      expect(secondBatch.messages).toHaveLength(3)
    })
  })

  describe('byte tracking accuracy', () => {
    it('should track pending bytes correctly across multiple processMessages calls', async () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        id: 'test-sub',
        webhookUrl: 'https://example.com/webhook',
        batchSize: 100,
        maxPayloadBytes: 1000,
        batchTimeoutMs: 10000, // Long timeout to prevent auto-flush
        insecure: true,
      })

      // Add messages in multiple batches, but not enough to trigger delivery
      await manager.processMessages([createTestMessage(0n, 100)])
      await manager.processMessages([createTestMessage(1n, 100)])
      await manager.processMessages([createTestMessage(2n, 100)])

      // No delivery yet (under limits)
      expect(trackableFetch.callCount()).toBe(0)

      // Add more messages that push over the limit
      await manager.processMessages([
        createTestMessage(3n, 100),
        createTestMessage(4n, 100),
        createTestMessage(5n, 100),
        createTestMessage(6n, 100),
      ])

      // Should have triggered delivery when crossing the threshold
      expect(trackableFetch.callCount()).toBeGreaterThan(0)
    })

    it('should reset byte tracking after delivery', async () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        id: 'test-sub',
        webhookUrl: 'https://example.com/webhook',
        batchSize: 2,
        maxPayloadBytes: 10000,
        insecure: true,
      })

      // First batch - should trigger delivery at 2 messages
      await manager.processMessages([
        createTestMessage(0n, 50),
        createTestMessage(1n, 50),
      ])

      expect(trackableFetch.callCount()).toBe(1)

      // Second batch - should also trigger delivery at 2 messages
      await manager.processMessages([
        createTestMessage(2n, 50),
        createTestMessage(3n, 50),
      ])

      expect(trackableFetch.callCount()).toBe(2)

      // Verify second batch has correct offsets (not the first batch's)
      const secondBatch = deserializeBigInt(trackableFetch.calls[1]?.init?.body as string) as {
        metadata: { firstOffset: bigint; lastOffset: bigint }
      }
      expect(secondBatch.metadata.firstOffset).toBe(2n)
      expect(secondBatch.metadata.lastOffset).toBe(3n)
    })
  })

  describe('edge cases', () => {
    it('should handle empty message arrays', async () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        id: 'test-sub',
        webhookUrl: 'https://example.com/webhook',
        maxPayloadBytes: 1000,
        insecure: true,
      })

      await manager.processMessages([])

      expect(trackableFetch.callCount()).toBe(0)
    })

    it('should handle very small maxPayloadBytes with multiple large messages', async () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        id: 'test-sub',
        webhookUrl: 'https://example.com/webhook',
        batchSize: 100,
        maxPayloadBytes: 100, // Very small
        insecure: true,
      })

      // Each message is larger than the limit
      const messages = [
        createTestMessage(0n, 200),
        createTestMessage(1n, 200),
        createTestMessage(2n, 200),
      ]

      await manager.processMessages(messages)

      // Should deliver each message individually
      expect(trackableFetch.callCount()).toBe(3)

      // Verify each batch has exactly one message
      for (let i = 0; i < 3; i++) {
        const batch = JSON.parse(trackableFetch.calls[i]?.init?.body as string)
        expect(batch.messages).toHaveLength(1)
      }
    })

    it('should preserve pending bytes through unsubscribe of different subscription', async () => {
      const manager = new WebhookManager('test-topic')

      const sub1 = manager.subscribe({
        id: 'sub-1',
        webhookUrl: 'https://example.com/webhook1',
        batchSize: 100,
        maxPayloadBytes: 10000,
        batchTimeoutMs: 10000,
        insecure: true,
      })

      const sub2 = manager.subscribe({
        id: 'sub-2',
        webhookUrl: 'https://example.com/webhook2',
        batchSize: 100,
        maxPayloadBytes: 10000,
        batchTimeoutMs: 10000,
        insecure: true,
      })

      // Add messages to both subscriptions
      await manager.processMessages([createTestMessage(0n, 100)])

      // Unsubscribe sub2
      manager.unsubscribe(sub2)

      // Add more messages - sub1 should still accumulate
      await manager.processMessages([createTestMessage(1n, 100)])

      // Flush sub1 and verify it received both messages
      await manager.flushAll()

      expect(trackableFetch.callCount()).toBe(1)
      const batch = JSON.parse(trackableFetch.calls[0]?.init?.body as string)
      expect(batch.messages).toHaveLength(2)
    })
  })

  describe('getStats', () => {
    it('should report accurate pending count with byte-based batching', async () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        id: 'test-sub',
        webhookUrl: 'https://example.com/webhook',
        batchSize: 100,
        maxPayloadBytes: 10000,
        batchTimeoutMs: 10000,
        insecure: true,
      })

      // Add some messages without triggering delivery
      await manager.processMessages([
        createTestMessage(0n, 50),
        createTestMessage(1n, 50),
        createTestMessage(2n, 50),
      ])

      const stats = manager.getStats('test-sub')
      expect(stats?.pendingCount).toBe(3)
    })
  })
})
