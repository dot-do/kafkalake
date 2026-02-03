/**
 * Integration tests for WebhookDO
 *
 * Tests webhook subscription management, message notifications,
 * and independence from PartitionDO lifecycle.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'

// Helper to get a webhook DO stub for a topic
function getWebhookStub(topic: string) {
  const id = env.WEBHOOK.idFromName(topic)
  return env.WEBHOOK.get(id)
}

// Helper to get a partition DO stub
function getPartitionStub(topic: string, partition: number) {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

// Helper to produce messages via HTTP
async function produceMessages(
  stub: DurableObjectStub,
  topic: string,
  partition: number,
  messages: Array<{ key?: string; value: unknown }>
) {
  const response = await stub.fetch(
    new Request('http://partition/produce', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ topic, partition, messages }),
    })
  )
  return response.json() as Promise<{ offsets: number[] }>
}

describe('WebhookDO', () => {
  describe('Subscription Registration', () => {
    it('should register a webhook subscription', async () => {
      const topic = `webhook-reg-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      const response = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
          }),
        })
      )

      expect(response.ok).toBe(true)
      const result = (await response.json()) as {
        subscriptionId: string
        topic: string
        startOffset: string
      }

      expect(result.subscriptionId).toBeDefined()
      expect(result.subscriptionId).toMatch(/^wh_/)
      expect(result.topic).toBe(topic)
    })

    it('should register subscription with custom options', async () => {
      const topic = `webhook-opts-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      const response = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
            batchSize: 50,
            batchTimeoutMs: 3000,
            filter: { action: 'click' },
            startOffset: '100',
          }),
        })
      )

      expect(response.ok).toBe(true)
      const result = (await response.json()) as {
        subscriptionId: string
        startOffset: string
      }

      expect(result.subscriptionId).toBeDefined()
      expect(result.startOffset).toBe('100')
    })

    it('should reject invalid webhook URL', async () => {
      const topic = `webhook-invalid-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      const response = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'not-a-valid-url',
            topic,
          }),
        })
      )

      expect(response.ok).toBe(false)
      expect(response.status).toBe(400)
    })

    it('should register multiple subscriptions for the same topic', async () => {
      const topic = `webhook-multi-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // First subscription
      const response1 = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook1',
            topic,
          }),
        })
      )

      // Second subscription
      const response2 = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook2',
            topic,
          }),
        })
      )

      expect(response1.ok).toBe(true)
      expect(response2.ok).toBe(true)

      const result1 = (await response1.json()) as { subscriptionId: string }
      const result2 = (await response2.json()) as { subscriptionId: string }

      expect(result1.subscriptionId).not.toBe(result2.subscriptionId)
    })
  })

  describe('Subscription Listing', () => {
    it('should list all subscriptions', async () => {
      const topic = `webhook-list-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register a subscription
      await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
          }),
        })
      )

      // List subscriptions
      const listResponse = await webhook.fetch(
        new Request('http://webhook/subscriptions', { method: 'GET' })
      )

      expect(listResponse.ok).toBe(true)
      const result = (await listResponse.json()) as {
        subscriptions: Array<{
          config: { webhookUrl: string }
          topic: string
          offset: string
        }>
      }

      expect(result.subscriptions).toHaveLength(1)
      expect(result.subscriptions[0].config.webhookUrl).toBe('https://example.com/webhook')
    })

    it('should get a specific subscription by ID', async () => {
      const topic = `webhook-get-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register a subscription
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
            batchSize: 25,
          }),
        })
      )

      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Get the subscription
      const getResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}`, { method: 'GET' })
      )

      expect(getResponse.ok).toBe(true)
      const result = (await getResponse.json()) as {
        config: { batchSize: number }
        topic: string
      }

      expect(result.config.batchSize).toBe(25)
      expect(result.topic).toBe(topic)
    })

    it('should return 404 for non-existent subscription', async () => {
      const topic = `webhook-notfound-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      const response = await webhook.fetch(
        new Request('http://webhook/subscriptions/non-existent-id', { method: 'GET' })
      )

      expect(response.ok).toBe(false)
      expect(response.status).toBe(404)
    })
  })

  describe('Subscription Deletion', () => {
    it('should delete a subscription', async () => {
      const topic = `webhook-delete-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register a subscription
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
          }),
        })
      )

      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Delete the subscription
      const deleteResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}`, { method: 'DELETE' })
      )

      expect(deleteResponse.ok).toBe(true)
      const result = (await deleteResponse.json()) as { success: boolean; subscriptionId: string }
      expect(result.success).toBe(true)
      expect(result.subscriptionId).toBe(subscriptionId)

      // Verify it's gone
      const getResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}`, { method: 'GET' })
      )
      expect(getResponse.status).toBe(404)
    })

    it('should return 404 when deleting non-existent subscription', async () => {
      const topic = `webhook-delete-notfound-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      const response = await webhook.fetch(
        new Request('http://webhook/subscriptions/non-existent-id', { method: 'DELETE' })
      )

      expect(response.ok).toBe(false)
      expect(response.status).toBe(404)
    })
  })

  describe('Subscription Pause/Resume', () => {
    it('should pause a subscription', async () => {
      const topic = `webhook-pause-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register a subscription
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
          }),
        })
      )

      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Pause the subscription
      const pauseResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/pause`, { method: 'POST' })
      )

      expect(pauseResponse.ok).toBe(true)
      const result = (await pauseResponse.json()) as { success: boolean; active: boolean }
      expect(result.success).toBe(true)
      expect(result.active).toBe(false)
    })

    it('should resume a paused subscription', async () => {
      const topic = `webhook-resume-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register and pause
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
          }),
        })
      )

      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/pause`, { method: 'POST' })
      )

      // Resume the subscription
      const resumeResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/resume`, { method: 'POST' })
      )

      expect(resumeResponse.ok).toBe(true)
      const result = (await resumeResponse.json()) as { success: boolean; active: boolean }
      expect(result.success).toBe(true)
      expect(result.active).toBe(true)
    })
  })

  describe('Statistics', () => {
    it('should get subscription statistics', async () => {
      const topic = `webhook-stats-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register a subscription
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
          }),
        })
      )

      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Get stats
      const statsResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/stats`, { method: 'GET' })
      )

      expect(statsResponse.ok).toBe(true)
      const stats = (await statsResponse.json()) as {
        successCount: number
        failureCount: number
        pendingCount: number
        currentOffset: string
      }

      expect(stats.successCount).toBe(0)
      expect(stats.failureCount).toBe(0)
      expect(stats.pendingCount).toBe(0)
      expect(stats.currentOffset).toBe('0')
    })
  })

  describe('Independence from PartitionDO Lifecycle', () => {
    it('should retain subscriptions without partition initialization', async () => {
      const topic = `webhook-indep-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register subscriptions without any partition activity
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
          }),
        })
      )

      expect(subResponse.ok).toBe(true)
      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Get another stub (simulates DO restart)
      const webhook2 = getWebhookStub(topic)

      // Subscriptions should still exist
      const listResponse = await webhook2.fetch(
        new Request('http://webhook/subscriptions', { method: 'GET' })
      )

      expect(listResponse.ok).toBe(true)
      const { subscriptions } = (await listResponse.json()) as {
        subscriptions: Array<{ config: { id: string } }>
      }

      expect(subscriptions).toHaveLength(1)
      expect(subscriptions[0].config.id).toBe(subscriptionId)
    })

    it('should manage subscriptions independently from partition operations', async () => {
      const topic = `webhook-parallel-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)
      const partition = getPartitionStub(topic, 0)

      // Create subscription first
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
          }),
        })
      )

      expect(subResponse.ok).toBe(true)
      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Now produce messages to partition (initializes partition)
      await produceMessages(partition, topic, 0, [
        { value: { test: 1 } },
        { value: { test: 2 } },
      ])

      // Subscription should still be accessible via WebhookDO
      const getResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}`, { method: 'GET' })
      )

      expect(getResponse.ok).toBe(true)
    })
  })

  describe('Message Notification Integration', () => {
    it('should receive message notifications from PartitionDO', async () => {
      const topic = `webhook-notify-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)
      const partition = getPartitionStub(topic, 0)

      // Register a subscription
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://httpstat.us/200', // Use a test endpoint that returns 200
            topic,
            batchSize: 10,
          }),
        })
      )

      expect(subResponse.ok).toBe(true)
      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Produce messages to partition
      await produceMessages(partition, topic, 0, [
        { value: { action: 'click' } },
        { value: { action: 'view' } },
      ])

      // Notify WebhookDO about new messages
      const ts = Date.now() * 1_000_000
      const notifyResponse = await webhook.fetch(
        new Request('http://webhook/notify', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic,
            partition: 0,
            startOffset: '0',
            messages: [
              { _offset: '0', _ts: String(ts), _partition: 0, _value: { action: 'click' } },
              { _offset: '1', _ts: String(ts), _partition: 0, _value: { action: 'view' } },
            ],
          }),
        })
      )

      expect(notifyResponse.ok).toBe(true)
    })

    it('should filter messages based on subscription filter', async () => {
      const topic = `webhook-filter-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register a subscription with filter
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://httpstat.us/200',
            topic,
            filter: { action: 'click' },
            batchSize: 10,
          }),
        })
      )

      expect(subResponse.ok).toBe(true)
      const { subscriptionId } = (await subResponse.json()) as { subscriptionId: string }

      // Notify with mixed messages
      const ts = Date.now() * 1_000_000
      const notifyResponse = await webhook.fetch(
        new Request('http://webhook/notify', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            topic,
            partition: 0,
            startOffset: '0',
            messages: [
              { _offset: '0', _ts: String(ts), _partition: 0, _value: { action: 'click' } },
              { _offset: '1', _ts: String(ts), _partition: 0, _value: { action: 'view' } },
              { _offset: '2', _ts: String(ts), _partition: 0, _value: { action: 'click' } },
            ],
          }),
        })
      )

      expect(notifyResponse.ok).toBe(true)

      // Check stats - pending should only include filtered messages
      const statsResponse = await webhook.fetch(
        new Request(`http://webhook/subscriptions/${subscriptionId}/stats`, { method: 'GET' })
      )

      const stats = (await statsResponse.json()) as { pendingCount: number }
      // Only messages matching filter (action: 'click') should be pending
      expect(stats.pendingCount).toBe(2)
    })
  })

  describe('Flush All Pending', () => {
    it('should flush all pending batches', async () => {
      const topic = `webhook-flush-${uniqueTestId()}`
      const webhook = getWebhookStub(topic)

      // Register a subscription with no messages pending
      const subResponse = await webhook.fetch(
        new Request('http://webhook/subscribe', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            webhookUrl: 'https://example.com/webhook',
            topic,
            batchSize: 100, // Large batch so messages stay pending
          }),
        })
      )

      expect(subResponse.ok).toBe(true)

      // Flush all (no pending messages, should complete quickly)
      const flushResponse = await webhook.fetch(
        new Request('http://webhook/flush', { method: 'POST' })
      )

      expect(flushResponse.ok).toBe(true)
      const result = (await flushResponse.json()) as { results: Record<string, unknown> }
      expect(result.results).toBeDefined()
    })
  })
})
