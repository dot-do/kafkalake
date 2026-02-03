/**
 * Unit tests for webhook secret validation
 *
 * Tests that:
 * - WebhookConfig without secret logs warning
 * - Delivery without secret includes warning header
 * - Signature validation is enforced when secret provided
 * - Option to allow insecure webhooks explicitly (insecure: true)
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { WebhookManager, deliverWebhook, verifySignature } from '../../src/webhook/index.js'
import type { KafkaLakeMessage, WebhookConfig } from '../../src/types.js'

// Console capture helpers
let warnOutput: string[][] = []
const originalWarn = console.warn

function captureConsoleWarn() {
  warnOutput = []
  console.warn = (...args: unknown[]) => warnOutput.push(args.map(String))
}

function restoreConsoleWarn() {
  console.warn = originalWarn
}

// Fetch mock helpers
let fetchCalls: Array<{ url: string; init?: RequestInit }> = []
let fetchResponses: Response[] = []
const originalFetch = globalThis.fetch

function mockFetch() {
  fetchCalls = []
  fetchResponses = []
  globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input.toString()
    fetchCalls.push({ url, init })
    return fetchResponses.shift() || new Response('OK', { status: 200 })
  }
}

function restoreFetch() {
  globalThis.fetch = originalFetch
}

function addFetchResponse(response: Response) {
  fetchResponses.push(response)
}

describe('Webhook Secret Validation', () => {
  beforeEach(() => {
    captureConsoleWarn()
    mockFetch()
  })

  afterEach(() => {
    restoreConsoleWarn()
    restoreFetch()
  })

  describe('subscribe() warning behavior', () => {
    it('should log warning when registering webhook without secret', () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        webhookUrl: 'https://example.com/webhook',
      })

      expect(warnOutput.length).toBeGreaterThan(0)
      expect(warnOutput.some(args => args.some(arg => arg.includes('Security warning')))).toBe(true)
    })

    it('should not log warning when secret is provided', () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        webhookUrl: 'https://example.com/webhook',
        secret: 'my-secret-key',
      })

      expect(warnOutput.length).toBe(0)
    })

    it('should not log warning when insecure: true is explicitly set', () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        webhookUrl: 'https://example.com/webhook',
        insecure: true,
      })

      expect(warnOutput.length).toBe(0)
    })

    it('should still log warning if insecure: false and no secret', () => {
      const manager = new WebhookManager('test-topic')

      manager.subscribe({
        webhookUrl: 'https://example.com/webhook',
        insecure: false,
      })

      expect(warnOutput.length).toBeGreaterThan(0)
      expect(warnOutput.some(args => args.some(arg => arg.includes('Security warning')))).toBe(true)
    })
  })

  describe('delivery security header', () => {
    const createTestMessage = (): KafkaLakeMessage => ({
      _offset: 0n,
      _ts: BigInt(Date.now() * 1_000_000),
      _partition: 0,
      _value: { test: 'data' },
    })

    it('should include X-KafkaLake-Security-Warning header when no secret', async () => {
      addFetchResponse(new Response('OK', { status: 200 }))

      const config: WebhookConfig = {
        webhookUrl: 'https://example.com/webhook',
      }

      await deliverWebhook(config, 'test-topic', [createTestMessage()], 'sub-1')

      expect(fetchCalls.length).toBe(1)
      expect(fetchCalls[0].url).toBe('https://example.com/webhook')
      const headers = fetchCalls[0].init?.headers as Record<string, string>
      expect(headers['X-KafkaLake-Security-Warning']).toBeDefined()
      expect(headers['X-KafkaLake-Security-Warning']).toContain('unsigned')
    })

    it('should not include security warning header when secret is provided', async () => {
      addFetchResponse(new Response('OK', { status: 200 }))

      const config: WebhookConfig = {
        webhookUrl: 'https://example.com/webhook',
        secret: 'my-secret-key',
      }

      await deliverWebhook(config, 'test-topic', [createTestMessage()], 'sub-1')

      expect(fetchCalls.length).toBe(1)
      const headers = fetchCalls[0].init?.headers as Record<string, string>
      expect(headers['X-KafkaLake-Security-Warning']).toBeUndefined()
    })

    it('should include X-KafkaLake-Signature header when secret is provided', async () => {
      addFetchResponse(new Response('OK', { status: 200 }))

      const config: WebhookConfig = {
        webhookUrl: 'https://example.com/webhook',
        secret: 'my-secret-key',
      }

      await deliverWebhook(config, 'test-topic', [createTestMessage()], 'sub-1')

      expect(fetchCalls.length).toBe(1)
      const headers = fetchCalls[0].init?.headers as Record<string, string>
      expect(headers['X-KafkaLake-Signature']).toBeDefined()
      expect(headers['X-KafkaLake-Signature']).toMatch(/^sha256=[a-f0-9]+$/)
    })
  })

  describe('signature validation', () => {
    it('should generate valid signature that can be verified', async () => {
      const payload = JSON.stringify({ test: 'data' })
      const secret = 'test-secret'

      const { generateSignature } = await import('../../src/webhook/index.js')
      const signature = await generateSignature(payload, secret)

      const isValid = await verifySignature(payload, signature, secret)
      expect(isValid).toBe(true)
    })

    it('should fail verification with wrong secret', async () => {
      const payload = JSON.stringify({ test: 'data' })

      const { generateSignature } = await import('../../src/webhook/index.js')
      const signature = await generateSignature(payload, 'correct-secret')

      const isValid = await verifySignature(payload, signature, 'wrong-secret')
      expect(isValid).toBe(false)
    })

    it('should fail verification with tampered payload', async () => {
      const originalPayload = JSON.stringify({ test: 'data' })
      const tamperedPayload = JSON.stringify({ test: 'tampered' })
      const secret = 'test-secret'

      const { generateSignature } = await import('../../src/webhook/index.js')
      const signature = await generateSignature(originalPayload, secret)

      const isValid = await verifySignature(tamperedPayload, signature, secret)
      expect(isValid).toBe(false)
    })
  })

  describe('backward compatibility', () => {
    it('should still work without secret (delivery succeeds)', async () => {
      addFetchResponse(new Response('OK', { status: 200 }))

      const config: WebhookConfig = {
        webhookUrl: 'https://example.com/webhook',
      }

      const message: KafkaLakeMessage = {
        _offset: 0n,
        _ts: BigInt(Date.now() * 1_000_000),
        _partition: 0,
        _value: { test: 'data' },
      }

      const result = await deliverWebhook(config, 'test-topic', [message], 'sub-1')

      expect(result.success).toBe(true)
    })

    it('should allow subscription without secret (for backward compatibility)', () => {
      const manager = new WebhookManager('test-topic')

      // Should not throw
      const subscriptionId = manager.subscribe({
        webhookUrl: 'https://example.com/webhook',
      })

      expect(subscriptionId).toBeDefined()
      expect(typeof subscriptionId).toBe('string')
    })
  })
})
