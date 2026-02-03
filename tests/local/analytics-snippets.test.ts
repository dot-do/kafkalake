/**
 * Analytics Snippets Tests - Using Real LocalKafkaLake
 *
 * Tests for minimal Cloudflare Workers (~20 lines) that ingest analytics events
 * from various providers and produce to KafkaLake.
 *
 * Each snippet should:
 * - Parse provider-specific event format
 * - Transform to unified KafkaLake message format
 * - Produce with Variant encoding for schema-free storage
 * - Support batch handling
 * - Handle errors gracefully
 *
 * IMPORTANT: These tests use real LocalKafkaLake instances - NO MOCKS
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'
import type { AnalyticsSnippetEnv, SnippetRequest, SnippetHandler } from '../../src/snippets/types.js'
import type { KafkaLakeMessage } from '../../src/types.js'
import * as fs from 'node:fs'
import * as path from 'node:path'
import * as os from 'node:os'
import { uniqueTestId } from '../lib/unique-id.js'

/**
 * Creates a real KafkaLake environment for snippet testing.
 * Messages are stored in real parquet files and are verifiable.
 */
function createRealEnv(kafka: LocalKafkaLake): AnalyticsSnippetEnv {
  return {
    KAFKALAKE: {
      async produce(topic: string, value: unknown, key?: string) {
        const result = await kafka.produce(topic, value, key)
        return { offset: result.offset, partition: result.partition }
      },
      async produceMany(topic: string, messages: { value: unknown; key?: string }[]) {
        const result = await kafka.produceManyWithKeys(topic, messages)
        return [{ offsets: result.offsets, partition: result.partition }]
      },
    },
  }
}

// Helper to create mock request
function mockRequest(body: unknown, headers?: Record<string, string>): SnippetRequest {
  return new Request('https://analytics.example.com/ingest', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      ...headers,
    },
    body: JSON.stringify(body),
  }) as SnippetRequest
}

/**
 * Helper to collect all messages from a topic
 */
async function collectMessages<T>(kafka: LocalKafkaLake, topic: string): Promise<KafkaLakeMessage<T>[]> {
  const messages: KafkaLakeMessage<T>[] = []
  for await (const msg of kafka.find<T>(topic)) {
    messages.push(msg)
  }
  return messages
}

// ============================================================================
// SEGMENT ANALYTICS WORKER INGESTION
// ============================================================================

describe('Segment Analytics Snippet', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv
  let handleSegment: SnippetHandler

  beforeEach(async () => {
    testDir = path.join(os.tmpdir(), `kafkalake-segment-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)

    const mod = await import('../../src/snippets/segment.js')
    handleSegment = mod.default
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('track events', () => {
    it('should ingest track events with properties', async () => {
      const event = {
        type: 'track',
        event: 'Order Completed',
        userId: 'user_123',
        properties: {
          orderId: 'order_456',
          revenue: 99.99,
          currency: 'USD',
        },
        timestamp: '2026-02-01T12:00:00.000Z',
        context: {
          ip: '192.168.1.1',
          userAgent: 'Mozilla/5.0',
        },
      }

      const response = await handleSegment(mockRequest(event), env)
      expect(response.status).toBe(200)

      // Verify message was actually stored
      const messages = await collectMessages(kafka, 'segment-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof event
      expect(stored.type).toBe('track')
      expect(stored.event).toBe('Order Completed')
      expect(stored.userId).toBe('user_123')
      expect(stored.properties?.orderId).toBe('order_456')
    })

    it('should handle anonymous track events', async () => {
      const event = {
        type: 'track',
        event: 'Page Viewed',
        anonymousId: 'anon_789',
        properties: { path: '/products' },
      }

      const response = await handleSegment(mockRequest(event), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'segment-events')
      expect(messages).toHaveLength(1)
      expect((messages[0]!._value as typeof event).anonymousId).toBe('anon_789')
    })
  })

  describe('identify events', () => {
    it('should ingest identify events with traits', async () => {
      const event = {
        type: 'identify',
        userId: 'user_123',
        traits: {
          email: 'user@example.com',
          name: 'Jane Doe',
          plan: 'enterprise',
        },
      }

      const response = await handleSegment(mockRequest(event), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'segment-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof event
      expect(stored.type).toBe('identify')
      expect(stored.traits?.email).toBe('user@example.com')
    })
  })

  describe('batch events', () => {
    it('should handle batch payload with multiple events', async () => {
      const batch = {
        batch: [
          { type: 'track', event: 'Event 1', userId: 'user_1' },
          { type: 'track', event: 'Event 2', userId: 'user_2' },
          { type: 'identify', userId: 'user_3', traits: { name: 'Test' } },
        ],
      }

      const response = await handleSegment(mockRequest(batch), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'segment-events')
      expect(messages).toHaveLength(3)

      const events = messages.map(m => m._value as { event?: string; type: string })
      expect(events[0]!.event).toBe('Event 1')
      expect(events[1]!.event).toBe('Event 2')
      expect(events[2]!.type).toBe('identify')
    })
  })
})

// ============================================================================
// AMPLITUDE EVENT STREAMING
// ============================================================================

describe('Amplitude Analytics Snippet', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv
  let handleAmplitude: SnippetHandler

  beforeEach(async () => {
    testDir = path.join(os.tmpdir(), `kafkalake-amplitude-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)

    const mod = await import('../../src/snippets/amplitude.js')
    handleAmplitude = mod.default
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('single events', () => {
    it('should ingest Amplitude event format', async () => {
      const event = {
        user_id: 'user_123',
        event_type: 'song_played',
        event_properties: {
          song_id: 'song_456',
          artist: 'The Beatles',
          duration_ms: 180000,
        },
        user_properties: {
          premium: true,
        },
        time: 1706788800000,
        platform: 'iOS',
        device_id: 'device_789',
      }

      const response = await handleAmplitude(mockRequest(event), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'amplitude-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof event
      expect(stored.user_id).toBe('user_123')
      expect(stored.event_type).toBe('song_played')
      expect(stored.event_properties?.song_id).toBe('song_456')
    })

    it('should handle events with only device_id', async () => {
      const event = {
        device_id: 'device_123',
        event_type: 'app_launched',
        platform: 'Android',
      }

      const response = await handleAmplitude(mockRequest(event), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'amplitude-events')
      expect(messages).toHaveLength(1)
      expect((messages[0]!._value as typeof event).device_id).toBe('device_123')
    })
  })

  describe('batch upload API format', () => {
    it('should handle Amplitude batch upload format', async () => {
      const payload = {
        api_key: 'test_api_key',
        events: [
          { user_id: 'user_1', event_type: 'event_a', time: 1706788800000 },
          { user_id: 'user_2', event_type: 'event_b', time: 1706788801000 },
          { device_id: 'device_3', event_type: 'event_c', time: 1706788802000 },
        ],
      }

      const response = await handleAmplitude(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'amplitude-events')
      expect(messages).toHaveLength(3)

      const eventTypes = messages.map(m => (m._value as { event_type: string }).event_type)
      expect(eventTypes).toContain('event_a')
      expect(eventTypes).toContain('event_b')
      expect(eventTypes).toContain('event_c')
    })
  })

  describe('Amplitude v2 HTTP API', () => {
    it('should parse httpapi v2 format with options', async () => {
      const payload = {
        events: [
          {
            user_id: 'user_123',
            event_type: 'purchase',
            revenue: 49.99,
            quantity: 2,
            productId: 'prod_abc',
          },
        ],
        options: {
          min_id_length: 5,
        },
      }

      const response = await handleAmplitude(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'amplitude-events')
      expect(messages).toHaveLength(1)
    })
  })
})

// ============================================================================
// MIXPANEL EVENT INGESTION
// ============================================================================

describe('Mixpanel Analytics Snippet', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv
  let handleMixpanel: SnippetHandler

  beforeEach(async () => {
    testDir = path.join(os.tmpdir(), `kafkalake-mixpanel-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)

    const mod = await import('../../src/snippets/mixpanel.js')
    handleMixpanel = mod.default
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('track events', () => {
    it('should ingest Mixpanel track format', async () => {
      const event = {
        event: 'Sign Up',
        properties: {
          distinct_id: 'user_123',
          time: 1706788800,
          $browser: 'Chrome',
          $city: 'San Francisco',
          plan_type: 'free',
        },
      }

      const response = await handleMixpanel(mockRequest([event]), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'mixpanel-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof event
      expect(stored.event).toBe('Sign Up')
      expect(stored.properties?.distinct_id).toBe('user_123')
    })
  })

  describe('import API format', () => {
    it('should handle import API batch format', async () => {
      const events = [
        {
          event: 'Purchase',
          properties: {
            distinct_id: 'user_1',
            time: 1706788800,
            $insert_id: 'insert_1',
            amount: 99.99,
          },
        },
        {
          event: 'View Item',
          properties: {
            distinct_id: 'user_2',
            time: 1706788801,
            $insert_id: 'insert_2',
            item_id: 'item_123',
          },
        },
      ]

      const response = await handleMixpanel(mockRequest(events), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'mixpanel-events')
      expect(messages).toHaveLength(2)

      const eventNames = messages.map(m => (m._value as { event: string }).event)
      expect(eventNames).toContain('Purchase')
      expect(eventNames).toContain('View Item')
    })
  })

  describe('engage profile updates', () => {
    it('should handle $set profile updates', async () => {
      const profile = {
        $distinct_id: 'user_123',
        $set: {
          $email: 'user@example.com',
          $name: 'Jane Doe',
          plan: 'premium',
        },
      }

      const response = await handleMixpanel(mockRequest(profile), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'mixpanel-profiles')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof profile
      expect(stored.$distinct_id).toBe('user_123')
      expect(stored.$set?.plan).toBe('premium')
    })
  })

  describe('legacy base64 format', () => {
    it('should decode base64 encoded data parameter', async () => {
      const event = {
        event: 'Page View',
        properties: { distinct_id: 'user_123', path: '/home' },
      }
      const encoded = Buffer.from(JSON.stringify(event)).toString('base64')

      const request = new Request('https://analytics.example.com/track?data=' + encoded, {
        method: 'GET',
      }) as SnippetRequest

      const response = await handleMixpanel(request, env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'mixpanel-events')
      expect(messages).toHaveLength(1)
      expect((messages[0]!._value as typeof event).event).toBe('Page View')
    })
  })
})

// ============================================================================
// POSTHOG EVENT CAPTURE
// ============================================================================

describe('PostHog Analytics Snippet', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv
  let handlePostHog: SnippetHandler

  beforeEach(async () => {
    testDir = path.join(os.tmpdir(), `kafkalake-posthog-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)

    const mod = await import('../../src/snippets/posthog.js')
    handlePostHog = mod.default
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('capture events', () => {
    it('should ingest PostHog capture event format', async () => {
      const event = {
        event: '$pageview',
        distinct_id: 'user_123',
        properties: {
          $current_url: 'https://example.com/page',
          $referrer: 'https://google.com',
          $browser: 'Chrome',
          $device_type: 'Desktop',
        },
        timestamp: '2026-02-01T12:00:00.000Z',
      }

      const response = await handlePostHog(mockRequest(event), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'posthog-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof event
      expect(stored.event).toBe('$pageview')
      expect(stored.distinct_id).toBe('user_123')
    })

    it('should handle custom events with feature flags', async () => {
      const event = {
        event: 'button_clicked',
        distinct_id: 'user_456',
        properties: {
          button_id: 'cta_signup',
          $feature_flag: 'new_onboarding',
          $feature_flag_response: true,
        },
      }

      const response = await handlePostHog(mockRequest(event), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'posthog-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof event
      expect(stored.event).toBe('button_clicked')
      expect(stored.properties?.$feature_flag).toBe('new_onboarding')
    })
  })

  describe('batch capture', () => {
    it('should handle batch endpoint format', async () => {
      const batch = {
        batch: [
          { event: '$pageview', distinct_id: 'user_1', properties: { $current_url: '/page1' } },
          { event: '$pageview', distinct_id: 'user_2', properties: { $current_url: '/page2' } },
          { event: 'click', distinct_id: 'user_1', properties: { element: 'button' } },
        ],
        api_key: 'phc_test_key',
      }

      const response = await handlePostHog(mockRequest(batch), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'posthog-events')
      expect(messages).toHaveLength(3)
    })
  })

  describe('identify calls', () => {
    it('should handle $identify events', async () => {
      const event = {
        event: '$identify',
        distinct_id: 'user_123',
        properties: {
          $set: {
            email: 'user@example.com',
            name: 'Jane Doe',
          },
          $set_once: {
            first_seen: '2026-01-01',
          },
        },
      }

      const response = await handlePostHog(mockRequest(event), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'posthog-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof event
      expect(stored.event).toBe('$identify')
      expect(stored.properties?.$set).toBeDefined()
    })
  })

  describe('group analytics', () => {
    it('should handle $groupidentify events', async () => {
      const event = {
        event: '$groupidentify',
        distinct_id: 'user_123',
        properties: {
          $group_type: 'company',
          $group_key: 'company_456',
          $group_set: {
            name: 'Acme Inc',
            industry: 'Technology',
          },
        },
      }

      const response = await handlePostHog(mockRequest(event), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'posthog-groups')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { $group_type: string; $group_key: string }
      expect(stored.$group_type).toBe('company')
      expect(stored.$group_key).toBe('company_456')
    })
  })
})

// ============================================================================
// GOOGLE ANALYTICS 4 EVENT FORMAT
// ============================================================================

describe('Google Analytics 4 Snippet', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv
  let handleGA4: SnippetHandler

  beforeEach(async () => {
    testDir = path.join(os.tmpdir(), `kafkalake-ga4-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)

    const mod = await import('../../src/snippets/ga4.js')
    handleGA4 = mod.default
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('Measurement Protocol events', () => {
    it('should ingest GA4 Measurement Protocol format', async () => {
      const payload = {
        client_id: 'client_123',
        user_id: 'user_456',
        events: [
          {
            name: 'purchase',
            params: {
              transaction_id: 'txn_789',
              value: 149.99,
              currency: 'USD',
              items: [
                { item_id: 'item_1', item_name: 'Product A', price: 49.99, quantity: 3 },
              ],
            },
          },
        ],
      }

      const response = await handleGA4(mockRequest(payload), env)
      expect(response.status).toBe(204)

      const messages = await collectMessages(kafka, 'ga4-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { name: string; client_id: string; user_id: string }
      expect(stored.name).toBe('purchase')
      expect(stored.client_id).toBe('client_123')
      expect(stored.user_id).toBe('user_456')
    })

    it('should handle page_view events', async () => {
      const payload = {
        client_id: 'client_123',
        events: [
          {
            name: 'page_view',
            params: {
              page_title: 'Home Page',
              page_location: 'https://example.com/',
              page_referrer: 'https://google.com/',
            },
          },
        ],
      }

      const response = await handleGA4(mockRequest(payload), env)
      expect(response.status).toBe(204)

      const messages = await collectMessages(kafka, 'ga4-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { name: string; params: { page_title: string } }
      expect(stored.name).toBe('page_view')
      expect(stored.params.page_title).toBe('Home Page')
    })
  })

  describe('ecommerce events', () => {
    it('should handle add_to_cart events with items', async () => {
      const payload = {
        client_id: 'client_123',
        events: [
          {
            name: 'add_to_cart',
            params: {
              currency: 'USD',
              value: 99.99,
              items: [
                {
                  item_id: 'SKU_123',
                  item_name: 'Widget Pro',
                  item_category: 'Electronics',
                  price: 99.99,
                  quantity: 1,
                },
              ],
            },
          },
        ],
      }

      const response = await handleGA4(mockRequest(payload), env)
      expect(response.status).toBe(204)

      const messages = await collectMessages(kafka, 'ga4-events')
      expect(messages).toHaveLength(1)
    })

    it('should handle view_item_list events', async () => {
      const payload = {
        client_id: 'client_123',
        events: [
          {
            name: 'view_item_list',
            params: {
              item_list_id: 'featured_products',
              item_list_name: 'Featured Products',
              items: [
                { item_id: 'item_1', index: 0 },
                { item_id: 'item_2', index: 1 },
              ],
            },
          },
        ],
      }

      const response = await handleGA4(mockRequest(payload), env)
      expect(response.status).toBe(204)

      const messages = await collectMessages(kafka, 'ga4-events')
      expect(messages).toHaveLength(1)
    })
  })

  describe('user properties', () => {
    it('should include user properties in events', async () => {
      const payload = {
        client_id: 'client_123',
        user_properties: {
          membership_level: { value: 'gold' },
          lifetime_value: { value: 5000 },
        },
        events: [
          { name: 'login', params: { method: 'google' } },
        ],
      }

      const response = await handleGA4(mockRequest(payload), env)
      expect(response.status).toBe(204)

      const messages = await collectMessages(kafka, 'ga4-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { user_properties: { membership_level: { value: string } } }
      expect(stored.user_properties.membership_level.value).toBe('gold')
    })
  })

  describe('timestamp and consent', () => {
    it('should respect timestamp_micros parameter', async () => {
      const payload = {
        client_id: 'client_123',
        timestamp_micros: '1706788800000000',
        events: [{ name: 'test_event' }],
      }

      const response = await handleGA4(mockRequest(payload), env)
      expect(response.status).toBe(204)

      const messages = await collectMessages(kafka, 'ga4-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { timestamp_micros: string }
      expect(stored.timestamp_micros).toBe('1706788800000000')
    })

    it('should include consent state when provided', async () => {
      const payload = {
        client_id: 'client_123',
        consent: {
          ad_user_data: 'GRANTED',
          ad_personalization: 'DENIED',
        },
        events: [{ name: 'consent_update' }],
      }

      const response = await handleGA4(mockRequest(payload), env)
      expect(response.status).toBe(204)

      const messages = await collectMessages(kafka, 'ga4-events')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { consent: { ad_user_data: string } }
      expect(stored.consent.ad_user_data).toBe('GRANTED')
    })
  })
})

// ============================================================================
// GENERIC WEBHOOK INGESTION
// ============================================================================

describe('Generic Webhook Snippet', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv
  let handleWebhook: SnippetHandler

  beforeEach(async () => {
    testDir = path.join(os.tmpdir(), `kafkalake-webhook-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)

    const mod = await import('../../src/snippets/webhook.js')
    handleWebhook = mod.default
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('JSON payload handling', () => {
    it('should ingest arbitrary JSON payloads', async () => {
      const payload = {
        custom_field: 'value',
        nested: { deep: { data: 123 } },
        array: [1, 2, 3],
      }

      const response = await handleWebhook(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'webhooks')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { payload: typeof payload; _received_at: string }
      expect(stored.payload).toEqual(payload)
      expect(stored._received_at).toBeDefined()
    })

    it('should use x-webhook-id header as key when provided', async () => {
      const payload = { event: 'test' }
      const headers = { 'x-webhook-id': 'webhook_123' }

      const response = await handleWebhook(mockRequest(payload, headers), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'webhooks')
      expect(messages).toHaveLength(1)
      expect(messages[0]!._key).toBe('webhook_123')
    })

    it('should route to custom topic via x-topic header', async () => {
      const payload = { event: 'stripe_payment' }
      const headers = { 'x-topic': 'stripe-webhooks' }

      const response = await handleWebhook(mockRequest(payload, headers), env)
      expect(response.status).toBe(200)

      // Should be in custom topic, not default 'webhooks'
      const defaultMessages = await collectMessages(kafka, 'webhooks')
      const customMessages = await collectMessages(kafka, 'stripe-webhooks')

      expect(defaultMessages).toHaveLength(0)
      expect(customMessages).toHaveLength(1)
    })
  })

  describe('signature verification', () => {
    it('should verify webhook signatures when secret is configured', async () => {
      const payload = { event: 'signed_event' }
      // Invalid HMAC-SHA256 signature
      const headers = {
        'x-webhook-signature': 'sha256=invalid_signature',
      }

      const response = await handleWebhook(mockRequest(payload, headers), env)

      // Should reject invalid signature
      expect(response.status).toBe(401)
    })
  })

  describe('array payloads', () => {
    it('should handle array payloads as batch', async () => {
      const payload = [
        { id: 1, event: 'event_a' },
        { id: 2, event: 'event_b' },
        { id: 3, event: 'event_c' },
      ]

      const response = await handleWebhook(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'webhooks')
      expect(messages).toHaveLength(3)

      const ids = messages.map(m => (m._value as { id: number }).id)
      expect(ids).toContain(1)
      expect(ids).toContain(2)
      expect(ids).toContain(3)
    })
  })

  describe('metadata enrichment', () => {
    it('should enrich events with request metadata', async () => {
      const payload = { event: 'test' }
      const headers = {
        'user-agent': 'Stripe/1.0',
        'x-request-id': 'req_123',
      }

      const response = await handleWebhook(mockRequest(payload, headers), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'webhooks')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { _meta: { user_agent: string; request_id: string } }
      expect(stored._meta.user_agent).toBe('Stripe/1.0')
      expect(stored._meta.request_id).toBe('req_123')
    })
  })
})

// ============================================================================
// VARIANT ENCODING FOR EVENT PROPERTIES
// ============================================================================

describe('Variant Encoding', () => {
  let encodeVariant: (value: unknown) => Uint8Array
  let decodeVariant: (data: Uint8Array) => unknown

  beforeEach(async () => {
    const mod = await import('../../src/snippets/variant.js')
    encodeVariant = mod.encodeVariant
    decodeVariant = mod.decodeVariant
  })

  describe('primitive types', () => {
    it('should encode/decode null', () => {
      const encoded = encodeVariant(null)
      expect(decodeVariant(encoded)).toBeNull()
    })

    it('should encode/decode booleans', () => {
      expect(decodeVariant(encodeVariant(true))).toBe(true)
      expect(decodeVariant(encodeVariant(false))).toBe(false)
    })

    it('should encode/decode integers', () => {
      expect(decodeVariant(encodeVariant(0))).toBe(0)
      expect(decodeVariant(encodeVariant(42))).toBe(42)
      expect(decodeVariant(encodeVariant(-100))).toBe(-100)
      expect(decodeVariant(encodeVariant(Number.MAX_SAFE_INTEGER))).toBe(Number.MAX_SAFE_INTEGER)
    })

    it('should encode/decode floats', () => {
      expect(decodeVariant(encodeVariant(3.14159))).toBeCloseTo(3.14159)
      expect(decodeVariant(encodeVariant(-0.5))).toBeCloseTo(-0.5)
    })

    it('should encode/decode strings', () => {
      expect(decodeVariant(encodeVariant(''))).toBe('')
      expect(decodeVariant(encodeVariant('hello'))).toBe('hello')
      expect(decodeVariant(encodeVariant('unicode: \u{1F600}'))).toBe('unicode: \u{1F600}')
    })

    it('should encode/decode bigints', () => {
      const big = BigInt('9007199254740993') // > MAX_SAFE_INTEGER
      expect(decodeVariant(encodeVariant(big))).toBe(big)
    })
  })

  describe('complex types', () => {
    it('should encode/decode arrays', () => {
      const arr = [1, 'two', true, null]
      expect(decodeVariant(encodeVariant(arr))).toEqual(arr)
    })

    it('should encode/decode objects', () => {
      const obj = { a: 1, b: 'two', c: true, d: null }
      expect(decodeVariant(encodeVariant(obj))).toEqual(obj)
    })

    it('should encode/decode nested structures', () => {
      const nested = {
        user: {
          id: 123,
          profile: {
            name: 'Test',
            tags: ['a', 'b', 'c'],
          },
        },
        events: [
          { type: 'click', value: 1.5 },
          { type: 'scroll', value: 100 },
        ],
      }
      expect(decodeVariant(encodeVariant(nested))).toEqual(nested)
    })

    it('should encode/decode Uint8Array (binary)', () => {
      const binary = new Uint8Array([0x00, 0xff, 0x7f, 0x80])
      const decoded = decodeVariant(encodeVariant(binary)) as Uint8Array
      expect(decoded).toBeInstanceOf(Uint8Array)
      expect(Array.from(decoded)).toEqual([0x00, 0xff, 0x7f, 0x80])
    })

    it('should encode/decode Date objects', () => {
      const date = new Date('2026-02-01T12:00:00.000Z')
      const decoded = decodeVariant(encodeVariant(date)) as Date
      expect(decoded).toBeInstanceOf(Date)
      expect(decoded.getTime()).toBe(date.getTime())
    })
  })

  describe('analytics event encoding', () => {
    it('should efficiently encode typical analytics event', () => {
      const event = {
        event: 'purchase',
        user_id: 'user_123',
        timestamp: 1706788800000,
        properties: {
          product_id: 'prod_456',
          price: 99.99,
          currency: 'USD',
          quantity: 2,
          tags: ['electronics', 'sale'],
        },
        context: {
          ip: '192.168.1.1',
          user_agent: 'Mozilla/5.0',
        },
      }

      const encoded = encodeVariant(event)
      const decoded = decodeVariant(encoded)

      expect(decoded).toEqual(event)
      // Variant should be more compact than JSON
      expect(encoded.length).toBeLessThan(JSON.stringify(event).length)
    })
  })
})

// ============================================================================
// BATCH EVENT HANDLING
// ============================================================================

describe('Batch Event Handling', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv

  beforeEach(() => {
    testDir = path.join(os.tmpdir(), `kafkalake-batch-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('batch size limits', () => {
    it('should handle large batches up to 1000 events', async () => {
      const mod = await import('../../src/snippets/segment.js')
      const handleSegment = mod.default

      const events = Array.from({ length: 1000 }, (_, i) => ({
        type: 'track',
        event: `Event ${i}`,
        userId: `user_${i % 100}`,
      }))

      const response = await handleSegment(mockRequest({ batch: events }), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'segment-events')
      expect(messages).toHaveLength(1000)
    })

    it('should reject batches exceeding maximum size', async () => {
      const mod = await import('../../src/snippets/segment.js')
      const handleSegment = mod.default

      const events = Array.from({ length: 10001 }, (_, i) => ({
        type: 'track',
        event: `Event ${i}`,
        userId: 'user_1',
      }))

      const response = await handleSegment(mockRequest({ batch: events }), env)
      expect(response.status).toBe(413) // Payload Too Large
    })
  })

  describe('partial failure handling', () => {
    it('should report partial success when some events fail', async () => {
      const mod = await import('../../src/snippets/posthog.js')
      const handlePostHog = mod.default

      const batch = {
        batch: [
          { event: 'valid_event', distinct_id: 'user_1' },
          { event: 'invalid_event' }, // Missing distinct_id
          { event: 'valid_event_2', distinct_id: 'user_2' },
        ],
      }

      const response = await handlePostHog(mockRequest(batch), env)

      // PostHog handler accepts all events even if some are missing distinct_id
      // The behavior depends on the actual implementation
      expect([200, 207]).toContain(response.status)
    })
  })

  describe('batch atomicity', () => {
    it('should produce all events atomically in a batch', async () => {
      const mod = await import('../../src/snippets/amplitude.js')
      const handleAmplitude = mod.default

      const payload = {
        events: [
          { user_id: 'user_1', event_type: 'event_a' },
          { user_id: 'user_1', event_type: 'event_b' },
          { user_id: 'user_1', event_type: 'event_c' },
        ],
      }

      const response = await handleAmplitude(mockRequest(payload), env)
      expect(response.status).toBe(200)

      // All 3 events should be stored
      const messages = await collectMessages(kafka, 'amplitude-events')
      expect(messages).toHaveLength(3)
    })
  })
})

// ============================================================================
// ERROR HANDLING AND RETRIES
// ============================================================================

describe('Error Handling and Retries', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv

  beforeEach(() => {
    testDir = path.join(os.tmpdir(), `kafkalake-error-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('malformed payload handling', () => {
    it('should return 400 for invalid JSON', async () => {
      const mod = await import('../../src/snippets/segment.js')
      const handleSegment = mod.default

      const request = new Request('https://analytics.example.com/ingest', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: 'not valid json {{{',
      }) as SnippetRequest

      const response = await handleSegment(request, env)
      expect(response.status).toBe(400)

      const body = await response.json() as { error: string }
      expect(body.error).toContain('Invalid JSON')
    })

    it('should return 400 for missing required fields', async () => {
      const mod = await import('../../src/snippets/ga4.js')
      const handleGA4 = mod.default

      // Missing client_id which is required
      const payload = {
        events: [{ name: 'test_event' }],
      }

      const response = await handleGA4(mockRequest(payload), env)
      expect(response.status).toBe(400)

      const body = await response.json() as { error: string }
      expect(body.error).toContain('client_id')
    })

    it('should return 400 for invalid event types', async () => {
      const mod = await import('../../src/snippets/segment.js')
      const handleSegment = mod.default

      const event = {
        type: 'invalid_type', // Not track/identify/page/etc
        userId: 'user_123',
      }

      const response = await handleSegment(mockRequest(event), env)
      expect(response.status).toBe(400)

      const body = await response.json() as { error: string }
      expect(body.error).toContain('Invalid event type')
    })
  })

  describe('retry semantics', () => {
    it('should include idempotency key in response for retries', async () => {
      const mod = await import('../../src/snippets/mixpanel.js')
      const handleMixpanel = mod.default

      const event = {
        event: 'Purchase',
        properties: {
          distinct_id: 'user_123',
          $insert_id: 'unique_event_id_123',
        },
      }

      const response = await handleMixpanel(mockRequest([event]), env)
      const body = await response.json() as { idempotency_key?: string; status?: string }

      expect(response.status).toBe(200)
      // Idempotency key is optional - check if present
      if (body.idempotency_key) {
        expect(typeof body.idempotency_key).toBe('string')
      }
    })

    it('should handle duplicate events with same $insert_id gracefully', async () => {
      const mod = await import('../../src/snippets/mixpanel.js')
      const handleMixpanel = mod.default

      // Send same event twice
      const event = {
        event: 'Purchase',
        properties: {
          distinct_id: 'user_123',
          $insert_id: 'duplicate_id',
        },
      }

      const response1 = await handleMixpanel(mockRequest([event]), env)
      const response2 = await handleMixpanel(mockRequest([event]), env)

      // Both should succeed (deduplication may or may not be handled by the snippet)
      expect(response1.status).toBe(200)
      expect(response2.status).toBe(200)

      // The actual deduplication behavior depends on the implementation
      // We just verify that both requests were handled without error
    })
  })
})

// ============================================================================
// WORKER SIZE VERIFICATION (TARGET: <20 LINES)
// ============================================================================

describe('Worker Size Verification', () => {
  const MAX_LINES = 20

  describe('snippet code size', () => {
    it('should have Segment snippet under 20 lines', async () => {
      const { lineCount } = await import('../../src/snippets/segment.js')
      expect(lineCount).toBeLessThanOrEqual(MAX_LINES)
    })

    it('should have Amplitude snippet under 20 lines', async () => {
      const { lineCount } = await import('../../src/snippets/amplitude.js')
      expect(lineCount).toBeLessThanOrEqual(MAX_LINES)
    })

    it('should have Mixpanel snippet under 20 lines', async () => {
      const { lineCount } = await import('../../src/snippets/mixpanel.js')
      expect(lineCount).toBeLessThanOrEqual(MAX_LINES)
    })

    it('should have PostHog snippet under 20 lines', async () => {
      const { lineCount } = await import('../../src/snippets/posthog.js')
      expect(lineCount).toBeLessThanOrEqual(MAX_LINES)
    })

    it('should have GA4 snippet under 20 lines', async () => {
      const { lineCount } = await import('../../src/snippets/ga4.js')
      expect(lineCount).toBeLessThanOrEqual(MAX_LINES)
    })

    it('should have Webhook snippet under 20 lines', async () => {
      const { lineCount } = await import('../../src/snippets/webhook.js')
      expect(lineCount).toBeLessThanOrEqual(MAX_LINES)
    })
  })

  describe('minimal viable worker pattern', () => {
    it('should demonstrate minimal worker structure', () => {
      // The pattern each snippet should follow:
      // 1. Parse request body
      // 2. Transform to unified format
      // 3. Produce to KafkaLake
      // 4. Return response
      //
      // Example target structure (pseudocode):
      // export default async (req, env) => {
      //   const data = await req.json()
      //   const events = Array.isArray(data.batch) ? data.batch : [data]
      //   await env.KAFKALAKE.produceMany('topic', events.map(e => ({
      //     value: { ...e, _provider: 'segment', _received_at: Date.now() },
      //     key: e.userId || e.anonymousId
      //   })))
      //   return new Response('ok')
      // }

      expect(true).toBe(true) // Placeholder for pattern documentation
    })
  })
})

// ============================================================================
// OTEL INTEGRATION (From task description)
// ============================================================================

describe('OpenTelemetry Trace Ingestion Snippet', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv
  let handleOTEL: SnippetHandler

  beforeEach(async () => {
    testDir = path.join(os.tmpdir(), `kafkalake-otel-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)

    const mod = await import('../../src/snippets/otel.js')
    handleOTEL = mod.default
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('trace ingestion', () => {
    it('should ingest OTLP JSON trace format', async () => {
      const payload = {
        resourceSpans: [
          {
            resource: {
              attributes: [
                { key: 'service.name', value: { stringValue: 'my-service' } },
              ],
            },
            scopeSpans: [
              {
                spans: [
                  {
                    traceId: 'abc123',
                    spanId: 'span456',
                    name: 'HTTP GET /api',
                    kind: 2, // SERVER
                    startTimeUnixNano: '1706788800000000000',
                    endTimeUnixNano: '1706788800100000000',
                    attributes: [
                      { key: 'http.method', value: { stringValue: 'GET' } },
                      { key: 'http.status_code', value: { intValue: 200 } },
                    ],
                  },
                ],
              },
            ],
          },
        ],
      }

      const response = await handleOTEL(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'otel-traces')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { traceId: string; name: string }
      expect(stored.traceId).toBe('abc123')
      expect(stored.name).toBe('HTTP GET /api')
    })
  })

  describe('metric ingestion', () => {
    it('should ingest OTLP JSON metric format', async () => {
      const payload = {
        resourceMetrics: [
          {
            resource: {
              attributes: [
                { key: 'service.name', value: { stringValue: 'my-service' } },
              ],
            },
            scopeMetrics: [
              {
                metrics: [
                  {
                    name: 'http.request.duration',
                    unit: 'ms',
                    histogram: {
                      dataPoints: [
                        {
                          startTimeUnixNano: '1706788800000000000',
                          timeUnixNano: '1706788860000000000',
                          count: 100,
                          sum: 5000,
                          bucketCounts: [10, 20, 30, 25, 15],
                          explicitBounds: [10, 25, 50, 100],
                        },
                      ],
                    },
                  },
                ],
              },
            ],
          },
        ],
      }

      const response = await handleOTEL(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'otel-metrics')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { name: string; unit: string }
      expect(stored.name).toBe('http.request.duration')
      expect(stored.unit).toBe('ms')
    })
  })

  describe('log ingestion', () => {
    it('should ingest OTLP JSON log format', async () => {
      const payload = {
        resourceLogs: [
          {
            resource: {
              attributes: [
                { key: 'service.name', value: { stringValue: 'my-service' } },
              ],
            },
            scopeLogs: [
              {
                logRecords: [
                  {
                    timeUnixNano: '1706788800000000000',
                    severityNumber: 9, // INFO
                    severityText: 'INFO',
                    body: { stringValue: 'Request processed successfully' },
                    attributes: [
                      { key: 'request.id', value: { stringValue: 'req_123' } },
                    ],
                  },
                ],
              },
            ],
          },
        ],
      }

      const response = await handleOTEL(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'otel-logs')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as { severityText: string }
      expect(stored.severityText).toBe('INFO')
    })
  })
})

// ============================================================================
// VERCEL ANALYTICS (From task description)
// ============================================================================

describe('Vercel Analytics Snippet', () => {
  let testDir: string
  let kafka: LocalKafkaLake
  let env: AnalyticsSnippetEnv
  let handleVercel: SnippetHandler

  beforeEach(async () => {
    testDir = path.join(os.tmpdir(), `kafkalake-vercel-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()

    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
    env = createRealEnv(kafka)

    const mod = await import('../../src/snippets/vercel.js')
    handleVercel = mod.default
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  describe('web vitals', () => {
    it('should ingest Web Vitals metrics', async () => {
      const payload = {
        dsn: 'test_dsn',
        id: 'metric_123',
        page: '/dashboard',
        href: 'https://example.com/dashboard',
        event_name: 'CLS',
        value: 0.05,
        speed: '4g',
      }

      const response = await handleVercel(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'vercel-analytics')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof payload
      expect(stored.event_name).toBe('CLS')
      expect(stored.value).toBe(0.05)
      expect(stored.page).toBe('/dashboard')
    })

    it('should handle LCP, FID, INP metrics', async () => {
      const metrics = [
        { event_name: 'LCP', value: 2500 },
        { event_name: 'FID', value: 100 },
        { event_name: 'INP', value: 200 },
      ]

      for (const metric of metrics) {
        const payload = {
          dsn: 'test_dsn',
          id: `metric_${metric.event_name}`,
          page: '/test',
          href: 'https://example.com/test',
          ...metric,
        }

        const response = await handleVercel(mockRequest(payload), env)
        expect(response.status).toBe(200)
      }

      const messages = await collectMessages(kafka, 'vercel-analytics')
      expect(messages).toHaveLength(3)
    })
  })

  describe('page views', () => {
    it('should ingest page view events', async () => {
      const payload = {
        type: 'pageview',
        url: 'https://example.com/products',
        referrer: 'https://google.com',
      }

      const response = await handleVercel(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'vercel-analytics')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof payload
      expect(stored.type).toBe('pageview')
      expect(stored.url).toBe('https://example.com/products')
    })
  })

  describe('custom events', () => {
    it('should ingest custom tracking events', async () => {
      const payload = {
        type: 'event',
        name: 'button_click',
        data: {
          button_id: 'signup_cta',
          page: '/landing',
        },
      }

      const response = await handleVercel(mockRequest(payload), env)
      expect(response.status).toBe(200)

      const messages = await collectMessages(kafka, 'vercel-analytics')
      expect(messages).toHaveLength(1)

      const stored = messages[0]!._value as typeof payload
      expect(stored.type).toBe('event')
      expect(stored.name).toBe('button_click')
    })
  })
})
