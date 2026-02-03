/**
 * Unit tests for topic pattern subscription
 *
 * Tests for:
 * - Subscribe to topics matching pattern (e.g., 'events.*')
 * - Wildcard patterns (* and **)
 * - Pattern matching with prefixes and suffixes
 * - List topics matching pattern
 * - Consume from multiple topics via pattern
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { KafkaLakeClient } from '../../src/client/index.js'
import { matchTopicPattern, topicMatchesPattern } from '../../src/utils/topic-patterns.js'
import { uniqueTestId } from '../lib/unique-id.js'

describe('Topic Pattern Matching', () => {
  describe('topicMatchesPattern()', () => {
    describe('single segment wildcard (*)', () => {
      it('should match single segment with *', () => {
        expect(topicMatchesPattern('events.click', 'events.*')).toBe(true)
        expect(topicMatchesPattern('events.purchase', 'events.*')).toBe(true)
        expect(topicMatchesPattern('events.view', 'events.*')).toBe(true)
      })

      it('should not match multiple segments with single *', () => {
        expect(topicMatchesPattern('events.user.click', 'events.*')).toBe(false)
        expect(topicMatchesPattern('events.app.error', 'events.*')).toBe(false)
      })

      it('should match * in the middle', () => {
        expect(topicMatchesPattern('app.events.log', 'app.*.log')).toBe(true)
        expect(topicMatchesPattern('app.metrics.log', 'app.*.log')).toBe(true)
        expect(topicMatchesPattern('app.errors.log', 'app.*.log')).toBe(true)
      })

      it('should not match empty segment with *', () => {
        expect(topicMatchesPattern('events.', 'events.*')).toBe(false)
        expect(topicMatchesPattern('events', 'events.*')).toBe(false)
      })

      it('should match * at the beginning', () => {
        expect(topicMatchesPattern('user.events', '*.events')).toBe(true)
        expect(topicMatchesPattern('system.events', '*.events')).toBe(true)
      })
    })

    describe('multi-segment wildcard (**)', () => {
      it('should match multiple segments with **', () => {
        expect(topicMatchesPattern('logs.app.error', 'logs.**')).toBe(true)
        expect(topicMatchesPattern('logs.system.info', 'logs.**')).toBe(true)
        expect(topicMatchesPattern('logs.user.auth.login', 'logs.**')).toBe(true)
      })

      it('should match single segment with ** (includes single)', () => {
        expect(topicMatchesPattern('logs.error', 'logs.**')).toBe(true)
        expect(topicMatchesPattern('logs.info', 'logs.**')).toBe(true)
      })

      it('should match ** in the middle', () => {
        expect(topicMatchesPattern('app.user.auth.events', 'app.**.events')).toBe(true)
        expect(topicMatchesPattern('app.system.events', 'app.**.events')).toBe(true)
        expect(topicMatchesPattern('app.events', 'app.**.events')).toBe(false) // ** requires at least one segment
      })

      it('should match ** at the beginning', () => {
        expect(topicMatchesPattern('user.system.logs', '**.logs')).toBe(true)
        expect(topicMatchesPattern('app.logs', '**.logs')).toBe(true)
      })
    })

    describe('exact matching', () => {
      it('should match exact topic names', () => {
        expect(topicMatchesPattern('events', 'events')).toBe(true)
        expect(topicMatchesPattern('events.click', 'events.click')).toBe(true)
      })

      it('should not match different topics', () => {
        expect(topicMatchesPattern('events', 'logs')).toBe(false)
        expect(topicMatchesPattern('events.click', 'events.view')).toBe(false)
      })
    })

    describe('edge cases', () => {
      it('should handle special regex characters', () => {
        expect(topicMatchesPattern('events.user-click', 'events.user-*')).toBe(true)
        expect(topicMatchesPattern('events.user_click', 'events.user_*')).toBe(true)
      })

      it('should handle empty strings', () => {
        expect(topicMatchesPattern('', '')).toBe(true)
        expect(topicMatchesPattern('', '*')).toBe(false)
        expect(topicMatchesPattern('events', '')).toBe(false)
      })

      it('should be case sensitive', () => {
        expect(topicMatchesPattern('Events.Click', 'events.*')).toBe(false)
        expect(topicMatchesPattern('EVENTS.CLICK', 'events.*')).toBe(false)
      })
    })
  })

  describe('matchTopicPattern()', () => {
    const topics = [
      'events.click',
      'events.purchase',
      'events.view',
      'events.user.login',
      'events.user.logout',
      'logs.app.error',
      'logs.app.warn',
      'logs.system.info',
      'metrics.cpu',
      'metrics.memory',
    ]

    it('should return topics matching single wildcard', () => {
      const matched = matchTopicPattern(topics, 'events.*')
      expect(matched).toEqual(['events.click', 'events.purchase', 'events.view'])
    })

    it('should return topics matching multi-segment wildcard', () => {
      const matched = matchTopicPattern(topics, 'events.**')
      expect(matched).toEqual([
        'events.click',
        'events.purchase',
        'events.view',
        'events.user.login',
        'events.user.logout',
      ])
    })

    it('should return topics matching pattern in the middle', () => {
      const matched = matchTopicPattern(topics, 'logs.*.error')
      expect(matched).toEqual(['logs.app.error'])
    })

    it('should return all topics for ** pattern', () => {
      const matched = matchTopicPattern(topics, '**')
      expect(matched).toEqual(topics)
    })

    it('should return empty array when no match', () => {
      const matched = matchTopicPattern(topics, 'nonexistent.*')
      expect(matched).toEqual([])
    })

    it('should return exact match', () => {
      const matched = matchTopicPattern(topics, 'metrics.cpu')
      expect(matched).toEqual(['metrics.cpu'])
    })
  })
})

describe('KafkaLakeClient Pattern Subscription', () => {
  let client: KafkaLakeClient
  let testId: string

  beforeEach(async () => {
    // Use unique topic prefix for test isolation
    testId = `test${uniqueTestId()}`
    client = new KafkaLakeClient()

    // Create test topics with messages using unique prefix
    await client.produce(`${testId}.events.click`, { action: 'click', element: 'button' })
    await client.produce(`${testId}.events.purchase`, { action: 'purchase', item: 'widget' })
    await client.produce(`${testId}.events.view`, { action: 'view', page: 'home' })
    await client.produce(`${testId}.events.user.login`, { action: 'login', userId: 'user1' })
    await client.produce(`${testId}.events.user.logout`, { action: 'logout', userId: 'user1' })
    await client.produce(`${testId}.logs.app.error`, { level: 'error', message: 'oops' })
    await client.produce(`${testId}.logs.app.warn`, { level: 'warn', message: 'warning' })
    await client.produce(`${testId}.logs.system.info`, { level: 'info', message: 'started' })
  })

  describe('listTopicsByPattern()', () => {
    it('should list topics matching single wildcard pattern', async () => {
      const topics = await client.listTopicsByPattern(`${testId}.events.*`)
      expect(topics).toContain(`${testId}.events.click`)
      expect(topics).toContain(`${testId}.events.purchase`)
      expect(topics).toContain(`${testId}.events.view`)
      expect(topics).not.toContain(`${testId}.events.user.login`)
    })

    it('should list topics matching multi-segment wildcard pattern', async () => {
      const topics = await client.listTopicsByPattern(`${testId}.events.**`)
      expect(topics).toContain(`${testId}.events.click`)
      expect(topics).toContain(`${testId}.events.purchase`)
      expect(topics).toContain(`${testId}.events.user.login`)
      expect(topics).toContain(`${testId}.events.user.logout`)
    })

    it('should list topics matching prefix wildcard', async () => {
      const topics = await client.listTopicsByPattern(`${testId}.logs.**`)
      expect(topics).toContain(`${testId}.logs.app.error`)
      expect(topics).toContain(`${testId}.logs.app.warn`)
      expect(topics).toContain(`${testId}.logs.system.info`)
    })
  })

  describe('findByPattern()', () => {
    it('should find messages across multiple topics matching pattern', async () => {
      const messages = []
      for await (const msg of client.findByPattern<{ action: string }>(`${testId}.events.*`)) {
        messages.push(msg)
      }

      // Should have messages from events.click, events.purchase, events.view
      expect(messages.length).toBe(3)
      const actions = messages.map(m => m._value.action)
      expect(actions).toContain('click')
      expect(actions).toContain('purchase')
      expect(actions).toContain('view')
    })

    it('should find messages with filter across pattern-matched topics', async () => {
      const messages = []
      for await (const msg of client.findByPattern<{ level: string }>(`${testId}.logs.**`, { level: 'error' })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(1)
      expect(messages[0]._value.level).toBe('error')
    })

    it('should return empty when no topics match pattern', async () => {
      const messages = []
      for await (const msg of client.findByPattern('nonexistent.*')) {
        messages.push(msg)
      }

      expect(messages.length).toBe(0)
    })
  })

  describe('subscribePattern()', () => {
    it('should subscribe to topics matching pattern', async () => {
      const subscription = await client.subscribePattern(`${testId}.events.*`)

      expect(subscription.topics).toContain(`${testId}.events.click`)
      expect(subscription.topics).toContain(`${testId}.events.purchase`)
      expect(subscription.topics).toContain(`${testId}.events.view`)
      expect(subscription.pattern).toBe(`${testId}.events.*`)
    })

    it('should allow consuming from pattern subscription', async () => {
      const subscription = await client.subscribePattern(`${testId}.events.*`)

      const messages = []
      for await (const msg of subscription.consume<{ action: string }>()) {
        messages.push(msg)
      }

      expect(messages.length).toBe(3)
    })

    it('should track which topic each message came from', async () => {
      const subscription = await client.subscribePattern(`${testId}.events.*`)

      const messagesByTopic = new Map<string, unknown[]>()
      for await (const msg of subscription.consume<{ action: string }>()) {
        const topic = msg._topic // Extended message includes source topic
        if (!messagesByTopic.has(topic)) {
          messagesByTopic.set(topic, [])
        }
        messagesByTopic.get(topic)!.push(msg._value)
      }

      expect(messagesByTopic.has(`${testId}.events.click`)).toBe(true)
      expect(messagesByTopic.has(`${testId}.events.purchase`)).toBe(true)
      expect(messagesByTopic.has(`${testId}.events.view`)).toBe(true)
    })
  })
})

describe('Consumer Topic Pattern Support', () => {
  let client: KafkaLakeClient
  let testId: string

  beforeEach(async () => {
    // Use unique topic prefix for test isolation
    testId = `wf${uniqueTestId()}`
    client = new KafkaLakeClient()

    // Create test topics
    await client.produce(`${testId}.workflow.started`, { type: 'started', workflowId: 'w1' })
    await client.produce(`${testId}.workflow.completed`, { type: 'completed', workflowId: 'w1' })
    await client.produce(`${testId}.workflow.failed`, { type: 'failed', workflowId: 'w2' })
    await client.produce(`${testId}.workflow.step.started`, { type: 'step_started', workflowId: 'w1' })
    await client.produce(`${testId}.workflow.step.completed`, { type: 'step_completed', workflowId: 'w1' })
  })

  describe('subscribe with topicPattern', () => {
    it('should subscribe to topics using pattern', async () => {
      const consumer = client.consumer({ groupId: `test-group-${testId}` })

      await consumer.subscribe({ topicPattern: `${testId}.workflow.*` })

      const subscriptions = consumer.getSubscribedTopics()
      expect(subscriptions).toContain(`${testId}.workflow.started`)
      expect(subscriptions).toContain(`${testId}.workflow.completed`)
      expect(subscriptions).toContain(`${testId}.workflow.failed`)
      expect(subscriptions).not.toContain(`${testId}.workflow.step.started`)
    })

    it('should subscribe to nested topics using ** pattern', async () => {
      const consumer = client.consumer({ groupId: `test-group-2-${testId}` })

      await consumer.subscribe({ topicPattern: `${testId}.workflow.**` })

      const subscriptions = consumer.getSubscribedTopics()
      expect(subscriptions).toContain(`${testId}.workflow.started`)
      expect(subscriptions).toContain(`${testId}.workflow.completed`)
      expect(subscriptions).toContain(`${testId}.workflow.step.started`)
      expect(subscriptions).toContain(`${testId}.workflow.step.completed`)
    })

    it('should support combining explicit topics and patterns', async () => {
      const consumer = client.consumer({ groupId: `test-group-3-${testId}` })

      await consumer.subscribe({
        topics: ['other-topic'],
        topicPattern: `${testId}.workflow.*`,
      })

      const subscriptions = consumer.getSubscribedTopics()
      expect(subscriptions).toContain('other-topic')
      expect(subscriptions).toContain(`${testId}.workflow.started`)
    })
  })
})
