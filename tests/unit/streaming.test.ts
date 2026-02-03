/**
 * Tests for SSE/WebSocket streaming functionality
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { KafkaLakeClient, createClient } from '../../src/client/index.js'
import type { KafkaLakeMessage, StreamOptions } from '../../src/types.js'

describe('Streaming', () => {
  let client: KafkaLakeClient

  beforeEach(() => {
    client = createClient()
  })

  describe('stream() method', () => {
    it('should stream existing messages', async () => {
      const topic = 'test-stream-existing'

      // Produce some messages
      await client.produce(topic, { id: 1, data: 'first' })
      await client.produce(topic, { id: 2, data: 'second' })
      await client.produce(topic, { id: 3, data: 'third' })

      // Stream messages (non-follow mode for deterministic test)
      const messages: KafkaLakeMessage<{ id: number; data: string }>[] = []
      const iterator = client.stream<{ id: number; data: string }>(topic, { follow: false })

      // Collect messages with a timeout
      const collectPromise = (async () => {
        for await (const msg of iterator) {
          messages.push(msg)
          if (messages.length >= 3) break
        }
      })()

      // Wait for collection or timeout
      await Promise.race([
        collectPromise,
        new Promise((resolve) => setTimeout(resolve, 500)),
      ])

      expect(messages.length).toBe(3)
      expect(messages[0]._value.id).toBe(1)
      expect(messages[1]._value.id).toBe(2)
      expect(messages[2]._value.id).toBe(3)
    })

    it('should stream from a specific offset', async () => {
      const topic = 'test-stream-offset'

      // Produce some messages
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })
      await client.produce(topic, { id: 3 })

      // Stream from offset 1 (skip first message)
      const messages: KafkaLakeMessage<{ id: number }>[] = []
      const iterator = client.stream<{ id: number }>(topic, {
        offset: 1n,
        follow: false,
      })

      const collectPromise = (async () => {
        for await (const msg of iterator) {
          messages.push(msg)
          if (messages.length >= 2) break
        }
      })()

      await Promise.race([
        collectPromise,
        new Promise((resolve) => setTimeout(resolve, 500)),
      ])

      expect(messages.length).toBe(2)
      expect(messages[0]._value.id).toBe(2)
      expect(messages[1]._value.id).toBe(3)
    })

    it('should apply filter to stream', async () => {
      const topic = 'test-stream-filter'

      // Produce messages with different categories
      await client.produce(topic, { category: 'A', value: 1 })
      await client.produce(topic, { category: 'B', value: 2 })
      await client.produce(topic, { category: 'A', value: 3 })
      await client.produce(topic, { category: 'B', value: 4 })

      // Stream only category A messages
      const messages: KafkaLakeMessage<{ category: string; value: number }>[] = []
      const iterator = client.stream<{ category: string; value: number }>(topic, {
        filter: { category: 'A' },
        follow: false,
      })

      const collectPromise = (async () => {
        for await (const msg of iterator) {
          messages.push(msg)
          if (messages.length >= 2) break
        }
      })()

      await Promise.race([
        collectPromise,
        new Promise((resolve) => setTimeout(resolve, 500)),
      ])

      expect(messages.length).toBe(2)
      expect(messages.every((m) => m._value.category === 'A')).toBe(true)
    })
  })

  describe('tail() method', () => {
    it('should tail existing messages', async () => {
      const topic = 'test-tail-existing'

      // Produce some messages
      await client.produce(topic, { id: 1 })
      await client.produce(topic, { id: 2 })

      // Tail without follow mode
      const messages: KafkaLakeMessage<{ id: number }>[] = []

      for await (const msg of client.tail<{ id: number }>(topic, { follow: false })) {
        messages.push(msg)
      }

      expect(messages.length).toBe(2)
      expect(messages[0]._value.id).toBe(1)
      expect(messages[1]._value.id).toBe(2)
    })
  })

  describe('Topic fluent API stream()', () => {
    it('should stream via topic handle', async () => {
      const topic = client.topic<{ id: number }>('test-topic-stream')

      // Produce messages
      await topic.produce({ id: 1 })
      await topic.produce({ id: 2 })

      // Stream via topic handle
      const messages: KafkaLakeMessage<{ id: number }>[] = []

      const collectPromise = (async () => {
        for await (const msg of topic.stream({ follow: false })) {
          messages.push(msg)
          if (messages.length >= 2) break
        }
      })()

      await Promise.race([
        collectPromise,
        new Promise((resolve) => setTimeout(resolve, 500)),
      ])

      expect(messages.length).toBe(2)
    })
  })
})
