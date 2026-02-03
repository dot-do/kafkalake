/**
 * Integration tests for API versioning in PartitionDO
 *
 * Tests that the PartitionDO correctly handles version headers and
 * includes version headers in responses.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { env } from 'cloudflare:test'
import { uniqueTestId } from '../lib/unique-id.js'
import {
  VERSION_HEADER,
  API_VERSION,
} from '../../src/api/index.js'

// Helper to get a partition DO stub
function getPartitionStub(topic: string, partition: number) {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

describe('API Versioning in PartitionDO', () => {
  describe('Version Header in Requests', () => {
    it('should accept requests with version header', async () => {
      const topic = `version-test-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            topic,
            partition: 0,
            messages: [{ value: { test: 'with-version' } }],
          }),
        })
      )

      expect(response.ok).toBe(true)
      const result = (await response.json()) as { offsets: number[] }
      expect(result.offsets).toHaveLength(1)
    })

    it('should accept requests without version header (backward compatibility)', async () => {
      const topic = `version-compat-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Request without version header (like legacy clients)
      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            // No version header
          },
          body: JSON.stringify({
            topic,
            partition: 0,
            messages: [{ value: { test: 'no-version' } }],
          }),
        })
      )

      expect(response.ok).toBe(true)
      const result = (await response.json()) as { offsets: number[] }
      expect(result.offsets).toHaveLength(1)
    })

    it('should reject requests with unsupported version', async () => {
      const topic = `version-unsupported-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: '999', // Unsupported version
          },
          body: JSON.stringify({
            topic,
            partition: 0,
            messages: [{ value: { test: 'unsupported' } }],
          }),
        })
      )

      expect(response.ok).toBe(false)
      expect(response.status).toBe(400)

      const result = (await response.json()) as {
        error: string
        code: string
        supportedVersions: string[]
      }
      expect(result.code).toBe('UNSUPPORTED_VERSION')
      expect(result.supportedVersions).toContain(API_VERSION)
    })
  })

  describe('Version Header in Responses', () => {
    it('should include version header in produce response', async () => {
      const topic = `version-response-produce-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            topic,
            partition: 0,
            messages: [{ value: { test: 'response-version' } }],
          }),
        })
      )

      expect(response.ok).toBe(true)
      expect(response.headers.get(VERSION_HEADER)).toBe(API_VERSION)
    })

    it('should include version header in read response', async () => {
      const topic = `version-response-read-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // First produce a message
      await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            topic,
            partition: 0,
            messages: [{ value: { test: 'read-version' } }],
          }),
        })
      )

      // Then read
      const response = await stub.fetch(
        new Request('http://partition/read?startOffset=0&maxMessages=10', {
          headers: {
            [VERSION_HEADER]: API_VERSION,
          },
        })
      )

      expect(response.ok).toBe(true)
      expect(response.headers.get(VERSION_HEADER)).toBe(API_VERSION)
    })

    it('should include version header in metadata response', async () => {
      const topic = `version-response-metadata-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce a message to initialize the partition
      await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            topic,
            partition: 0,
            messages: [{ value: { test: 'metadata-version' } }],
          }),
        })
      )

      const response = await stub.fetch(
        new Request('http://partition/metadata', {
          headers: {
            [VERSION_HEADER]: API_VERSION,
          },
        })
      )

      expect(response.ok).toBe(true)
      expect(response.headers.get(VERSION_HEADER)).toBe(API_VERSION)
    })

    it('should include version header in find response', async () => {
      const topic = `version-response-find-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce a message
      await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            topic,
            partition: 0,
            messages: [{ value: { test: 'find-version' } }],
          }),
        })
      )

      const response = await stub.fetch(
        new Request('http://partition/find', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({}),
        })
      )

      expect(response.ok).toBe(true)
      expect(response.headers.get(VERSION_HEADER)).toBe(API_VERSION)
    })

    it('should include version header in SSE stream response', async () => {
      const topic = `version-response-stream-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Produce a message first
      await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            topic,
            partition: 0,
            messages: [{ value: { test: 'stream-version' } }],
          }),
        })
      )

      const response = await stub.fetch(
        new Request('http://partition/stream?offset=0', {
          headers: {
            [VERSION_HEADER]: API_VERSION,
          },
        })
      )

      expect(response.ok).toBe(true)
      expect(response.headers.get(VERSION_HEADER)).toBe(API_VERSION)
      expect(response.headers.get('Content-Type')).toBe('text/event-stream')
    })

    it('should include version header in error responses', async () => {
      const topic = `version-response-error-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // Send invalid request to trigger error
      const response = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            // Missing required fields
          }),
        })
      )

      expect(response.ok).toBe(false)
      expect(response.headers.get(VERSION_HEADER)).toBe(API_VERSION)
    })
  })

  describe('Version-specific Behavior', () => {
    it('should handle v1 requests correctly', async () => {
      const topic = `version-v1-behavior-${uniqueTestId()}`
      const stub = getPartitionStub(topic, 0)

      // V1 produce request
      const produceResponse = await stub.fetch(
        new Request('http://partition/produce', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: '1',
          },
          body: JSON.stringify({
            topic,
            partition: 0,
            messages: [
              { key: 'test-key', value: { action: 'click', count: 42 } },
            ],
          }),
        })
      )

      expect(produceResponse.ok).toBe(true)
      const produceResult = (await produceResponse.json()) as { offsets: number[] }
      expect(produceResult.offsets).toHaveLength(1)

      // V1 read request
      const readResponse = await stub.fetch(
        new Request('http://partition/read?startOffset=0&maxMessages=10', {
          headers: {
            [VERSION_HEADER]: '1',
          },
        })
      )

      expect(readResponse.ok).toBe(true)
      const readResult = (await readResponse.json()) as {
        messages: Array<{
          _offset: number
          _ts: number
          _partition: number
          _key?: string
          _value: { action: string; count: number }
        }>
      }
      expect(readResult.messages).toHaveLength(1)
      expect(readResult.messages[0]._key).toBe('test-key')
      expect(readResult.messages[0]._value.action).toBe('click')
      expect(readResult.messages[0]._value.count).toBe(42)
    })
  })
})
