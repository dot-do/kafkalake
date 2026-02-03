/**
 * Tests for Simple Local Mode: Single Parquet File Per Topic
 *
 * Tests cover:
 * - Create .kafkalake/{topic}.parquet on first produce
 * - Append messages to existing parquet file
 * - Message schema: key, value, timestamp, headers
 * - Offset tracking in parquet metadata
 * - Read messages by offset range
 * - Multiple topics isolation
 * - File creation and initialization
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { ValidationError } from '../../src/errors.js'
import { createStorage, type StorageBackend } from '@dotdo/deltalake'
import { parquetRead, parquetMetadata } from '@dotdo/hyparquet'
import { parquetWrite } from '@dotdo/hyparquet-writer'
import * as fs from 'node:fs'
import * as path from 'node:path'
import * as os from 'node:os'

// Import the module under test - these don't exist yet (RED phase)
import { uniqueTestId } from '../lib/unique-id.js'
import {
  ParquetTopicStorage,
  type TopicMessage,
  type TopicMetadata,
} from '../../src/local/parquet-topic.js'

describe('ParquetTopicStorage', () => {
  let storage: ParquetTopicStorage
  let testDir: string

  beforeEach(() => {
    // Create a unique temp directory for each test
    testDir = path.join(os.tmpdir(), `kafkalake-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    storage = new ParquetTopicStorage(testDir)
  })

  afterEach(() => {
    // Cleanup temp directory
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
  })

  // ===========================================================================
  // File Creation and Initialization Tests
  // ===========================================================================

  describe('file creation and initialization', () => {
    it('should create .kafkalake directory if it does not exist', async () => {
      const kafkalakeDir = path.join(testDir, '.kafkalake')

      // Directory should not exist yet
      expect(fs.existsSync(kafkalakeDir)).toBe(false)

      // Produce a message to trigger directory creation
      await storage.append('test-topic', {
        key: null,
        value: { hello: 'world' },
        timestamp: Date.now(),
        headers: {},
      })

      // Directory should now exist
      expect(fs.existsSync(kafkalakeDir)).toBe(true)
    })

    it('should create {topic}.parquet file on first produce', async () => {
      const topicFile = path.join(testDir, '.kafkalake', 'my-topic.parquet')

      // File should not exist yet
      expect(fs.existsSync(topicFile)).toBe(false)

      // Produce first message
      await storage.append('my-topic', {
        key: 'key1',
        value: { data: 'first message' },
        timestamp: 1700000000000,
        headers: { source: 'test' },
      })

      // File should now exist
      expect(fs.existsSync(topicFile)).toBe(true)
    })

    it('should create valid parquet file format on first produce', async () => {
      await storage.append('format-test', {
        key: null,
        value: { test: true },
        timestamp: Date.now(),
        headers: {},
      })

      const topicFile = path.join(testDir, '.kafkalake', 'format-test.parquet')
      const fileBuffer = fs.readFileSync(topicFile)

      // Verify it's a valid parquet file by reading metadata
      const metadata = await parquetMetadata(fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength))
      expect(metadata).toBeDefined()
      expect(metadata.num_rows).toBeGreaterThan(0)
    })

    it('should sanitize topic name for filesystem safety', async () => {
      // Topic names with special characters should be sanitized
      await storage.append('topic/with/slashes', {
        key: null,
        value: { data: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      // Should use a sanitized filename (e.g., replace / with _)
      const sanitizedPath = path.join(testDir, '.kafkalake', 'topic_with_slashes.parquet')
      expect(fs.existsSync(sanitizedPath)).toBe(true)
    })

    it('should handle special characters in topic name', async () => {
      const specialTopics = [
        'topic:with:colons',
        'topic.with.dots',
        'topic-with-dashes',
        'topic_with_underscores',
      ]

      for (const topic of specialTopics) {
        await storage.append(topic, {
          key: null,
          value: { topic },
          timestamp: Date.now(),
          headers: {},
        })

        const files = fs.readdirSync(path.join(testDir, '.kafkalake'))
        expect(files.some(f => f.endsWith('.parquet'))).toBe(true)
      }
    })

    it('should initialize parquet schema with correct columns', async () => {
      await storage.append('schema-test', {
        key: 'test-key',
        value: { foo: 'bar' },
        timestamp: 1700000000000,
        headers: { h1: 'v1' },
      })

      const topicFile = path.join(testDir, '.kafkalake', 'schema-test.parquet')
      const fileBuffer = fs.readFileSync(topicFile)
      const metadata = await parquetMetadata(fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength))

      // Schema should include: offset, key, value, timestamp, headers
      const columnNames = metadata.schema.map((col: any) => col.name).filter(Boolean)
      expect(columnNames).toContain('offset')
      expect(columnNames).toContain('key')
      expect(columnNames).toContain('value')
      expect(columnNames).toContain('timestamp')
      expect(columnNames).toContain('headers')
    })
  })

  // ===========================================================================
  // Message Schema Tests
  // ===========================================================================

  describe('message schema', () => {
    it('should store message key as string or binary', async () => {
      // String key
      await storage.append('key-test', {
        key: 'string-key',
        value: { n: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      const messages = await storage.read('key-test', { startOffset: 0n, maxMessages: 10 })
      expect(messages[0].key).toBe('string-key')
    })

    it('should store null key when not provided', async () => {
      await storage.append('null-key-test', {
        key: null,
        value: { n: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      const messages = await storage.read('null-key-test', { startOffset: 0n, maxMessages: 10 })
      expect(messages[0].key).toBeNull()
    })

    it('should store value as JSON-serializable variant', async () => {
      const complexValue = {
        string: 'hello',
        number: 42,
        float: 3.14,
        boolean: true,
        null: null,
        array: [1, 2, 3],
        nested: { a: { b: { c: 1 } } },
      }

      await storage.append('value-test', {
        key: null,
        value: complexValue,
        timestamp: Date.now(),
        headers: {},
      })

      const messages = await storage.read('value-test', { startOffset: 0n, maxMessages: 10 })
      expect(messages[0].value).toEqual(complexValue)
    })

    it('should store timestamp as bigint nanoseconds', async () => {
      const timestamp = 1700000000000 // ms
      await storage.append('ts-test', {
        key: null,
        value: { data: 1 },
        timestamp,
        headers: {},
      })

      const messages = await storage.read('ts-test', { startOffset: 0n, maxMessages: 10 })
      // Timestamp should be stored as nanoseconds (bigint)
      expect(messages[0].timestamp).toBe(BigInt(timestamp) * 1_000_000n)
    })

    it('should store headers as key-value map', async () => {
      const headers = {
        'content-type': 'application/json',
        'trace-id': 'abc-123',
        'custom-header': 'custom-value',
      }

      await storage.append('headers-test', {
        key: null,
        value: { data: 1 },
        timestamp: Date.now(),
        headers,
      })

      const messages = await storage.read('headers-test', { startOffset: 0n, maxMessages: 10 })
      expect(messages[0].headers).toEqual(headers)
    })

    it('should store empty headers as empty object', async () => {
      await storage.append('empty-headers', {
        key: null,
        value: { data: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      const messages = await storage.read('empty-headers', { startOffset: 0n, maxMessages: 10 })
      expect(messages[0].headers).toEqual({})
    })
  })

  // ===========================================================================
  // Append Messages Tests
  // ===========================================================================

  describe('append messages', () => {
    it('should append single message to existing parquet file', async () => {
      // First message
      await storage.append('append-test', {
        key: 'k1',
        value: { msg: 1 },
        timestamp: 1700000000000,
        headers: {},
      })

      // Second message
      await storage.append('append-test', {
        key: 'k2',
        value: { msg: 2 },
        timestamp: 1700000001000,
        headers: {},
      })

      const messages = await storage.read('append-test', { startOffset: 0n, maxMessages: 10 })
      expect(messages).toHaveLength(2)
      expect(messages[0].value).toEqual({ msg: 1 })
      expect(messages[1].value).toEqual({ msg: 2 })
    })

    it('should append multiple messages in batch', async () => {
      await storage.appendBatch('batch-test', [
        { key: 'k1', value: { n: 1 }, timestamp: 1700000000000, headers: {} },
        { key: 'k2', value: { n: 2 }, timestamp: 1700000001000, headers: {} },
        { key: 'k3', value: { n: 3 }, timestamp: 1700000002000, headers: {} },
      ])

      const messages = await storage.read('batch-test', { startOffset: 0n, maxMessages: 10 })
      expect(messages).toHaveLength(3)
    })

    it('should assign sequential offsets to appended messages', async () => {
      const offset1 = await storage.append('offset-test', {
        key: null,
        value: { n: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      const offset2 = await storage.append('offset-test', {
        key: null,
        value: { n: 2 },
        timestamp: Date.now(),
        headers: {},
      })

      const offset3 = await storage.append('offset-test', {
        key: null,
        value: { n: 3 },
        timestamp: Date.now(),
        headers: {},
      })

      expect(offset1).toBe(0n)
      expect(offset2).toBe(1n)
      expect(offset3).toBe(2n)
    })

    it('should preserve message order in parquet file', async () => {
      const messages = Array.from({ length: 100 }, (_, i) => ({
        key: `key-${i}`,
        value: { index: i },
        timestamp: 1700000000000 + i,
        headers: {},
      }))

      await storage.appendBatch('order-test', messages)

      const read = await storage.read('order-test', { startOffset: 0n, maxMessages: 100 })
      for (let i = 0; i < 100; i++) {
        expect((read[i].value as { index: number }).index).toBe(i)
        expect(read[i].offset).toBe(BigInt(i))
      }
    })
  })

  // ===========================================================================
  // Offset Tracking Tests
  // ===========================================================================

  describe('offset tracking in parquet metadata', () => {
    it('should store high watermark in parquet key-value metadata', async () => {
      await storage.appendBatch('watermark-test', [
        { key: null, value: { n: 1 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 2 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 3 }, timestamp: Date.now(), headers: {} },
      ])

      const topicFile = path.join(testDir, '.kafkalake', 'watermark-test.parquet')
      const fileBuffer = fs.readFileSync(topicFile)
      const metadata = await parquetMetadata(fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength))

      // High watermark should be in key-value metadata
      const kvMeta = metadata.key_value_metadata || []
      const hwEntry = kvMeta.find((kv: any) => kv.key === 'kafkalake.high_watermark')
      expect(hwEntry).toBeDefined()
      expect(hwEntry.value).toBe('3')
    })

    it('should store low watermark in parquet key-value metadata', async () => {
      await storage.appendBatch('low-watermark-test', [
        { key: null, value: { n: 1 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 2 }, timestamp: Date.now(), headers: {} },
      ])

      const topicFile = path.join(testDir, '.kafkalake', 'low-watermark-test.parquet')
      const fileBuffer = fs.readFileSync(topicFile)
      const metadata = await parquetMetadata(fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength))

      const kvMeta = metadata.key_value_metadata || []
      const lwEntry = kvMeta.find((kv: any) => kv.key === 'kafkalake.low_watermark')
      expect(lwEntry).toBeDefined()
      expect(lwEntry.value).toBe('0')
    })

    it('should update high watermark after each append', async () => {
      await storage.append('update-watermark', {
        key: null,
        value: { n: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      let metadata = await storage.getMetadata('update-watermark')
      expect(metadata.highWatermark).toBe(1n)

      await storage.append('update-watermark', {
        key: null,
        value: { n: 2 },
        timestamp: Date.now(),
        headers: {},
      })

      metadata = await storage.getMetadata('update-watermark')
      expect(metadata.highWatermark).toBe(2n)
    })

    it('should return correct metadata for topic', async () => {
      await storage.appendBatch('metadata-test', [
        { key: null, value: { n: 1 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 2 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 3 }, timestamp: Date.now(), headers: {} },
      ])

      const metadata = await storage.getMetadata('metadata-test')

      expect(metadata.topic).toBe('metadata-test')
      expect(metadata.lowWatermark).toBe(0n)
      expect(metadata.highWatermark).toBe(3n)
      expect(metadata.messageCount).toBe(3n)
    })

    it('should return empty metadata for non-existent topic', async () => {
      const metadata = await storage.getMetadata('does-not-exist')

      expect(metadata.topic).toBe('does-not-exist')
      expect(metadata.lowWatermark).toBe(0n)
      expect(metadata.highWatermark).toBe(0n)
      expect(metadata.messageCount).toBe(0n)
    })
  })

  // ===========================================================================
  // Read Messages by Offset Range Tests
  // ===========================================================================

  describe('read messages by offset range', () => {
    beforeEach(async () => {
      // Setup: produce 10 messages
      await storage.appendBatch('read-test',
        Array.from({ length: 10 }, (_, i) => ({
          key: `key-${i}`,
          value: { index: i },
          timestamp: 1700000000000 + i * 1000,
          headers: { seq: String(i) },
        }))
      )
    })

    it('should read all messages from start', async () => {
      const messages = await storage.read('read-test', { startOffset: 0n, maxMessages: 100 })
      expect(messages).toHaveLength(10)
    })

    it('should read from specific start offset', async () => {
      const messages = await storage.read('read-test', { startOffset: 5n, maxMessages: 100 })
      expect(messages).toHaveLength(5)
      expect(messages[0].offset).toBe(5n)
      expect((messages[0].value as { index: number }).index).toBe(5)
    })

    it('should respect maxMessages limit', async () => {
      const messages = await storage.read('read-test', { startOffset: 0n, maxMessages: 3 })
      expect(messages).toHaveLength(3)
      expect(messages[0].offset).toBe(0n)
      expect(messages[2].offset).toBe(2n)
    })

    it('should read offset range with start and end', async () => {
      const messages = await storage.read('read-test', {
        startOffset: 3n,
        endOffset: 7n,
        maxMessages: 100
      })

      expect(messages).toHaveLength(4) // offsets 3, 4, 5, 6 (exclusive end)
      expect(messages[0].offset).toBe(3n)
      expect(messages[messages.length - 1].offset).toBe(6n)
    })

    it('should return empty array when start offset exceeds high watermark', async () => {
      const messages = await storage.read('read-test', { startOffset: 100n, maxMessages: 100 })
      expect(messages).toHaveLength(0)
    })

    it('should return empty array for non-existent topic', async () => {
      const messages = await storage.read('non-existent', { startOffset: 0n, maxMessages: 100 })
      expect(messages).toHaveLength(0)
    })

    it('should read single message by exact offset', async () => {
      const messages = await storage.read('read-test', {
        startOffset: 5n,
        endOffset: 6n,
        maxMessages: 100
      })

      expect(messages).toHaveLength(1)
      expect(messages[0].offset).toBe(5n)
    })
  })

  // ===========================================================================
  // Multiple Topics Isolation Tests
  // ===========================================================================

  describe('multiple topics isolation', () => {
    it('should create separate parquet files for each topic', async () => {
      await storage.append('topic-a', {
        key: null,
        value: { topic: 'a' },
        timestamp: Date.now(),
        headers: {},
      })

      await storage.append('topic-b', {
        key: null,
        value: { topic: 'b' },
        timestamp: Date.now(),
        headers: {},
      })

      const kafkalakeDir = path.join(testDir, '.kafkalake')
      const files = fs.readdirSync(kafkalakeDir)

      expect(files).toContain('topic-a.parquet')
      expect(files).toContain('topic-b.parquet')
      expect(files).toHaveLength(2)
    })

    it('should maintain independent offsets per topic', async () => {
      const offsetA1 = await storage.append('topic-x', {
        key: null,
        value: { n: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      const offsetB1 = await storage.append('topic-y', {
        key: null,
        value: { n: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      const offsetA2 = await storage.append('topic-x', {
        key: null,
        value: { n: 2 },
        timestamp: Date.now(),
        headers: {},
      })

      const offsetB2 = await storage.append('topic-y', {
        key: null,
        value: { n: 2 },
        timestamp: Date.now(),
        headers: {},
      })

      // Both topics should have independent offset sequences
      expect(offsetA1).toBe(0n)
      expect(offsetB1).toBe(0n)
      expect(offsetA2).toBe(1n)
      expect(offsetB2).toBe(1n)
    })

    it('should not cross-contaminate messages between topics', async () => {
      await storage.appendBatch('isolated-1', [
        { key: null, value: { source: 'topic-1', n: 1 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { source: 'topic-1', n: 2 }, timestamp: Date.now(), headers: {} },
      ])

      await storage.appendBatch('isolated-2', [
        { key: null, value: { source: 'topic-2', n: 1 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { source: 'topic-2', n: 2 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { source: 'topic-2', n: 3 }, timestamp: Date.now(), headers: {} },
      ])

      const messages1 = await storage.read('isolated-1', { startOffset: 0n, maxMessages: 100 })
      const messages2 = await storage.read('isolated-2', { startOffset: 0n, maxMessages: 100 })

      expect(messages1).toHaveLength(2)
      expect(messages2).toHaveLength(3)

      // Verify no cross-contamination
      for (const msg of messages1) {
        expect((msg.value as { source: string }).source).toBe('topic-1')
      }
      for (const msg of messages2) {
        expect((msg.value as { source: string }).source).toBe('topic-2')
      }
    })

    it('should maintain independent high watermarks per topic', async () => {
      await storage.appendBatch('hw-1', [
        { key: null, value: { n: 1 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 2 }, timestamp: Date.now(), headers: {} },
      ])

      await storage.appendBatch('hw-2', [
        { key: null, value: { n: 1 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 2 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 3 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 4 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 5 }, timestamp: Date.now(), headers: {} },
      ])

      const meta1 = await storage.getMetadata('hw-1')
      const meta2 = await storage.getMetadata('hw-2')

      expect(meta1.highWatermark).toBe(2n)
      expect(meta2.highWatermark).toBe(5n)
    })

    it('should list all topics', async () => {
      await storage.append('list-topic-a', { key: null, value: { a: 1 }, timestamp: Date.now(), headers: {} })
      await storage.append('list-topic-b', { key: null, value: { b: 1 }, timestamp: Date.now(), headers: {} })
      await storage.append('list-topic-c', { key: null, value: { c: 1 }, timestamp: Date.now(), headers: {} })

      const topics = await storage.listTopics()

      expect(topics).toContain('list-topic-a')
      expect(topics).toContain('list-topic-b')
      expect(topics).toContain('list-topic-c')
      expect(topics).toHaveLength(3)
    })
  })

  // ===========================================================================
  // Edge Cases and Error Handling
  // ===========================================================================

  describe('edge cases and error handling', () => {
    it('should handle empty topic name gracefully', async () => {
      await expect(storage.append('', {
        key: null,
        value: { data: 1 },
        timestamp: Date.now(),
        headers: {},
      })).rejects.toThrow(ValidationError)
    })

    it('should handle very long topic names', async () => {
      const longName = 'a'.repeat(200)

      await storage.append(longName, {
        key: null,
        value: { data: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      const messages = await storage.read(longName, { startOffset: 0n, maxMessages: 10 })
      expect(messages).toHaveLength(1)
    })

    it('should handle large message values', async () => {
      const largeValue = {
        data: 'x'.repeat(100_000),
        nested: Array.from({ length: 1000 }, (_, i) => ({ id: i, name: `item-${i}` })),
      }

      await storage.append('large-msg', {
        key: null,
        value: largeValue,
        timestamp: Date.now(),
        headers: {},
      })

      const messages = await storage.read('large-msg', { startOffset: 0n, maxMessages: 10 })
      expect(messages).toHaveLength(1)
      expect(messages[0].value).toEqual(largeValue)
    })

    it('should handle binary keys', async () => {
      const binaryKey = new Uint8Array([0x01, 0x02, 0x03, 0x04])

      await storage.append('binary-key', {
        key: binaryKey,
        value: { data: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      const messages = await storage.read('binary-key', { startOffset: 0n, maxMessages: 10 })
      expect(messages[0].key).toEqual(binaryKey)
    })

    it('should handle concurrent appends to same topic', async () => {
      const appendPromises = Array.from({ length: 10 }, (_, i) =>
        storage.append('concurrent', {
          key: `key-${i}`,
          value: { index: i },
          timestamp: Date.now(),
          headers: {},
        })
      )

      const offsets = await Promise.all(appendPromises)

      // All offsets should be unique
      const uniqueOffsets = new Set(offsets.map(o => o.toString()))
      expect(uniqueOffsets.size).toBe(10)

      // All messages should be readable
      const messages = await storage.read('concurrent', { startOffset: 0n, maxMessages: 100 })
      expect(messages).toHaveLength(10)
    })

    it('should handle concurrent appends to different topics', async () => {
      const topics = ['concurrent-a', 'concurrent-b', 'concurrent-c']
      const appendPromises = topics.flatMap(topic =>
        Array.from({ length: 5 }, (_, i) =>
          storage.append(topic, {
            key: `key-${i}`,
            value: { topic, index: i },
            timestamp: Date.now(),
            headers: {},
          })
        )
      )

      await Promise.all(appendPromises)

      for (const topic of topics) {
        const messages = await storage.read(topic, { startOffset: 0n, maxMessages: 100 })
        expect(messages).toHaveLength(5)
      }
    })
  })

  // ===========================================================================
  // Persistence Tests
  // ===========================================================================

  describe('persistence', () => {
    it('should persist messages across storage instances', async () => {
      // Write with first instance
      await storage.append('persist-test', {
        key: 'k1',
        value: { persisted: true },
        timestamp: Date.now(),
        headers: {},
      })

      // Create new instance pointing to same directory
      const storage2 = new ParquetTopicStorage(testDir)

      // Read with second instance
      const messages = await storage2.read('persist-test', { startOffset: 0n, maxMessages: 10 })

      expect(messages).toHaveLength(1)
      expect(messages[0].value).toEqual({ persisted: true })
    })

    it('should continue offset sequence after restart', async () => {
      // Write 5 messages with first instance
      for (let i = 0; i < 5; i++) {
        await storage.append('restart-test', {
          key: null,
          value: { batch: 1, n: i },
          timestamp: Date.now(),
          headers: {},
        })
      }

      // Create new instance
      const storage2 = new ParquetTopicStorage(testDir)

      // Write more messages - should continue from offset 5
      const offset = await storage2.append('restart-test', {
        key: null,
        value: { batch: 2, n: 0 },
        timestamp: Date.now(),
        headers: {},
      })

      expect(offset).toBe(5n)
    })

    it('should preserve high watermark after restart', async () => {
      await storage.appendBatch('hw-persist', [
        { key: null, value: { n: 1 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 2 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 3 }, timestamp: Date.now(), headers: {} },
      ])

      // Create new instance
      const storage2 = new ParquetTopicStorage(testDir)
      const metadata = await storage2.getMetadata('hw-persist')

      expect(metadata.highWatermark).toBe(3n)
    })
  })
})
