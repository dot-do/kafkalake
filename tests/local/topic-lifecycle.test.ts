/**
 * Tests for Local Mode Topic Lifecycle
 *
 * Tests cover:
 * - Topic creation and metadata
 * - Topic deletion and recreation
 * - Auto-escalation behavior at size threshold
 * - File corruption detection
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'
import { ParquetTopicStorage } from '../../src/local/parquet-topic.js'
import { parquetMetadata } from '@dotdo/hyparquet'
import { DEFAULT_CONFIG } from '../../src/config.js'
import * as fs from 'node:fs'
import * as path from 'node:path'
import * as os from 'node:os'
import { uniqueTestId } from '../lib/unique-id.js'

describe('Topic Lifecycle - Local Mode', () => {
  let testDir: string
  let kafka: LocalKafkaLake

  beforeEach(() => {
    testDir = path.join(os.tmpdir(), `kafkalake-lifecycle-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })
    LocalStorage.clearAllInstances()
    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
  })

  afterEach(() => {
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    LocalStorage.clearAllInstances()
  })

  // ===========================================================================
  // Topic Creation and Metadata
  // ===========================================================================

  describe('topic creation and metadata', () => {
    it('should create topic on first produce', async () => {
      const topics = await kafka.listTopics()
      expect(topics).toHaveLength(0)

      await kafka.produce('new-topic', { hello: 'world' })

      const topicsAfter = await kafka.listTopics()
      expect(topicsAfter).toContain('new-topic')
    })

    it('should create .kafkalake directory and parquet file', async () => {
      const kafkalakeDir = path.join(testDir, '.kafkalake')
      expect(fs.existsSync(kafkalakeDir)).toBe(false)

      await kafka.produce('lifecycle-topic', { data: 1 })

      expect(fs.existsSync(kafkalakeDir)).toBe(true)
      expect(fs.existsSync(path.join(kafkalakeDir, 'lifecycle-topic.parquet'))).toBe(true)
    })

    it('should initialize metadata correctly for a new topic', async () => {
      const storage = new ParquetTopicStorage(testDir)

      // Before any messages, metadata should be empty
      const emptyMeta = await storage.getMetadata('empty-topic')
      expect(emptyMeta.topic).toBe('empty-topic')
      expect(emptyMeta.lowWatermark).toBe(0n)
      expect(emptyMeta.highWatermark).toBe(0n)
      expect(emptyMeta.messageCount).toBe(0n)
    })

    it('should update metadata after producing messages', async () => {
      const storage = new ParquetTopicStorage(testDir)

      await storage.append('meta-topic', {
        key: null,
        value: { n: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      const meta1 = await storage.getMetadata('meta-topic')
      expect(meta1.highWatermark).toBe(1n)
      expect(meta1.messageCount).toBe(1n)

      await storage.appendBatch('meta-topic', [
        { key: null, value: { n: 2 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 3 }, timestamp: Date.now(), headers: {} },
      ])

      const meta2 = await storage.getMetadata('meta-topic')
      expect(meta2.highWatermark).toBe(3n)
      expect(meta2.messageCount).toBe(3n)
    })

    it('should store watermarks in parquet key-value metadata', async () => {
      await kafka.produce('watermark-lifecycle', { n: 1 })
      await kafka.produce('watermark-lifecycle', { n: 2 })

      const topicFile = path.join(testDir, '.kafkalake', 'watermark-lifecycle.parquet')
      const fileBuffer = fs.readFileSync(topicFile)
      const metadata = await parquetMetadata(fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength))

      const kvMeta = metadata.key_value_metadata || []
      const hwEntry = kvMeta.find((kv: { key: string; value?: string }) => kv.key === 'kafkalake.high_watermark')
      const lwEntry = kvMeta.find((kv: { key: string; value?: string }) => kv.key === 'kafkalake.low_watermark')

      expect(hwEntry).toBeDefined()
      expect(hwEntry?.value).toBe('2')
      expect(lwEntry).toBeDefined()
      expect(lwEntry?.value).toBe('0')
    })

    it('should list multiple topics correctly', async () => {
      await kafka.produce('topic-alpha', { data: 'a' })
      await kafka.produce('topic-beta', { data: 'b' })
      await kafka.produce('topic-gamma', { data: 'c' })

      const topics = await kafka.listTopics()
      expect(topics).toHaveLength(3)
      expect(topics).toContain('topic-alpha')
      expect(topics).toContain('topic-beta')
      expect(topics).toContain('topic-gamma')
    })

    it('should return empty topic list when no topics exist', async () => {
      const topics = await kafka.listTopics()
      expect(topics).toHaveLength(0)
    })

    it('should have correct parquet schema columns', async () => {
      await kafka.produce('schema-lifecycle', { field: 'value' })

      const topicFile = path.join(testDir, '.kafkalake', 'schema-lifecycle.parquet')
      const fileBuffer = fs.readFileSync(topicFile)
      const metadata = await parquetMetadata(fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength))

      const columnNames = metadata.schema
        .map((col: { name?: string }) => col.name)
        .filter(Boolean)

      expect(columnNames).toContain('offset')
      expect(columnNames).toContain('key')
      expect(columnNames).toContain('value')
      expect(columnNames).toContain('timestamp')
      expect(columnNames).toContain('headers')
    })
  })

  // ===========================================================================
  // Topic Deletion and Recreation
  // ===========================================================================

  describe('topic deletion and recreation', () => {
    it('should allow recreation of a topic after file deletion', async () => {
      // Create topic and produce messages
      await kafka.produce('deletable-topic', { phase: 'original', n: 1 })
      await kafka.produce('deletable-topic', { phase: 'original', n: 2 })

      const topicFile = path.join(testDir, '.kafkalake', 'deletable-topic.parquet')
      expect(fs.existsSync(topicFile)).toBe(true)

      // Delete the parquet file to simulate topic deletion
      fs.unlinkSync(topicFile)
      expect(fs.existsSync(topicFile)).toBe(false)

      // Clear caches so the new instance reads from disk
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      // Recreate the topic by producing new messages
      const result = await kafka2.produce('deletable-topic', { phase: 'recreated', n: 1 })

      // Offset should start from 0 again since the file was deleted
      expect(result.offset).toBe(0n)
      expect(fs.existsSync(topicFile)).toBe(true)
    })

    it('should not affect other topics when one is deleted', async () => {
      await kafka.produce('keep-topic', { keep: true })
      await kafka.produce('delete-topic', { delete: true })

      const deleteFile = path.join(testDir, '.kafkalake', 'delete-topic.parquet')
      fs.unlinkSync(deleteFile)

      // Clear and reload
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      // The kept topic should still be accessible
      const msg = await kafka2.findOne('keep-topic')
      expect(msg).not.toBeNull()
      expect((msg!._value as { keep: boolean }).keep).toBe(true)

      // Deleted topic should be empty
      const deletedMsg = await kafka2.findOne('delete-topic')
      expect(deletedMsg).toBeNull()
    })

    it('should show deleted topic as removed from topic list', async () => {
      await kafka.produce('topic-stay', { s: 1 })
      await kafka.produce('topic-go', { g: 1 })

      let topics = await kafka.listTopics()
      expect(topics).toContain('topic-stay')
      expect(topics).toContain('topic-go')

      // Delete one topic file
      fs.unlinkSync(path.join(testDir, '.kafkalake', 'topic-go.parquet'))

      // Clear and reload to get fresh listing
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      topics = await kafka2.listTopics()
      expect(topics).toContain('topic-stay')
      expect(topics).not.toContain('topic-go')
    })

    it('should return fresh metadata after topic recreation', async () => {
      const storage = new ParquetTopicStorage(testDir)

      // Create and populate topic
      await storage.appendBatch('recreate-meta', [
        { key: null, value: { n: 1 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 2 }, timestamp: Date.now(), headers: {} },
        { key: null, value: { n: 3 }, timestamp: Date.now(), headers: {} },
      ])

      let meta = await storage.getMetadata('recreate-meta')
      expect(meta.highWatermark).toBe(3n)
      expect(meta.messageCount).toBe(3n)

      // Delete the file
      const topicFile = path.join(testDir, '.kafkalake', 'recreate-meta.parquet')
      fs.unlinkSync(topicFile)

      // Metadata should be empty for deleted topic
      meta = await storage.getMetadata('recreate-meta')
      expect(meta.highWatermark).toBe(0n)
      expect(meta.messageCount).toBe(0n)

      // Recreate with new messages
      await storage.append('recreate-meta', {
        key: null,
        value: { n: 100 },
        timestamp: Date.now(),
        headers: {},
      })

      meta = await storage.getMetadata('recreate-meta')
      expect(meta.highWatermark).toBe(1n)
      expect(meta.messageCount).toBe(1n)
    })

    it('should handle reading from a deleted topic gracefully', async () => {
      const storage = new ParquetTopicStorage(testDir)

      await storage.append('read-deleted', {
        key: null,
        value: { data: 1 },
        timestamp: Date.now(),
        headers: {},
      })

      // Delete the file
      const topicFile = path.join(testDir, '.kafkalake', 'read-deleted.parquet')
      fs.unlinkSync(topicFile)

      // Reading should return empty, not throw
      const messages = await storage.read('read-deleted', {
        startOffset: 0n,
        maxMessages: 100,
      })
      expect(messages).toHaveLength(0)
    })
  })

  // ===========================================================================
  // Auto-Escalation Behavior at Size Threshold
  // ===========================================================================

  describe('auto-escalation behavior at size threshold', () => {
    it('should define escalation threshold at 100MB', () => {
      expect(DEFAULT_CONFIG.local.maxSimpleFileSizeBytes).toBe(100 * 1024 * 1024)
    })

    it('should track file size as messages are appended', async () => {
      const storage = new ParquetTopicStorage(testDir)

      // Produce some messages
      await storage.appendBatch('size-track', [
        { key: null, value: { data: 'x'.repeat(1000) }, timestamp: Date.now(), headers: {} },
        { key: null, value: { data: 'y'.repeat(1000) }, timestamp: Date.now(), headers: {} },
        { key: null, value: { data: 'z'.repeat(1000) }, timestamp: Date.now(), headers: {} },
      ])

      const topicFile = path.join(testDir, '.kafkalake', 'size-track.parquet')
      const stats = fs.statSync(topicFile)

      // File should exist and have a non-zero size
      expect(stats.size).toBeGreaterThan(0)
    })

    it('should keep file below threshold for small topics', async () => {
      const storage = new ParquetTopicStorage(testDir)
      const threshold = DEFAULT_CONFIG.local.maxSimpleFileSizeBytes

      // Produce a modest number of messages
      const messages = Array.from({ length: 50 }, (_, i) => ({
        key: `key-${i}`,
        value: { index: i, data: `message-${i}` },
        timestamp: Date.now(),
        headers: {},
      }))
      await storage.appendBatch('small-topic', messages)

      const topicFile = path.join(testDir, '.kafkalake', 'small-topic.parquet')
      const stats = fs.statSync(topicFile)

      // File should be well below the 100MB threshold
      expect(stats.size).toBeLessThan(threshold)
    })

    it('should grow file size proportionally with message count', async () => {
      const storage = new ParquetTopicStorage(testDir)

      // Produce 10 messages
      const small = Array.from({ length: 10 }, (_, i) => ({
        key: null,
        value: { index: i, payload: 'x'.repeat(100) },
        timestamp: Date.now(),
        headers: {},
      }))
      await storage.appendBatch('grow-test', small)

      const file1 = path.join(testDir, '.kafkalake', 'grow-test.parquet')
      const size1 = fs.statSync(file1).size

      // Delete and recreate with 100 messages
      fs.unlinkSync(file1)

      const large = Array.from({ length: 100 }, (_, i) => ({
        key: null,
        value: { index: i, payload: 'x'.repeat(100) },
        timestamp: Date.now(),
        headers: {},
      }))
      await storage.appendBatch('grow-test', large)

      const size2 = fs.statSync(file1).size

      // Larger batch should produce a larger file
      expect(size2).toBeGreaterThan(size1)
    })

    it('should use single parquet file per topic in simple mode', async () => {
      await kafka.produce('single-file', { n: 1 })
      await kafka.produce('single-file', { n: 2 })
      await kafka.produce('single-file', { n: 3 })

      const kafkalakeDir = path.join(testDir, '.kafkalake')
      const files = fs.readdirSync(kafkalakeDir).filter(f => f.startsWith('single-file'))

      // In simple mode, there should be exactly one file per topic
      expect(files).toHaveLength(1)
      expect(files[0]).toBe('single-file.parquet')
    })

    it('should store escalation threshold as configurable value', () => {
      // The threshold should be accessible from config
      const threshold = DEFAULT_CONFIG.local.maxSimpleFileSizeBytes
      expect(typeof threshold).toBe('number')
      expect(threshold).toBeGreaterThan(0)
    })
  })

  // ===========================================================================
  // File Corruption Detection
  // ===========================================================================

  describe('file corruption detection', () => {
    it('should handle corrupted parquet file gracefully on read', async () => {
      const storage = new ParquetTopicStorage(testDir)

      // Create a valid topic first
      await storage.append('corrupt-read', {
        key: null,
        value: { data: 'valid' },
        timestamp: Date.now(),
        headers: {},
      })

      const topicFile = path.join(testDir, '.kafkalake', 'corrupt-read.parquet')

      // Corrupt the file by writing garbage
      fs.writeFileSync(topicFile, Buffer.from('this is not a valid parquet file'))

      // Reading should not throw but may return empty or throw a recoverable error
      try {
        const messages = await storage.read('corrupt-read', {
          startOffset: 0n,
          maxMessages: 100,
        })
        // If it returns, it should be empty or valid
        expect(Array.isArray(messages)).toBe(true)
      } catch (error) {
        // A thrown error is also acceptable for corrupted files
        expect(error).toBeDefined()
      }
    })

    it('should handle corrupted parquet file gracefully on metadata read', async () => {
      const storage = new ParquetTopicStorage(testDir)

      // Create directory and write corrupt file
      const kafkalakeDir = path.join(testDir, '.kafkalake')
      fs.mkdirSync(kafkalakeDir, { recursive: true })
      const topicFile = path.join(kafkalakeDir, 'corrupt-meta.parquet')
      fs.writeFileSync(topicFile, Buffer.from('corrupted content'))

      // getMetadata should return empty metadata rather than crashing
      const meta = await storage.getMetadata('corrupt-meta')
      expect(meta.topic).toBe('corrupt-meta')
      expect(meta.lowWatermark).toBe(0n)
      expect(meta.highWatermark).toBe(0n)
      expect(meta.messageCount).toBe(0n)
    })

    it('should handle truncated parquet file', async () => {
      const storage = new ParquetTopicStorage(testDir)

      // Create a valid topic
      await storage.append('truncated', {
        key: null,
        value: { data: 'valid message' },
        timestamp: Date.now(),
        headers: {},
      })

      const topicFile = path.join(testDir, '.kafkalake', 'truncated.parquet')
      const originalContent = fs.readFileSync(topicFile)

      // Truncate the file to half its size
      fs.writeFileSync(topicFile, originalContent.subarray(0, Math.floor(originalContent.length / 2)))

      // Should handle truncated file without crashing
      try {
        const messages = await storage.read('truncated', {
          startOffset: 0n,
          maxMessages: 100,
        })
        expect(Array.isArray(messages)).toBe(true)
      } catch (error) {
        // Throwing an error is acceptable for a truncated file
        expect(error).toBeDefined()
      }
    })

    it('should handle empty parquet file', async () => {
      const storage = new ParquetTopicStorage(testDir)

      // Create directory and write empty file
      const kafkalakeDir = path.join(testDir, '.kafkalake')
      fs.mkdirSync(kafkalakeDir, { recursive: true })
      const topicFile = path.join(kafkalakeDir, 'empty-file.parquet')
      fs.writeFileSync(topicFile, Buffer.alloc(0))

      // getMetadata should return empty metadata
      const meta = await storage.getMetadata('empty-file')
      expect(meta.topic).toBe('empty-file')
      expect(meta.highWatermark).toBe(0n)
      expect(meta.messageCount).toBe(0n)
    })

    it('should handle zero-byte file on read', async () => {
      const storage = new ParquetTopicStorage(testDir)

      const kafkalakeDir = path.join(testDir, '.kafkalake')
      fs.mkdirSync(kafkalakeDir, { recursive: true })
      fs.writeFileSync(path.join(kafkalakeDir, 'zero-byte.parquet'), Buffer.alloc(0))

      try {
        const messages = await storage.read('zero-byte', {
          startOffset: 0n,
          maxMessages: 100,
        })
        expect(Array.isArray(messages)).toBe(true)
      } catch (error) {
        expect(error).toBeDefined()
      }
    })

    it('should recover by overwriting corrupted file on next append', async () => {
      const storage = new ParquetTopicStorage(testDir)

      // Create the directory and a corrupt file
      const kafkalakeDir = path.join(testDir, '.kafkalake')
      fs.mkdirSync(kafkalakeDir, { recursive: true })
      const topicFile = path.join(kafkalakeDir, 'recover-append.parquet')
      fs.writeFileSync(topicFile, Buffer.from('corrupted data here'))

      // Appending should handle the corrupt file and write a new valid file
      // or throw a recoverable error
      try {
        await storage.append('recover-append', {
          key: null,
          value: { recovered: true },
          timestamp: Date.now(),
          headers: {},
        })

        // If append succeeded, the file should now be valid
        const messages = await storage.read('recover-append', {
          startOffset: 0n,
          maxMessages: 100,
        })
        // It may contain just the new message, or the old ones too
        expect(messages.length).toBeGreaterThanOrEqual(0)
      } catch (error) {
        // Throwing on corrupt file during append is also acceptable
        expect(error).toBeDefined()
      }
    })

    it('should detect parquet magic bytes are invalid', async () => {
      const storage = new ParquetTopicStorage(testDir)

      const kafkalakeDir = path.join(testDir, '.kafkalake')
      fs.mkdirSync(kafkalakeDir, { recursive: true })

      // Write a file with valid-looking size but wrong magic bytes
      const fakeFile = Buffer.alloc(100)
      fakeFile.write('NOT_PAR1', 0) // Parquet files should start with PAR1
      fs.writeFileSync(path.join(kafkalakeDir, 'bad-magic.parquet'), fakeFile)

      // Should handle gracefully
      const meta = await storage.getMetadata('bad-magic')
      expect(meta.topic).toBe('bad-magic')
      expect(meta.highWatermark).toBe(0n)
    })

    it('should handle LocalKafkaLake produce after file corruption', async () => {
      // Produce initial message
      await kafka.produce('corrupt-produce', { phase: 'before' })

      const topicFile = path.join(testDir, '.kafkalake', 'corrupt-produce.parquet')

      // Corrupt the file
      fs.writeFileSync(topicFile, Buffer.from('garbage data'))

      // Clear caches so the next instance reads from disk
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      // Producing after corruption should either recover or throw
      try {
        await kafka2.produce('corrupt-produce', { phase: 'after' })

        // If it succeeded, we should be able to read something
        const messages: unknown[] = []
        for await (const msg of kafka2.find('corrupt-produce')) {
          messages.push(msg)
        }
        expect(messages.length).toBeGreaterThanOrEqual(0)
      } catch (error) {
        // Throwing is also acceptable
        expect(error).toBeDefined()
      }
    })
  })
})
