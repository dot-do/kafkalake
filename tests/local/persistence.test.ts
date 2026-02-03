/**
 * Tests for LocalStorage persistence to Parquet files
 *
 * Verifies that:
 * - Messages are persisted to .kafkalake/{topic}.parquet
 * - Data persists across storage instances
 * - Consumer offsets are persisted
 * - Files are DuckDB-queryable Parquet format
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'
import { parquetRead, parquetMetadata } from '@dotdo/hyparquet'
import * as fs from 'node:fs'
import * as path from 'node:path'
import * as os from 'node:os'
import { uniqueTestId } from '../lib/unique-id.js'

describe('LocalStorage Persistence', () => {
  let testDir: string
  let kafka: LocalKafkaLake

  beforeEach(() => {
    // Create a unique temp directory for each test
    testDir = path.join(os.tmpdir(), `kafkalake-persist-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })

    // Clear singleton instances to ensure clean state
    LocalStorage.clearAllInstances()

    // Create kafka instance with persistence enabled
    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
  })

  afterEach(() => {
    // Cleanup temp directory
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    // Clear instances after test
    LocalStorage.clearAllInstances()
  })

  describe('file creation', () => {
    it('should create .kafkalake directory on first produce', async () => {
      const kafkalakeDir = path.join(testDir, '.kafkalake')

      // Directory should not exist yet
      expect(fs.existsSync(kafkalakeDir)).toBe(false)

      // Produce a message
      await kafka.produce('test-topic', { hello: 'world' })

      // Directory should now exist
      expect(fs.existsSync(kafkalakeDir)).toBe(true)
    })

    it('should create {topic}.parquet file on first produce', async () => {
      const topicFile = path.join(testDir, '.kafkalake', 'my-topic.parquet')

      // File should not exist yet
      expect(fs.existsSync(topicFile)).toBe(false)

      // Produce a message
      await kafka.produce('my-topic', { data: 'first message' })

      // File should now exist
      expect(fs.existsSync(topicFile)).toBe(true)
    })

    it('should create valid Parquet file format', async () => {
      await kafka.produce('format-test', { test: true })

      const topicFile = path.join(testDir, '.kafkalake', 'format-test.parquet')
      const fileBuffer = fs.readFileSync(topicFile)

      // Verify it's a valid parquet file by reading metadata
      const metadata = await parquetMetadata(fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength))
      expect(metadata).toBeDefined()
      expect(metadata.num_rows).toBeGreaterThan(0)
    })
  })

  describe('data persistence', () => {
    it('should persist messages across storage instances', async () => {
      // Write with first instance
      await kafka.produce('persist-test', { message: 1 })
      await kafka.produce('persist-test', { message: 2 })
      await kafka.produce('persist-test', { message: 3 })

      // Clear instances and create new one
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      // Read with second instance
      const messages = []
      for await (const msg of kafka2.find('persist-test')) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(3)
      expect((messages[0]._value as { message: number }).message).toBe(1)
      expect((messages[1]._value as { message: number }).message).toBe(2)
      expect((messages[2]._value as { message: number }).message).toBe(3)
    })

    it('should continue offset sequence after restart', async () => {
      // Write 3 messages with first instance
      await kafka.produce('offset-test', { batch: 1, n: 1 })
      await kafka.produce('offset-test', { batch: 1, n: 2 })
      await kafka.produce('offset-test', { batch: 1, n: 3 })

      // Clear instances and create new one
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      // Write more messages - should continue from offset 3
      const result = await kafka2.produce('offset-test', { batch: 2, n: 1 })

      expect(result.offset).toBe(3n)
    })

    it('should store message keys correctly', async () => {
      await kafka.produce('key-test', { data: 'with-key' }, 'my-key')

      // Reload and read
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      const msg = await kafka2.findOne('key-test')
      expect(msg).not.toBeNull()
      expect(msg!._key).toBe('my-key')
    })

    it('should store message headers correctly', async () => {
      const kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
      await kafka.produceManyWithKeys('headers-test', [
        {
          key: 'k1',
          value: { data: 1 },
          headers: { 'content-type': 'application/json', 'trace-id': 'abc123' },
        },
      ])

      // Reload and read
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      const msg = await kafka2.findOne('headers-test')
      expect(msg).not.toBeNull()
      expect(msg!._headers).toEqual({ 'content-type': 'application/json', 'trace-id': 'abc123' })
    })
  })

  describe('parquet file structure', () => {
    it('should store high watermark in parquet key-value metadata', async () => {
      await kafka.produce('watermark-test', { n: 1 })
      await kafka.produce('watermark-test', { n: 2 })
      await kafka.produce('watermark-test', { n: 3 })

      const topicFile = path.join(testDir, '.kafkalake', 'watermark-test.parquet')
      const fileBuffer = fs.readFileSync(topicFile)
      const metadata = await parquetMetadata(fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength))

      // High watermark should be in key-value metadata
      const kvMeta = metadata.key_value_metadata || []
      const hwEntry = kvMeta.find((kv: { key: string; value?: string }) => kv.key === 'kafkalake.high_watermark')
      expect(hwEntry).toBeDefined()
      expect(hwEntry?.value).toBe('3')
    })

    it('should have correct Parquet schema', async () => {
      await kafka.produce('schema-test', { foo: 'bar' })

      const topicFile = path.join(testDir, '.kafkalake', 'schema-test.parquet')
      const fileBuffer = fs.readFileSync(topicFile)
      const metadata = await parquetMetadata(fileBuffer.buffer.slice(fileBuffer.byteOffset, fileBuffer.byteOffset + fileBuffer.byteLength))

      // Schema should include: offset, key, value, timestamp, headers
      const columnNames = metadata.schema.map((col: { name?: string }) => col.name).filter(Boolean)
      expect(columnNames).toContain('offset')
      expect(columnNames).toContain('key')
      expect(columnNames).toContain('value')
      expect(columnNames).toContain('timestamp')
      expect(columnNames).toContain('headers')
    })

    it('should be readable by hyparquet', async () => {
      await kafka.produce('readable-test', { message: 'test' })

      const topicFile = path.join(testDir, '.kafkalake', 'readable-test.parquet')
      const fileBuffer = fs.readFileSync(topicFile)
      const arrayBuffer = fileBuffer.buffer.slice(
        fileBuffer.byteOffset,
        fileBuffer.byteOffset + fileBuffer.byteLength
      )

      const rows: Array<{ offset: bigint; value: string }> = []
      await parquetRead({
        file: arrayBuffer,
        rowFormat: 'object',
        onComplete: (data) => {
          rows.push(...(data as typeof rows))
        },
      })

      expect(rows).toHaveLength(1)
      expect(rows[0].offset).toBe(0n)
      expect(JSON.parse(rows[0].value)).toEqual({ message: 'test' })
    })
  })

  describe('consumer group persistence', () => {
    it('should persist consumer group offsets', async () => {
      // Produce messages
      await kafka.produce('consumer-test', { n: 1 })
      await kafka.produce('consumer-test', { n: 2 })
      await kafka.produce('consumer-test', { n: 3 })

      // Consume with a group using for-await
      const consumer = kafka.consumeIterator<{ n: number }>('consumer-test', {
        groupId: 'test-group',
        fromBeginning: true,
      })

      // Consume 2 messages
      let count = 0
      for await (const msg of consumer) {
        count++
        if (count >= 2) {
          await consumer.commit()
          break
        }
      }

      // Verify consumer group file exists
      const groupFile = path.join(testDir, '.kafkalake', '_metadata', 'consumer-groups', 'test-group.json')
      expect(fs.existsSync(groupFile)).toBe(true)

      // Reload and verify offset is preserved
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      // Consume the remaining message
      const messages = []
      for await (const msg of kafka2.consumeIterator<{ n: number }>('consumer-test', {
        groupId: 'test-group',
      })) {
        messages.push(msg)
      }

      // Should only get message 3 (offset was at 2 after consuming first two)
      expect(messages).toHaveLength(1)
      expect(messages[0]._value.n).toBe(3)
    })
  })

  describe('multiple topics isolation', () => {
    it('should create separate parquet files for each topic', async () => {
      await kafka.produce('topic-a', { topic: 'a' })
      await kafka.produce('topic-b', { topic: 'b' })

      const kafkalakeDir = path.join(testDir, '.kafkalake')
      const files = fs.readdirSync(kafkalakeDir).filter(f => f.endsWith('.parquet'))

      expect(files).toContain('topic-a.parquet')
      expect(files).toContain('topic-b.parquet')
      expect(files).toHaveLength(2)
    })

    it('should maintain independent offsets per topic', async () => {
      // Produce to topic-x
      const r1 = await kafka.produce('topic-x', { n: 1 })
      const r2 = await kafka.produce('topic-x', { n: 2 })

      // Produce to topic-y
      const r3 = await kafka.produce('topic-y', { n: 1 })
      const r4 = await kafka.produce('topic-y', { n: 2 })

      // Both topics should have independent offset sequences
      expect(r1.offset).toBe(0n)
      expect(r2.offset).toBe(1n)
      expect(r3.offset).toBe(0n)
      expect(r4.offset).toBe(1n)

      // Verify after reload
      LocalStorage.clearAllInstances()
      const kafka2 = new LocalKafkaLake({ basePath: testDir, persist: true })

      const r5 = await kafka2.produce('topic-x', { n: 3 })
      const r6 = await kafka2.produce('topic-y', { n: 3 })

      expect(r5.offset).toBe(2n)
      expect(r6.offset).toBe(2n)
    })
  })
})
