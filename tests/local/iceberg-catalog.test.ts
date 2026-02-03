/**
 * Tests for Iceberg Catalog Integration
 *
 * Tests cover:
 * - Schema, partition spec, and sort order factory functions
 * - Catalog initialization and configuration defaults
 * - Table listing and registration
 * - Schema operations
 * - Snapshot management
 * - Graceful degradation when @dotdo/iceberg is unavailable
 * - Catalog lifecycle (close)
 */

import { describe, it, expect, beforeEach } from 'vitest'
import {
  createIcebergCatalog,
  isIcebergAvailable,
  createKafkaLakeTableSchema,
  createKafkaLakePartitionSpec,
  createKafkaLakeSortOrder,
} from '../../src/local/iceberg-catalog.js'
import type {
  KafkaLakeIcebergCatalog,
} from '../../src/local/iceberg-catalog.js'

// =============================================================================
// Schema Factory Functions
// =============================================================================

describe('Iceberg Catalog - Schema Factory Functions', () => {
  describe('createKafkaLakeTableSchema', () => {
    it('should create a schema with default schema-id 0', () => {
      const schema = createKafkaLakeTableSchema()
      expect(schema['schema-id']).toBe(0)
    })

    it('should accept a custom schema-id', () => {
      const schema = createKafkaLakeTableSchema(5)
      expect(schema['schema-id']).toBe(5)
    })

    it('should have struct type', () => {
      const schema = createKafkaLakeTableSchema()
      expect(schema.type).toBe('struct')
    })

    it('should contain all KafkaLakeMessage fields', () => {
      const schema = createKafkaLakeTableSchema()
      const fieldNames = schema.fields.map((f) => f.name)
      expect(fieldNames).toContain('_offset')
      expect(fieldNames).toContain('_ts')
      expect(fieldNames).toContain('_partition')
      expect(fieldNames).toContain('_key')
      expect(fieldNames).toContain('_headers')
      expect(fieldNames).toContain('_value')
    })

    it('should have exactly 6 fields', () => {
      const schema = createKafkaLakeTableSchema()
      expect(schema.fields).toHaveLength(6)
    })

    it('should mark _offset as required with type long', () => {
      const schema = createKafkaLakeTableSchema()
      const offsetField = schema.fields.find((f) => f.name === '_offset')
      expect(offsetField).toBeDefined()
      expect(offsetField!.required).toBe(true)
      expect(offsetField!.type).toBe('long')
      expect(offsetField!.id).toBe(1)
    })

    it('should mark _ts as required with type long', () => {
      const schema = createKafkaLakeTableSchema()
      const tsField = schema.fields.find((f) => f.name === '_ts')
      expect(tsField).toBeDefined()
      expect(tsField!.required).toBe(true)
      expect(tsField!.type).toBe('long')
      expect(tsField!.id).toBe(2)
    })

    it('should mark _partition as required with type int', () => {
      const schema = createKafkaLakeTableSchema()
      const partField = schema.fields.find((f) => f.name === '_partition')
      expect(partField).toBeDefined()
      expect(partField!.required).toBe(true)
      expect(partField!.type).toBe('int')
      expect(partField!.id).toBe(3)
    })

    it('should mark _key as optional with type string', () => {
      const schema = createKafkaLakeTableSchema()
      const keyField = schema.fields.find((f) => f.name === '_key')
      expect(keyField).toBeDefined()
      expect(keyField!.required).toBe(false)
      expect(keyField!.type).toBe('string')
      expect(keyField!.id).toBe(4)
    })

    it('should mark _headers as optional with map type', () => {
      const schema = createKafkaLakeTableSchema()
      const headersField = schema.fields.find((f) => f.name === '_headers')
      expect(headersField).toBeDefined()
      expect(headersField!.required).toBe(false)
      expect(headersField!.id).toBe(5)
      expect(typeof headersField!.type).toBe('object')

      const mapType = headersField!.type as Record<string, unknown>
      expect(mapType.type).toBe('map')
      expect(mapType.key).toBe('string')
      expect(mapType.value).toBe('string')
      expect(mapType['key-id']).toBe(6)
      expect(mapType['value-id']).toBe(7)
    })

    it('should mark _value as optional with type string', () => {
      const schema = createKafkaLakeTableSchema()
      const valueField = schema.fields.find((f) => f.name === '_value')
      expect(valueField).toBeDefined()
      expect(valueField!.required).toBe(false)
      expect(valueField!.type).toBe('string')
      expect(valueField!.id).toBe(8)
    })

    it('should have field IDs 1-5 and 8 (6,7 used by map key/value)', () => {
      const schema = createKafkaLakeTableSchema()
      const ids = schema.fields.map((f) => f.id)
      expect(ids).toEqual([1, 2, 3, 4, 5, 8])
    })
  })

  describe('createKafkaLakePartitionSpec', () => {
    it('should create an unpartitioned spec with default spec-id 0', () => {
      const spec = createKafkaLakePartitionSpec()
      expect(spec['spec-id']).toBe(0)
      expect(spec.fields).toEqual([])
    })

    it('should accept a custom spec-id', () => {
      const spec = createKafkaLakePartitionSpec(3)
      expect(spec['spec-id']).toBe(3)
    })

    it('should have empty fields array (unpartitioned)', () => {
      const spec = createKafkaLakePartitionSpec()
      expect(spec.fields).toHaveLength(0)
    })
  })

  describe('createKafkaLakeSortOrder', () => {
    it('should create a sort order with default order-id 0', () => {
      const order = createKafkaLakeSortOrder()
      expect(order['order-id']).toBe(0)
    })

    it('should accept a custom order-id', () => {
      const order = createKafkaLakeSortOrder(7)
      expect(order['order-id']).toBe(7)
    })

    it('should sort by _offset ascending', () => {
      const order = createKafkaLakeSortOrder()
      expect(order.fields).toHaveLength(1)
      expect(order.fields[0]!['source-id']).toBe(1) // _offset field id
      expect(order.fields[0]!.transform).toBe('identity')
      expect(order.fields[0]!.direction).toBe('asc')
      expect(order.fields[0]!['null-order']).toBe('nulls-last')
    })
  })
})

// =============================================================================
// Catalog Initialization
// =============================================================================

describe('Iceberg Catalog - Initialization', () => {
  it('should create a catalog with default configuration', async () => {
    const catalog = await createIcebergCatalog({})
    expect(catalog).toBeDefined()
    expect(catalog.getName()).toBe('kafkalake')
    expect(catalog.getNamespace()).toEqual(['kafkalake'])
  })

  it('should respect custom name configuration', async () => {
    const catalog = await createIcebergCatalog({ name: 'my-catalog' })
    expect(catalog.getName()).toBe('my-catalog')
  })

  it('should respect custom namespace configuration', async () => {
    const catalog = await createIcebergCatalog({
      namespace: ['my', 'namespace'],
    })
    expect(catalog.getNamespace()).toEqual(['my', 'namespace'])
  })

  it('should handle filesystem type configuration', async () => {
    const catalog = await createIcebergCatalog({
      type: 'filesystem',
      warehouse: '/tmp/test-warehouse',
    })
    expect(catalog).toBeDefined()
    expect(catalog.getName()).toBe('kafkalake')
  })

  it('should handle memory type configuration', async () => {
    const catalog = await createIcebergCatalog({ type: 'memory' })
    expect(catalog).toBeDefined()
  })

  it('should handle rest type gracefully (not yet implemented)', async () => {
    // REST catalog is not yet implemented, so it should degrade gracefully
    const catalog = await createIcebergCatalog({
      type: 'rest',
      uri: 'https://iceberg.example.com/v1',
      token: 'test-token',
    })
    expect(catalog).toBeDefined()
    // REST is not implemented, so catalog will not be available
    expect(catalog.isAvailable()).toBe(false)
  })

  it('should report availability status as boolean', async () => {
    const catalog = await createIcebergCatalog({})
    expect(typeof catalog.isAvailable()).toBe('boolean')
  })

  it('should check iceberg availability via isIcebergAvailable', async () => {
    const available = await isIcebergAvailable()
    expect(typeof available).toBe('boolean')
  })

  it('should return consistent results for repeated isIcebergAvailable calls', async () => {
    const result1 = await isIcebergAvailable()
    const result2 = await isIcebergAvailable()
    expect(result1).toBe(result2)
  })
})

// =============================================================================
// Table Listing
// =============================================================================

describe('Iceberg Catalog - Table Listing', () => {
  let catalog: KafkaLakeIcebergCatalog

  beforeEach(async () => {
    // Use memory catalog for isolated tests
    catalog = await createIcebergCatalog({
      type: 'memory',
      name: `test-list-${Date.now()}`,
    })
  })

  it('should return empty list when no topics registered', async () => {
    if (!catalog.isAvailable()) return
    const topics = await catalog.listTopics()
    expect(topics).toEqual([])
  })

  it('should list a registered topic', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('events', '/warehouse/events')
    const topics = await catalog.listTopics()
    expect(topics).toContain('events')
  })

  it('should list multiple registered topics', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('events', '/warehouse/events')
    await catalog.registerTopic('logs', '/warehouse/logs')
    await catalog.registerTopic('metrics', '/warehouse/metrics')
    const topics = await catalog.listTopics()
    expect(topics).toHaveLength(3)
    expect(topics).toContain('events')
    expect(topics).toContain('logs')
    expect(topics).toContain('metrics')
  })

  it('should not list a dropped topic', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('temp-topic', '/warehouse/temp')
    await catalog.dropTopic('temp-topic')
    const topics = await catalog.listTopics()
    expect(topics).not.toContain('temp-topic')
  })

  it('should report topic as registered after registerTopic', async () => {
    if (!catalog.isAvailable()) return
    expect(await catalog.isTopicRegistered('my-topic')).toBe(false)
    await catalog.registerTopic('my-topic', '/warehouse/my-topic')
    expect(await catalog.isTopicRegistered('my-topic')).toBe(true)
  })

  it('should not duplicate topic on repeated registration', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('dup-topic', '/warehouse/dup')
    await catalog.registerTopic('dup-topic', '/warehouse/dup') // second call is no-op
    const topics = await catalog.listTopics()
    const count = topics.filter((t) => t === 'dup-topic').length
    expect(count).toBe(1)
  })
})

// =============================================================================
// Schema Operations
// =============================================================================

describe('Iceberg Catalog - Schema Operations', () => {
  let catalog: KafkaLakeIcebergCatalog

  beforeEach(async () => {
    catalog = await createIcebergCatalog({
      type: 'memory',
      name: `test-schema-${Date.now()}`,
    })
  })

  it('should store table metadata with KafkaLake schema', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('schema-test', '/warehouse/schema-test')
    const metadata = await catalog.getTableMetadata('schema-test')
    expect(metadata).not.toBeNull()
    expect(metadata!.schemas).toBeDefined()
    expect(metadata!.schemas.length).toBeGreaterThanOrEqual(1)
  })

  it('should include KafkaLake fields in the table schema', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('field-test', '/warehouse/field-test')
    const metadata = await catalog.getTableMetadata('field-test')
    expect(metadata).not.toBeNull()

    const schema = metadata!.schemas[0]
    expect(schema).toBeDefined()
    expect(schema!.type).toBe('struct')

    const fieldNames = schema!.fields.map((f: { name: string }) => f.name)
    expect(fieldNames).toContain('_offset')
    expect(fieldNames).toContain('_ts')
    expect(fieldNames).toContain('_partition')
  })

  it('should return null metadata for unregistered topic', async () => {
    if (!catalog.isAvailable()) return
    const metadata = await catalog.getTableMetadata('nonexistent')
    expect(metadata).toBeNull()
  })

  it('should set kafkalake properties on table', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('props-test', '/warehouse/props-test')
    const metadata = await catalog.getTableMetadata('props-test')
    expect(metadata).not.toBeNull()
    expect(metadata!.properties['kafkalake.topic']).toBe('props-test')
    expect(metadata!.properties['kafkalake.format']).toBe('parquet')
  })

  it('should include default properties in table metadata', async () => {
    const customCatalog = await createIcebergCatalog({
      type: 'memory',
      name: `test-defaults-${Date.now()}`,
      defaultProperties: {
        'custom.prop': 'custom-value',
      },
    })
    if (!customCatalog.isAvailable()) return

    await customCatalog.registerTopic('default-props', '/warehouse/default-props')
    const metadata = await customCatalog.getTableMetadata('default-props')
    expect(metadata).not.toBeNull()
    expect(metadata!.properties['custom.prop']).toBe('custom-value')
  })

  it('should have format-version 2', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('version-test', '/warehouse/version-test')
    const metadata = await catalog.getTableMetadata('version-test')
    expect(metadata).not.toBeNull()
    expect(metadata!['format-version']).toBe(2)
  })

  it('should set the table location', async () => {
    if (!catalog.isAvailable()) return
    const location = '/warehouse/location-test'
    await catalog.registerTopic('location-test', location)
    const metadata = await catalog.getTableMetadata('location-test')
    expect(metadata).not.toBeNull()
    expect(metadata!.location).toBe(location)
  })
})

// =============================================================================
// Snapshot Management
// =============================================================================

describe('Iceberg Catalog - Snapshot Management', () => {
  let catalog: KafkaLakeIcebergCatalog

  beforeEach(async () => {
    catalog = await createIcebergCatalog({
      type: 'memory',
      name: `test-snap-${Date.now()}`,
    })
  })

  it('should have no snapshots for a new topic', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('empty-snap', '/warehouse/empty-snap')
    const snapshots = await catalog.getSnapshots('empty-snap')
    expect(snapshots).toEqual([])
  })

  it('should return null for current snapshot on empty topic', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('no-snap', '/warehouse/no-snap')
    const current = await catalog.getCurrentSnapshot('no-snap')
    expect(current).toBeNull()
  })

  it('should return empty snapshots for unregistered topic', async () => {
    if (!catalog.isAvailable()) return
    const snapshots = await catalog.getSnapshots('nonexistent')
    expect(snapshots).toEqual([])
  })

  it('should return null for getSnapshotAtTimestamp on empty topic', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('ts-snap', '/warehouse/ts-snap')
    const snapshot = await catalog.getSnapshotAtTimestamp('ts-snap', Date.now())
    expect(snapshot).toBeNull()
  })

  it('should return null for getSnapshotById with invalid id', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('id-snap', '/warehouse/id-snap')
    const snapshot = await catalog.getSnapshotById('id-snap', 99999)
    expect(snapshot).toBeNull()
  })

  it('should create a snapshot with data files', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('snap-create', '/warehouse/snap-create')

    const snapshot = await catalog.createSnapshot(
      'snap-create',
      [
        { path: '/warehouse/snap-create/data/file1.parquet', recordCount: 100, fileSizeBytes: 4096 },
      ],
      { addedRecords: 100, addedFiles: 1, totalRecords: 100, totalFiles: 1 }
    )

    expect(snapshot).toBeDefined()
    expect(snapshot['snapshot-id']).toBeDefined()
    expect(snapshot['timestamp-ms']).toBeDefined()
    expect(snapshot['sequence-number']).toBeGreaterThanOrEqual(1)
  })

  it('should list snapshots after creation', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('snap-list', '/warehouse/snap-list')

    await catalog.createSnapshot('snap-list', [
      { path: '/warehouse/snap-list/data/f1.parquet', recordCount: 50, fileSizeBytes: 2048 },
    ])

    const snapshots = await catalog.getSnapshots('snap-list')
    expect(snapshots.length).toBeGreaterThanOrEqual(1)
  })

  it('should retrieve current snapshot after creation', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('snap-current', '/warehouse/snap-current')

    const created = await catalog.createSnapshot('snap-current', [
      { path: '/warehouse/snap-current/data/f1.parquet', recordCount: 10, fileSizeBytes: 1024 },
    ])

    const current = await catalog.getCurrentSnapshot('snap-current')
    expect(current).not.toBeNull()
    expect(current!['snapshot-id']).toBe(created['snapshot-id'])
  })

  it('should retrieve snapshot by ID', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('snap-byid', '/warehouse/snap-byid')

    const created = await catalog.createSnapshot('snap-byid', [
      { path: '/warehouse/snap-byid/data/f1.parquet', recordCount: 10, fileSizeBytes: 1024 },
    ])

    const found = await catalog.getSnapshotById('snap-byid', created['snapshot-id'])
    expect(found).not.toBeNull()
    expect(found!['snapshot-id']).toBe(created['snapshot-id'])
  })

  it('should throw when creating snapshot for unregistered topic', async () => {
    if (!catalog.isAvailable()) return
    await expect(
      catalog.createSnapshot('nonexistent-topic', [
        { path: '/data/file.parquet', recordCount: 10, fileSizeBytes: 512 },
      ])
    ).rejects.toThrow()
  })

  it('should return zero counts for expireSnapshots on empty topic', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('snap-expire', '/warehouse/snap-expire')
    const result = await catalog.expireSnapshots('snap-expire')
    // When no snapshots exist, expired and retained should both be 0
    expect(result.expiredCount ?? 0).toBe(0)
    expect(result.retainedCount ?? 0).toBe(0)
  })
})

// =============================================================================
// Drop Topic
// =============================================================================

describe('Iceberg Catalog - Drop Topic', () => {
  let catalog: KafkaLakeIcebergCatalog

  beforeEach(async () => {
    catalog = await createIcebergCatalog({
      type: 'memory',
      name: `test-drop-${Date.now()}`,
    })
  })

  it('should drop a registered topic and return true', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('drop-me', '/warehouse/drop-me')
    const result = await catalog.dropTopic('drop-me')
    expect(result).toBe(true)
  })

  it('should return false when dropping a nonexistent topic', async () => {
    if (!catalog.isAvailable()) return
    const result = await catalog.dropTopic('never-existed')
    expect(result).toBe(false)
  })

  it('should not find a topic after dropping it', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('drop-check', '/warehouse/drop-check')
    await catalog.dropTopic('drop-check')
    const registered = await catalog.isTopicRegistered('drop-check')
    expect(registered).toBe(false)
  })

  it('should return null metadata after dropping topic', async () => {
    if (!catalog.isAvailable()) return
    await catalog.registerTopic('drop-meta', '/warehouse/drop-meta')
    await catalog.dropTopic('drop-meta')
    const metadata = await catalog.getTableMetadata('drop-meta')
    expect(metadata).toBeNull()
  })
})

// =============================================================================
// Catalog Lifecycle
// =============================================================================

describe('Iceberg Catalog - Lifecycle', () => {
  it('should close gracefully', async () => {
    const catalog = await createIcebergCatalog({ type: 'memory' })
    // Should not throw
    await catalog.close()
  })

  it('should close gracefully for unavailable catalogs', async () => {
    // REST type is not implemented, so catalog will be unavailable
    const catalog = await createIcebergCatalog({
      type: 'rest',
      uri: 'https://fake.example.com',
    })
    expect(catalog.isAvailable()).toBe(false)
    // Should not throw
    await catalog.close()
  })

  it('should return safe defaults for all methods when unavailable', async () => {
    const catalog = await createIcebergCatalog({
      type: 'rest',
      uri: 'https://fake.example.com',
    })
    expect(catalog.isAvailable()).toBe(false)

    // All read methods return safe defaults
    expect(await catalog.listTopics()).toEqual([])
    expect(await catalog.isTopicRegistered('test')).toBe(false)
    expect(await catalog.getTableMetadata('test')).toBeNull()
    expect(await catalog.getSnapshots('test')).toEqual([])
    expect(await catalog.getCurrentSnapshot('test')).toBeNull()
    expect(await catalog.getSnapshotAtTimestamp('test', Date.now())).toBeNull()
    expect(await catalog.getSnapshotById('test', 1)).toBeNull()
    expect(await catalog.expireSnapshots('test')).toEqual({ expiredCount: 0, retainedCount: 0 })
    expect(await catalog.dropTopic('test')).toBe(false)

    // registerTopic is a no-op (does not throw)
    await catalog.registerTopic('test', '/tmp/test')

    // createSnapshot throws explicitly
    await expect(
      catalog.createSnapshot('test', [{ path: '/data/f.parquet', recordCount: 1, fileSizeBytes: 100 }])
    ).rejects.toThrow('Iceberg catalog not available')
  })
})

// =============================================================================
// Catalog Configuration
// =============================================================================

describe('Iceberg Catalog - Configuration', () => {
  it('should accept retention policy configuration', async () => {
    const catalog = await createIcebergCatalog({
      type: 'memory',
      retentionPolicy: {
        maxSnapshotAgeMs: 86400000,
        minSnapshotsToKeep: 5,
      },
    })
    expect(catalog).toBeDefined()
  })

  it('should accept default properties', async () => {
    const catalog = await createIcebergCatalog({
      type: 'memory',
      defaultProperties: {
        'write.format.default': 'parquet',
        'write.parquet.compression-codec': 'snappy',
      },
    })
    expect(catalog).toBeDefined()
  })

  it('should use r2 type without crashing', async () => {
    // r2 type may or may not be supported; should not throw
    const catalog = await createIcebergCatalog({ type: 'r2' as 'r2' })
    expect(catalog).toBeDefined()
  })
})
