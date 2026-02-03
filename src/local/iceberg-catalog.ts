/**
 * Iceberg Catalog Integration for KafkaLake
 *
 * Provides optional Apache Iceberg catalog support for KafkaLake topics.
 * When enabled, topics are registered as Iceberg tables in a catalog,
 * enabling:
 * - Time travel queries (query data at any point in history)
 * - Schema evolution (add/drop/rename columns without rewriting data)
 * - Integration with Iceberg-compatible tools (Spark, Trino, DuckDB, etc.)
 * - Snapshot-based ACID transactions
 *
 * @example
 * ```typescript
 * import { createClient } from '@dotdo/kafkalake'
 * import { createIcebergCatalog } from '@dotdo/kafkalake/iceberg'
 *
 * // Create KafkaLake client with Iceberg catalog
 * const catalog = await createIcebergCatalog({
 *   type: 'filesystem',
 *   warehouse: './warehouse',
 * })
 *
 * const client = createClient({
 *   catalog, // Optional Iceberg catalog for topic management
 * })
 *
 * // Topics are now tracked as Iceberg tables
 * await client.produce('events', { action: 'click' })
 *
 * // Time travel queries
 * const catalog = client.getCatalog()
 * const oldSnapshot = catalog.getSnapshotAtTimestamp('events', Date.now() - 86400000)
 * ```
 *
 * @module iceberg-catalog
 */

import type { KafkaLakeMessage, QueryFilter, FindOptions } from '../types.js'
import { PermanentError, QueryError } from '../errors.js'

// ============================================================================
// Dynamic Iceberg Import (Optional Dependency)
// ============================================================================

// Iceberg types (defined inline to avoid hard dependency)
interface IcebergSchema {
  'schema-id': number
  type: 'struct'
  fields: Array<{
    id: number
    name: string
    required: boolean
    type: string | Record<string, unknown>
  }>
}

interface PartitionSpec {
  'spec-id': number
  fields: Array<{
    'source-id': number
    'field-id': number
    name: string
    transform: string
  }>
}

interface SortOrder {
  'order-id': number
  fields: Array<{
    'source-id': number
    transform: string
    direction: 'asc' | 'desc'
    'null-order': 'nulls-first' | 'nulls-last'
  }>
}

interface Snapshot {
  'snapshot-id': number
  'parent-snapshot-id'?: number
  'sequence-number': number
  'timestamp-ms': number
  'manifest-list': string
  summary: Record<string, string>
  'schema-id': number
}

interface TableMetadata {
  'format-version': 2
  'table-uuid': string
  location: string
  'last-sequence-number': number
  'last-updated-ms': number
  'last-column-id': number
  'current-schema-id': number
  schemas: IcebergSchema[]
  'default-spec-id': number
  'partition-specs': PartitionSpec[]
  'last-partition-id': number
  'default-sort-order-id': number
  'sort-orders': SortOrder[]
  properties: Record<string, string>
  'current-snapshot-id': number | null
  snapshots: Snapshot[]
  'snapshot-log': Array<{ 'timestamp-ms': number; 'snapshot-id': number }>
  'metadata-log': Array<{ 'timestamp-ms': number; 'metadata-file': string }>
  refs: Record<string, { type: 'branch' | 'tag'; 'snapshot-id': number }>
}

interface TableIdentifier {
  namespace: string[]
  name: string
}

// Iceberg module reference (loaded dynamically)
// eslint-disable-next-line @typescript-eslint/no-explicit-any
let icebergModule: any = null
let icebergLoaded = false
let icebergLoadPromise: Promise<boolean> | null = null

/**
 * Lazily load the @dotdo/iceberg module.
 *
 * Iceberg is an optional peer dependency. This function attempts to
 * dynamically import it, returning false if unavailable.
 *
 * @returns true if Iceberg was successfully loaded
 */
async function ensureIcebergModule(): Promise<boolean> {
  if (icebergLoaded) {
    return icebergModule !== null
  }

  if (icebergLoadPromise) {
    return icebergLoadPromise
  }

  icebergLoadPromise = (async () => {
    try {
      // Dynamic import to avoid hard dependency
      // Import both main module and catalog submodule
      const mainModule = await import('@dotdo/iceberg')
      const catalogModule = await import('@dotdo/iceberg/catalog')

      // Merge exports - catalog module has the catalog classes
      icebergModule = { ...mainModule, ...catalogModule }
      icebergLoaded = true
      return true
    } catch {
      // @dotdo/iceberg not installed
      icebergLoaded = true
      return false
    }
  })()

  return icebergLoadPromise
}

// ============================================================================
// Iceberg Catalog Configuration
// ============================================================================

/**
 * Configuration for Iceberg catalog integration.
 */
export interface IcebergCatalogConfig {
  /**
   * Catalog type: 'filesystem', 'memory', or 'rest'
   * @default 'filesystem'
   */
  type?: 'filesystem' | 'memory' | 'rest' | 'r2'

  /**
   * Catalog name for identification
   * @default 'kafkalake'
   */
  name?: string

  /**
   * Warehouse location (base path for table data)
   * Used for filesystem catalogs.
   */
  warehouse?: string

  /**
   * REST catalog URI
   * Used for REST-based catalogs (e.g., iceberg.do service)
   */
  uri?: string

  /**
   * Authentication credential
   */
  credential?: string

  /**
   * OAuth2 token for authentication
   */
  token?: string

  /**
   * Namespace for KafkaLake topics
   * @default ['kafkalake']
   */
  namespace?: string[]

  /**
   * Default table properties applied to all topic tables
   */
  defaultProperties?: Record<string, string>

  /**
   * Enable automatic table creation for new topics
   * @default true
   */
  autoCreateTables?: boolean

  /**
   * Enable automatic snapshot creation on flush
   * @default true
   */
  autoSnapshot?: boolean

  /**
   * Snapshot retention policy
   */
  retentionPolicy?: {
    /** Maximum age of snapshots to keep (ms) */
    maxSnapshotAgeMs?: number
    /** Minimum number of snapshots to keep */
    minSnapshotsToKeep?: number
  }
}

// ============================================================================
// Iceberg Catalog Interface
// ============================================================================

/**
 * KafkaLake Iceberg Catalog
 *
 * Provides Iceberg table management for KafkaLake topics.
 * Topics are represented as Iceberg tables with a standard schema.
 */
export interface KafkaLakeIcebergCatalog {
  /**
   * Get the catalog name
   */
  getName(): string

  /**
   * Get the namespace for KafkaLake topics
   */
  getNamespace(): string[]

  /**
   * Check if Iceberg support is available
   */
  isAvailable(): boolean

  /**
   * Initialize the catalog (create namespace if needed)
   */
  initialize(): Promise<void>

  /**
   * Register a topic as an Iceberg table
   *
   * @param topic - Topic name
   * @param location - Table data location
   */
  registerTopic(topic: string, location: string): Promise<void>

  /**
   * Check if a topic is registered as an Iceberg table
   */
  isTopicRegistered(topic: string): Promise<boolean>

  /**
   * Get table metadata for a topic
   */
  getTableMetadata(topic: string): Promise<TableMetadata | null>

  /**
   * Create a new snapshot for a topic
   *
   * @param topic - Topic name
   * @param dataFiles - Array of data file paths added in this snapshot
   * @param summary - Snapshot summary statistics
   */
  createSnapshot(
    topic: string,
    dataFiles: Array<{
      path: string
      recordCount: number
      fileSizeBytes: number
    }>,
    summary?: {
      addedRecords?: number
      addedFiles?: number
      totalRecords?: number
      totalFiles?: number
    }
  ): Promise<Snapshot>

  /**
   * Get snapshot at a specific timestamp (time travel)
   *
   * @param topic - Topic name
   * @param timestampMs - Timestamp in milliseconds
   */
  getSnapshotAtTimestamp(topic: string, timestampMs: number): Promise<Snapshot | null>

  /**
   * Get snapshot by ID
   */
  getSnapshotById(topic: string, snapshotId: number): Promise<Snapshot | null>

  /**
   * Get all snapshots for a topic
   */
  getSnapshots(topic: string): Promise<Snapshot[]>

  /**
   * Get current snapshot for a topic
   */
  getCurrentSnapshot(topic: string): Promise<Snapshot | null>

  /**
   * Expire old snapshots based on retention policy
   *
   * @param topic - Topic name
   * @param olderThanMs - Expire snapshots older than this timestamp (ms)
   */
  expireSnapshots(topic: string, olderThanMs?: number): Promise<{
    expiredCount: number
    retainedCount: number
  }>

  /**
   * List all registered topics
   */
  listTopics(): Promise<string[]>

  /**
   * Drop a topic from the catalog
   *
   * @param topic - Topic name
   * @param purge - If true, also delete data files
   */
  dropTopic(topic: string, purge?: boolean): Promise<boolean>

  /**
   * Close the catalog and release resources
   */
  close(): Promise<void>
}

// ============================================================================
// Default KafkaLake Table Schema
// ============================================================================

/**
 * Default Iceberg schema for KafkaLake topic tables.
 *
 * This schema matches the KafkaLakeMessage structure:
 * - _offset: Message offset (long, required)
 * - _ts: Timestamp in nanoseconds (long, required)
 * - _partition: Partition number (int, required)
 * - _key: Message key (string, optional)
 * - _headers: Message headers (map<string, string>, optional)
 * - _value: Message value (string/JSON, optional)
 */
export function createKafkaLakeTableSchema(schemaId = 0): IcebergSchema {
  return {
    'schema-id': schemaId,
    type: 'struct',
    fields: [
      { id: 1, name: '_offset', required: true, type: 'long' },
      { id: 2, name: '_ts', required: true, type: 'long' },
      { id: 3, name: '_partition', required: true, type: 'int' },
      { id: 4, name: '_key', required: false, type: 'string' },
      {
        id: 5,
        name: '_headers',
        required: false,
        type: { type: 'map', 'key-id': 6, 'value-id': 7, key: 'string', value: 'string' },
      },
      { id: 8, name: '_value', required: false, type: 'string' },
    ],
  }
}

/**
 * Create default partition spec (unpartitioned)
 */
export function createKafkaLakePartitionSpec(specId = 0): PartitionSpec {
  return {
    'spec-id': specId,
    fields: [],
  }
}

/**
 * Create default sort order (sorted by _offset ascending)
 */
export function createKafkaLakeSortOrder(orderId = 0): SortOrder {
  return {
    'order-id': orderId,
    fields: [
      {
        'source-id': 1, // _offset field
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-last',
      },
    ],
  }
}

// ============================================================================
// Simple In-Memory Storage for FileSystemCatalog
// ============================================================================

/**
 * Simple in-memory storage implementation for FileSystemCatalog.
 *
 * This provides basic storage functionality without actual filesystem access.
 * For production use with filesystem catalogs, users should provide their own
 * storage backend that implements actual file I/O.
 *
 * The storage interface matches the Iceberg StorageBackend:
 * - exists(path): Check if a file exists
 * - get(path): Read file content as Uint8Array
 * - put(path, data): Write file content
 * - delete(path): Delete a file
 * - list(prefix): List files with a given prefix
 */
function createSimpleStorage() {
  const files = new Map<string, Uint8Array>()

  return {
    async exists(path: string): Promise<boolean> {
      return files.has(path)
    },

    async get(path: string): Promise<Uint8Array> {
      const data = files.get(path)
      if (!data) {
        throw new PermanentError(`File not found: ${path}`, { code: 'FILE_NOT_FOUND' })
      }
      return data
    },

    async put(path: string, data: Uint8Array | string): Promise<void> {
      const bytes =
        typeof data === 'string' ? new TextEncoder().encode(data) : data
      files.set(path, bytes)
    },

    async delete(path: string): Promise<void> {
      files.delete(path)
    },

    async list(prefix: string): Promise<string[]> {
      const results: string[] = []
      for (const key of files.keys()) {
        if (key.startsWith(prefix)) {
          results.push(key)
        }
      }
      return results
    },
  }
}

// ============================================================================
// Iceberg Catalog Implementation
// ============================================================================

/**
 * Implementation of KafkaLakeIcebergCatalog
 */
class IcebergCatalogImpl implements KafkaLakeIcebergCatalog {
  private readonly config: Required<
    Pick<IcebergCatalogConfig, 'type' | 'name' | 'namespace' | 'autoCreateTables' | 'autoSnapshot'>
  > &
    IcebergCatalogConfig
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  private catalog: any = null
  private initialized = false
  private available = false

  constructor(config: IcebergCatalogConfig) {
    this.config = {
      type: config.type ?? 'filesystem',
      name: config.name ?? 'kafkalake',
      namespace: config.namespace ?? ['kafkalake'],
      autoCreateTables: config.autoCreateTables ?? true,
      autoSnapshot: config.autoSnapshot ?? true,
      ...config,
    }
  }

  getName(): string {
    return this.config.name
  }

  getNamespace(): string[] {
    return this.config.namespace
  }

  isAvailable(): boolean {
    return this.available
  }

  async initialize(): Promise<void> {
    if (this.initialized) return

    // Try to load Iceberg module
    const hasIceberg = await ensureIcebergModule()
    if (!hasIceberg || !icebergModule) {
      this.available = false
      this.initialized = true
      return
    }

    try {
      // Create catalog based on type
      const { createCatalog, FileSystemCatalog, MemoryCatalog } = icebergModule

      if (this.config.type === 'memory') {
        // Memory catalog - simple in-memory storage
        this.catalog = new MemoryCatalog({
          name: this.config.name,
        })
      } else if (this.config.type === 'filesystem' && FileSystemCatalog) {
        // FileSystemCatalog requires a storage backend
        // For now, we'll create a simple in-memory storage if none provided
        // In production, users should provide a proper storage backend
        const warehouse = this.config.warehouse ?? './.kafkalake-iceberg'

        // Create a simple in-memory storage implementation
        const storage = createSimpleStorage()

        this.catalog = new FileSystemCatalog({
          name: this.config.name,
          warehouse,
          storage,
        })
      } else if (createCatalog) {
        // Use factory for other types (rest, r2, etc.)
        this.catalog = await createCatalog({
          type: this.config.type,
          name: this.config.name,
          warehouse: this.config.warehouse,
          uri: this.config.uri,
          credential: this.config.credential,
          token: this.config.token,
          defaultProperties: this.config.defaultProperties,
        })
      }

      if (this.catalog) {
        // Initialize the catalog
        if (typeof this.catalog.initialize === 'function') {
          await this.catalog.initialize()
        }

        // Ensure namespace exists
        const namespaceExists = await this.catalog.namespaceExists(this.config.namespace)
        if (!namespaceExists) {
          await this.catalog.createNamespace(this.config.namespace, {
            description: 'KafkaLake topic tables',
          })
        }

        this.available = true
      }
    } catch (error) {
      // Catalog creation failed
      console.warn('Failed to initialize Iceberg catalog:', error)
      this.available = false
    }

    this.initialized = true
  }

  private getTableIdentifier(topic: string): TableIdentifier {
    return {
      namespace: this.config.namespace,
      name: topic,
    }
  }

  async registerTopic(topic: string, location: string): Promise<void> {
    if (!this.available || !this.catalog) return

    const identifier = this.getTableIdentifier(topic)

    // Check if table already exists
    const exists = await this.catalog.tableExists(identifier)
    if (exists) return

    // Create new table with KafkaLake schema
    await this.catalog.createTable(this.config.namespace, {
      name: topic,
      schema: createKafkaLakeTableSchema(),
      partitionSpec: createKafkaLakePartitionSpec(),
      sortOrder: createKafkaLakeSortOrder(),
      location,
      properties: {
        'kafkalake.topic': topic,
        'kafkalake.format': 'parquet',
        ...this.config.defaultProperties,
      },
    })
  }

  async isTopicRegistered(topic: string): Promise<boolean> {
    if (!this.available || !this.catalog) return false

    const identifier = this.getTableIdentifier(topic)
    return await this.catalog.tableExists(identifier)
  }

  async getTableMetadata(topic: string): Promise<TableMetadata | null> {
    if (!this.available || !this.catalog) return null

    const identifier = this.getTableIdentifier(topic)
    try {
      return await this.catalog.loadTable(identifier)
    } catch {
      return null
    }
  }

  async createSnapshot(
    topic: string,
    dataFiles: Array<{ path: string; recordCount: number; fileSizeBytes: number }>,
    summary?: { addedRecords?: number; addedFiles?: number; totalRecords?: number; totalFiles?: number }
  ): Promise<Snapshot> {
    if (!this.available || !this.catalog || !icebergModule) {
      throw new PermanentError('Iceberg catalog not available', { code: 'ICEBERG_UNAVAILABLE' })
    }

    const identifier = this.getTableIdentifier(topic)
    const metadata = await this.catalog.loadTable(identifier)

    if (!metadata) {
      throw new QueryError(`Table not found: ${topic}`)
    }

    // Use SnapshotManager from @dotdo/iceberg
    const { SnapshotManager } = icebergModule
    const manager = new SnapshotManager(metadata, this.config.retentionPolicy)

    // Create new snapshot
    const snapshot = manager.createSnapshot({
      manifestListPath: `${metadata.location}/metadata/snap-${Date.now()}.avro`,
      addedFiles: dataFiles.length,
      addedRecords: summary?.addedRecords ?? dataFiles.reduce((sum, f) => sum + f.recordCount, 0),
      addedBytes: dataFiles.reduce((sum, f) => sum + f.fileSizeBytes, 0),
      existingFiles: metadata.snapshots.length > 0 ? 1 : 0,
      existingRecords: summary?.totalRecords,
      existingBytes: undefined,
    })

    // Commit the snapshot
    await this.catalog.commitTable({
      identifier,
      requirements: [
        {
          type: 'assert-ref-snapshot-id',
          ref: 'main',
          'snapshot-id': metadata['current-snapshot-id'],
        },
      ],
      updates: [
        { action: 'add-snapshot', snapshot },
        {
          action: 'set-snapshot-ref',
          'ref-name': 'main',
          type: 'branch',
          'snapshot-id': snapshot['snapshot-id'],
        },
      ],
    })

    return snapshot
  }

  async getSnapshotAtTimestamp(topic: string, timestampMs: number): Promise<Snapshot | null> {
    if (!this.available || !this.catalog || !icebergModule) return null

    const metadata = await this.getTableMetadata(topic)
    if (!metadata) return null

    const { getSnapshotAtTimestamp } = icebergModule
    return getSnapshotAtTimestamp(metadata, timestampMs) ?? null
  }

  async getSnapshotById(topic: string, snapshotId: number): Promise<Snapshot | null> {
    if (!this.available || !this.catalog || !icebergModule) return null

    const metadata = await this.getTableMetadata(topic)
    if (!metadata) return null

    const { getSnapshotById } = icebergModule
    return getSnapshotById(metadata, snapshotId) ?? null
  }

  async getSnapshots(topic: string): Promise<Snapshot[]> {
    const metadata = await this.getTableMetadata(topic)
    return metadata?.snapshots ?? []
  }

  async getCurrentSnapshot(topic: string): Promise<Snapshot | null> {
    if (!this.available || !this.catalog || !icebergModule) return null

    const metadata = await this.getTableMetadata(topic)
    if (!metadata) return null

    const { getCurrentSnapshot } = icebergModule
    return getCurrentSnapshot(metadata) ?? null
  }

  async expireSnapshots(
    topic: string,
    olderThanMs?: number
  ): Promise<{ expiredCount: number; retainedCount: number }> {
    if (!this.available || !this.catalog || !icebergModule) {
      return { expiredCount: 0, retainedCount: 0 }
    }

    const metadata = await this.getTableMetadata(topic)
    if (!metadata) {
      return { expiredCount: 0, retainedCount: 0 }
    }

    const { SnapshotManager } = icebergModule
    const manager = new SnapshotManager(metadata, this.config.retentionPolicy)

    const expireTimestamp = olderThanMs ?? Date.now() - (this.config.retentionPolicy?.maxSnapshotAgeMs ?? 86400000)
    const result = manager.expireSnapshots(expireTimestamp)

    // Commit the expiration
    if (result.expiredCount > 0) {
      const updatedMetadata = manager.getMetadata()
      const identifier = this.getTableIdentifier(topic)

      await this.catalog.commitTable({
        identifier,
        requirements: [
          {
            type: 'assert-ref-snapshot-id',
            ref: 'main',
            'snapshot-id': metadata['current-snapshot-id'],
          },
        ],
        updates: [
          {
            action: 'remove-snapshots',
            'snapshot-ids': result.expiredSnapshots.map((s: Snapshot) => s['snapshot-id']),
          },
        ],
      })
    }

    return {
      expiredCount: result.expiredCount,
      retainedCount: result.retainedCount,
    }
  }

  async listTopics(): Promise<string[]> {
    if (!this.available || !this.catalog) return []

    const tables = await this.catalog.listTables(this.config.namespace)
    return tables.map((t: TableIdentifier) => t.name)
  }

  async dropTopic(topic: string, purge = false): Promise<boolean> {
    if (!this.available || !this.catalog) return false

    const identifier = this.getTableIdentifier(topic)
    return await this.catalog.dropTable(identifier, purge)
  }

  async close(): Promise<void> {
    if (this.catalog && typeof this.catalog.close === 'function') {
      await this.catalog.close()
    }
  }
}

// ============================================================================
// Factory Functions
// ============================================================================

/**
 * Create a KafkaLake Iceberg Catalog
 *
 * @param config - Catalog configuration
 * @returns Initialized catalog instance
 *
 * @example Filesystem catalog
 * ```typescript
 * const catalog = await createIcebergCatalog({
 *   type: 'filesystem',
 *   warehouse: './warehouse',
 * })
 * ```
 *
 * @example REST catalog (iceberg.do)
 * ```typescript
 * const catalog = await createIcebergCatalog({
 *   type: 'rest',
 *   uri: 'https://iceberg.do/v1',
 *   token: 'your-oauth-token',
 * })
 * ```
 */
export async function createIcebergCatalog(config: IcebergCatalogConfig): Promise<KafkaLakeIcebergCatalog> {
  const catalog = new IcebergCatalogImpl(config)
  await catalog.initialize()
  return catalog
}

/**
 * Check if Iceberg support is available
 *
 * @returns true if @dotdo/iceberg is installed and loadable
 */
export async function isIcebergAvailable(): Promise<boolean> {
  return ensureIcebergModule()
}

// ============================================================================
// Re-exports for Convenience
// ============================================================================

export type { TableMetadata, Snapshot, IcebergSchema, PartitionSpec, SortOrder, TableIdentifier }
