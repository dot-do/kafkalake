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
// Iceberg module reference (loaded dynamically)
// eslint-disable-next-line @typescript-eslint/no-explicit-any
let icebergModule = null;
let icebergLoaded = false;
let icebergLoadPromise = null;
/**
 * Lazily load the @dotdo/iceberg module.
 *
 * Iceberg is an optional peer dependency. This function attempts to
 * dynamically import it, returning false if unavailable.
 *
 * @returns true if Iceberg was successfully loaded
 */
async function ensureIcebergModule() {
    if (icebergLoaded) {
        return icebergModule !== null;
    }
    if (icebergLoadPromise) {
        return icebergLoadPromise;
    }
    icebergLoadPromise = (async () => {
        try {
            // Dynamic import to avoid hard dependency
            // Import both main module and catalog submodule
            const mainModule = await import('@dotdo/iceberg');
            const catalogModule = await import('@dotdo/iceberg/catalog');
            // Merge exports - catalog module has the catalog classes
            icebergModule = { ...mainModule, ...catalogModule };
            icebergLoaded = true;
            return true;
        }
        catch {
            // @dotdo/iceberg not installed
            icebergLoaded = true;
            return false;
        }
    })();
    return icebergLoadPromise;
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
export function createKafkaLakeTableSchema(schemaId = 0) {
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
    };
}
/**
 * Create default partition spec (unpartitioned)
 */
export function createKafkaLakePartitionSpec(specId = 0) {
    return {
        'spec-id': specId,
        fields: [],
    };
}
/**
 * Create default sort order (sorted by _offset ascending)
 */
export function createKafkaLakeSortOrder(orderId = 0) {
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
    };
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
    const files = new Map();
    return {
        async exists(path) {
            return files.has(path);
        },
        async get(path) {
            const data = files.get(path);
            if (!data) {
                throw new Error(`File not found: ${path}`);
            }
            return data;
        },
        async put(path, data) {
            const bytes = typeof data === 'string' ? new TextEncoder().encode(data) : data;
            files.set(path, bytes);
        },
        async delete(path) {
            files.delete(path);
        },
        async list(prefix) {
            const results = [];
            for (const key of files.keys()) {
                if (key.startsWith(prefix)) {
                    results.push(key);
                }
            }
            return results;
        },
    };
}
// ============================================================================
// Iceberg Catalog Implementation
// ============================================================================
/**
 * Implementation of KafkaLakeIcebergCatalog
 */
class IcebergCatalogImpl {
    config;
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    catalog = null;
    initialized = false;
    available = false;
    constructor(config) {
        this.config = {
            type: config.type ?? 'filesystem',
            name: config.name ?? 'kafkalake',
            namespace: config.namespace ?? ['kafkalake'],
            autoCreateTables: config.autoCreateTables ?? true,
            autoSnapshot: config.autoSnapshot ?? true,
            ...config,
        };
    }
    getName() {
        return this.config.name;
    }
    getNamespace() {
        return this.config.namespace;
    }
    isAvailable() {
        return this.available;
    }
    async initialize() {
        if (this.initialized)
            return;
        // Try to load Iceberg module
        const hasIceberg = await ensureIcebergModule();
        if (!hasIceberg || !icebergModule) {
            this.available = false;
            this.initialized = true;
            return;
        }
        try {
            // Create catalog based on type
            const { createCatalog, FileSystemCatalog, MemoryCatalog } = icebergModule;
            if (this.config.type === 'memory') {
                // Memory catalog - simple in-memory storage
                this.catalog = new MemoryCatalog({
                    name: this.config.name,
                });
            }
            else if (this.config.type === 'filesystem' && FileSystemCatalog) {
                // FileSystemCatalog requires a storage backend
                // For now, we'll create a simple in-memory storage if none provided
                // In production, users should provide a proper storage backend
                const warehouse = this.config.warehouse ?? './.kafkalake-iceberg';
                // Create a simple in-memory storage implementation
                const storage = createSimpleStorage();
                this.catalog = new FileSystemCatalog({
                    name: this.config.name,
                    warehouse,
                    storage,
                });
            }
            else if (createCatalog) {
                // Use factory for other types (rest, r2, etc.)
                this.catalog = await createCatalog({
                    type: this.config.type,
                    name: this.config.name,
                    warehouse: this.config.warehouse,
                    uri: this.config.uri,
                    credential: this.config.credential,
                    token: this.config.token,
                    defaultProperties: this.config.defaultProperties,
                });
            }
            if (this.catalog) {
                // Initialize the catalog
                if (typeof this.catalog.initialize === 'function') {
                    await this.catalog.initialize();
                }
                // Ensure namespace exists
                const namespaceExists = await this.catalog.namespaceExists(this.config.namespace);
                if (!namespaceExists) {
                    await this.catalog.createNamespace(this.config.namespace, {
                        description: 'KafkaLake topic tables',
                    });
                }
                this.available = true;
            }
        }
        catch (error) {
            // Catalog creation failed
            console.warn('Failed to initialize Iceberg catalog:', error);
            this.available = false;
        }
        this.initialized = true;
    }
    getTableIdentifier(topic) {
        return {
            namespace: this.config.namespace,
            name: topic,
        };
    }
    async registerTopic(topic, location) {
        if (!this.available || !this.catalog)
            return;
        const identifier = this.getTableIdentifier(topic);
        // Check if table already exists
        const exists = await this.catalog.tableExists(identifier);
        if (exists)
            return;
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
        });
    }
    async isTopicRegistered(topic) {
        if (!this.available || !this.catalog)
            return false;
        const identifier = this.getTableIdentifier(topic);
        return await this.catalog.tableExists(identifier);
    }
    async getTableMetadata(topic) {
        if (!this.available || !this.catalog)
            return null;
        const identifier = this.getTableIdentifier(topic);
        try {
            return await this.catalog.loadTable(identifier);
        }
        catch {
            return null;
        }
    }
    async createSnapshot(topic, dataFiles, summary) {
        if (!this.available || !this.catalog || !icebergModule) {
            throw new Error('Iceberg catalog not available');
        }
        const identifier = this.getTableIdentifier(topic);
        const metadata = await this.catalog.loadTable(identifier);
        if (!metadata) {
            throw new Error(`Table not found: ${topic}`);
        }
        // Use SnapshotManager from @dotdo/iceberg
        const { SnapshotManager } = icebergModule;
        const manager = new SnapshotManager(metadata, this.config.retentionPolicy);
        // Create new snapshot
        const snapshot = manager.createSnapshot({
            manifestListPath: `${metadata.location}/metadata/snap-${Date.now()}.avro`,
            addedFiles: dataFiles.length,
            addedRecords: summary?.addedRecords ?? dataFiles.reduce((sum, f) => sum + f.recordCount, 0),
            addedBytes: dataFiles.reduce((sum, f) => sum + f.fileSizeBytes, 0),
            existingFiles: metadata.snapshots.length > 0 ? 1 : 0,
            existingRecords: summary?.totalRecords,
            existingBytes: undefined,
        });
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
        });
        return snapshot;
    }
    async getSnapshotAtTimestamp(topic, timestampMs) {
        if (!this.available || !this.catalog || !icebergModule)
            return null;
        const metadata = await this.getTableMetadata(topic);
        if (!metadata)
            return null;
        const { getSnapshotAtTimestamp } = icebergModule;
        return getSnapshotAtTimestamp(metadata, timestampMs) ?? null;
    }
    async getSnapshotById(topic, snapshotId) {
        if (!this.available || !this.catalog || !icebergModule)
            return null;
        const metadata = await this.getTableMetadata(topic);
        if (!metadata)
            return null;
        const { getSnapshotById } = icebergModule;
        return getSnapshotById(metadata, snapshotId) ?? null;
    }
    async getSnapshots(topic) {
        const metadata = await this.getTableMetadata(topic);
        return metadata?.snapshots ?? [];
    }
    async getCurrentSnapshot(topic) {
        if (!this.available || !this.catalog || !icebergModule)
            return null;
        const metadata = await this.getTableMetadata(topic);
        if (!metadata)
            return null;
        const { getCurrentSnapshot } = icebergModule;
        return getCurrentSnapshot(metadata) ?? null;
    }
    async expireSnapshots(topic, olderThanMs) {
        if (!this.available || !this.catalog || !icebergModule) {
            return { expiredCount: 0, retainedCount: 0 };
        }
        const metadata = await this.getTableMetadata(topic);
        if (!metadata) {
            return { expiredCount: 0, retainedCount: 0 };
        }
        const { SnapshotManager } = icebergModule;
        const manager = new SnapshotManager(metadata, this.config.retentionPolicy);
        const expireTimestamp = olderThanMs ?? Date.now() - (this.config.retentionPolicy?.maxSnapshotAgeMs ?? 86400000);
        const result = manager.expireSnapshots(expireTimestamp);
        // Commit the expiration
        if (result.expiredCount > 0) {
            const updatedMetadata = manager.getMetadata();
            const identifier = this.getTableIdentifier(topic);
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
                        'snapshot-ids': result.expiredSnapshots.map((s) => s['snapshot-id']),
                    },
                ],
            });
        }
        return {
            expiredCount: result.expiredCount,
            retainedCount: result.retainedCount,
        };
    }
    async listTopics() {
        if (!this.available || !this.catalog)
            return [];
        const tables = await this.catalog.listTables(this.config.namespace);
        return tables.map((t) => t.name);
    }
    async dropTopic(topic, purge = false) {
        if (!this.available || !this.catalog)
            return false;
        const identifier = this.getTableIdentifier(topic);
        return await this.catalog.dropTable(identifier, purge);
    }
    async close() {
        if (this.catalog && typeof this.catalog.close === 'function') {
            await this.catalog.close();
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
export async function createIcebergCatalog(config) {
    const catalog = new IcebergCatalogImpl(config);
    await catalog.initialize();
    return catalog;
}
/**
 * Check if Iceberg support is available
 *
 * @returns true if @dotdo/iceberg is installed and loadable
 */
export async function isIcebergAvailable() {
    return ensureIcebergModule();
}
//# sourceMappingURL=iceberg-catalog.js.map