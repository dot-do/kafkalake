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
interface IcebergSchema {
    'schema-id': number;
    type: 'struct';
    fields: Array<{
        id: number;
        name: string;
        required: boolean;
        type: string | Record<string, unknown>;
    }>;
}
interface PartitionSpec {
    'spec-id': number;
    fields: Array<{
        'source-id': number;
        'field-id': number;
        name: string;
        transform: string;
    }>;
}
interface SortOrder {
    'order-id': number;
    fields: Array<{
        'source-id': number;
        transform: string;
        direction: 'asc' | 'desc';
        'null-order': 'nulls-first' | 'nulls-last';
    }>;
}
interface Snapshot {
    'snapshot-id': number;
    'parent-snapshot-id'?: number;
    'sequence-number': number;
    'timestamp-ms': number;
    'manifest-list': string;
    summary: Record<string, string>;
    'schema-id': number;
}
interface TableMetadata {
    'format-version': 2;
    'table-uuid': string;
    location: string;
    'last-sequence-number': number;
    'last-updated-ms': number;
    'last-column-id': number;
    'current-schema-id': number;
    schemas: IcebergSchema[];
    'default-spec-id': number;
    'partition-specs': PartitionSpec[];
    'last-partition-id': number;
    'default-sort-order-id': number;
    'sort-orders': SortOrder[];
    properties: Record<string, string>;
    'current-snapshot-id': number | null;
    snapshots: Snapshot[];
    'snapshot-log': Array<{
        'timestamp-ms': number;
        'snapshot-id': number;
    }>;
    'metadata-log': Array<{
        'timestamp-ms': number;
        'metadata-file': string;
    }>;
    refs: Record<string, {
        type: 'branch' | 'tag';
        'snapshot-id': number;
    }>;
}
interface TableIdentifier {
    namespace: string[];
    name: string;
}
/**
 * Configuration for Iceberg catalog integration.
 */
export interface IcebergCatalogConfig {
    /**
     * Catalog type: 'filesystem', 'memory', or 'rest'
     * @default 'filesystem'
     */
    type?: 'filesystem' | 'memory' | 'rest' | 'r2';
    /**
     * Catalog name for identification
     * @default 'kafkalake'
     */
    name?: string;
    /**
     * Warehouse location (base path for table data)
     * Used for filesystem catalogs.
     */
    warehouse?: string;
    /**
     * REST catalog URI
     * Used for REST-based catalogs (e.g., iceberg.do service)
     */
    uri?: string;
    /**
     * Authentication credential
     */
    credential?: string;
    /**
     * OAuth2 token for authentication
     */
    token?: string;
    /**
     * Namespace for KafkaLake topics
     * @default ['kafkalake']
     */
    namespace?: string[];
    /**
     * Default table properties applied to all topic tables
     */
    defaultProperties?: Record<string, string>;
    /**
     * Enable automatic table creation for new topics
     * @default true
     */
    autoCreateTables?: boolean;
    /**
     * Enable automatic snapshot creation on flush
     * @default true
     */
    autoSnapshot?: boolean;
    /**
     * Snapshot retention policy
     */
    retentionPolicy?: {
        /** Maximum age of snapshots to keep (ms) */
        maxSnapshotAgeMs?: number;
        /** Minimum number of snapshots to keep */
        minSnapshotsToKeep?: number;
    };
}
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
    getName(): string;
    /**
     * Get the namespace for KafkaLake topics
     */
    getNamespace(): string[];
    /**
     * Check if Iceberg support is available
     */
    isAvailable(): boolean;
    /**
     * Initialize the catalog (create namespace if needed)
     */
    initialize(): Promise<void>;
    /**
     * Register a topic as an Iceberg table
     *
     * @param topic - Topic name
     * @param location - Table data location
     */
    registerTopic(topic: string, location: string): Promise<void>;
    /**
     * Check if a topic is registered as an Iceberg table
     */
    isTopicRegistered(topic: string): Promise<boolean>;
    /**
     * Get table metadata for a topic
     */
    getTableMetadata(topic: string): Promise<TableMetadata | null>;
    /**
     * Create a new snapshot for a topic
     *
     * @param topic - Topic name
     * @param dataFiles - Array of data file paths added in this snapshot
     * @param summary - Snapshot summary statistics
     */
    createSnapshot(topic: string, dataFiles: Array<{
        path: string;
        recordCount: number;
        fileSizeBytes: number;
    }>, summary?: {
        addedRecords?: number;
        addedFiles?: number;
        totalRecords?: number;
        totalFiles?: number;
    }): Promise<Snapshot>;
    /**
     * Get snapshot at a specific timestamp (time travel)
     *
     * @param topic - Topic name
     * @param timestampMs - Timestamp in milliseconds
     */
    getSnapshotAtTimestamp(topic: string, timestampMs: number): Promise<Snapshot | null>;
    /**
     * Get snapshot by ID
     */
    getSnapshotById(topic: string, snapshotId: number): Promise<Snapshot | null>;
    /**
     * Get all snapshots for a topic
     */
    getSnapshots(topic: string): Promise<Snapshot[]>;
    /**
     * Get current snapshot for a topic
     */
    getCurrentSnapshot(topic: string): Promise<Snapshot | null>;
    /**
     * Expire old snapshots based on retention policy
     *
     * @param topic - Topic name
     * @param olderThanMs - Expire snapshots older than this timestamp (ms)
     */
    expireSnapshots(topic: string, olderThanMs?: number): Promise<{
        expiredCount: number;
        retainedCount: number;
    }>;
    /**
     * List all registered topics
     */
    listTopics(): Promise<string[]>;
    /**
     * Drop a topic from the catalog
     *
     * @param topic - Topic name
     * @param purge - If true, also delete data files
     */
    dropTopic(topic: string, purge?: boolean): Promise<boolean>;
    /**
     * Close the catalog and release resources
     */
    close(): Promise<void>;
}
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
export declare function createKafkaLakeTableSchema(schemaId?: number): IcebergSchema;
/**
 * Create default partition spec (unpartitioned)
 */
export declare function createKafkaLakePartitionSpec(specId?: number): PartitionSpec;
/**
 * Create default sort order (sorted by _offset ascending)
 */
export declare function createKafkaLakeSortOrder(orderId?: number): SortOrder;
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
export declare function createIcebergCatalog(config: IcebergCatalogConfig): Promise<KafkaLakeIcebergCatalog>;
/**
 * Check if Iceberg support is available
 *
 * @returns true if @dotdo/iceberg is installed and loadable
 */
export declare function isIcebergAvailable(): Promise<boolean>;
export type { TableMetadata, Snapshot, IcebergSchema, PartitionSpec, SortOrder, TableIdentifier };
//# sourceMappingURL=iceberg-catalog.d.ts.map