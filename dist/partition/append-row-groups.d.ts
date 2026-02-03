/**
 * Append Row Groups to Parquet Files
 *
 * Implements efficient append-only operations for Parquet files by:
 * 1. Reading existing footer metadata
 * 2. Writing new row groups after existing data
 * 3. Rewriting only the footer (not the existing data)
 *
 * This enables efficient streaming append to Parquet files without
 * full file rewrites.
 *
 * @module partition/append-row-groups
 */
import type { KafkaLakeMessage } from '../types.js';
/**
 * Base error class for KafkaLake append operations
 */
export declare class AppendRowGroupError extends Error {
    readonly code: AppendErrorCode;
    readonly details?: Record<string, unknown> | undefined;
    constructor(message: string, code: AppendErrorCode, details?: Record<string, unknown> | undefined);
}
/**
 * Error codes for append operations
 */
export type AppendErrorCode = 'FILE_NOT_FOUND' | 'INVALID_PARQUET' | 'EMPTY_MESSAGE_ARRAY' | 'LOCK_TIMEOUT' | 'WRITE_FAILED' | 'METADATA_PARSE_ERROR';
/**
 * Storage backend interface for file operations.
 * Provides a minimal abstraction over different storage systems (local, S3, R2, etc.)
 */
export interface StorageBackend {
    /** Read entire file contents */
    read(path: string): Promise<Uint8Array>;
    /** Write data to a file (creates or overwrites) */
    write(path: string, data: Uint8Array): Promise<void>;
    /** Delete a file */
    delete(path: string): Promise<void>;
    /** Get file statistics, returns null if file doesn't exist */
    stat(path: string): Promise<{
        size: number;
        lastModified?: Date;
    } | null>;
    /** Read a byte range from a file */
    readRange(path: string, start: number, end: number): Promise<Uint8Array>;
}
/**
 * AsyncBuffer interface for byte-range reads.
 * Compatible with hyparquet's file reading requirements.
 */
export interface AsyncBuffer {
    /** Total size of the buffer in bytes */
    byteLength: number;
    /** Read a slice of the buffer */
    slice(start: number, end?: number): Promise<ArrayBuffer | Uint8Array> | ArrayBuffer | Uint8Array;
}
/**
 * Parquet file metadata extracted from the footer.
 * Contains schema, row group information, and custom key-value metadata.
 */
export interface ParquetFooter {
    /** Schema defining all columns in the file */
    schema: ParquetSchema;
    /** Number of row groups in file */
    numRowGroups: number;
    /** Total number of rows across all row groups */
    numRows: bigint;
    /** Metadata for each row group */
    rowGroups: RowGroupMetadata[];
    /** Custom key-value metadata (e.g., kafkalake.version) */
    keyValueMetadata: Record<string, string>;
    /** Application that created the file */
    createdBy?: string;
}
/**
 * Schema definition for a Parquet file
 */
export interface ParquetSchema {
    /** List of column definitions */
    fields: ParquetField[];
}
/**
 * Definition of a single column in the Parquet schema
 */
export interface ParquetField {
    /** Column name */
    name: string;
    /** Data type of the column */
    type: ParquetFieldType;
    /** Whether the column can contain null values */
    optional?: boolean;
    /** Child fields for nested types */
    children?: ParquetField[];
}
/** Supported Parquet field types */
export type ParquetFieldType = 'boolean' | 'int32' | 'int64' | 'float' | 'double' | 'string' | 'binary' | 'variant';
/**
 * Metadata for a single row group within a Parquet file
 */
export interface RowGroupMetadata {
    /** Zero-based index of this row group */
    index: number;
    /** Number of rows in this row group */
    numRows: bigint;
    /** Total size after compression */
    totalCompressedSize: bigint;
    /** Total size before compression */
    totalUncompressedSize: bigint;
    /** Metadata for each column chunk */
    columns: ColumnChunkMetadata[];
    /** Byte offset where this row group starts in the file */
    fileOffset: bigint;
}
/**
 * Metadata for a column chunk within a row group
 */
export interface ColumnChunkMetadata {
    /** Column path (dot-separated for nested columns) */
    path: string;
    /** Encoding used for this column (e.g., PLAIN, RLE) */
    encoding: string;
    /** Compression codec (e.g., SNAPPY, ZSTD) */
    compression: string;
    /** Column statistics for predicate pushdown */
    statistics?: ColumnStatistics;
    /** Byte offset of bloom filter (if present) */
    bloomFilterOffset?: bigint;
    /** Length of bloom filter in bytes */
    bloomFilterLength?: number;
    /** Byte offset of the data page */
    dataPageOffset: bigint;
    /** Byte offset of dictionary page (if present) */
    dictPageOffset?: bigint;
}
/**
 * Column statistics for filtering and optimization
 */
export interface ColumnStatistics {
    /** Minimum value in the column (type-dependent) */
    min?: unknown;
    /** Maximum value in the column (type-dependent) */
    max?: unknown;
    /** Count of null values */
    nullCount: bigint;
    /** Count of distinct values (optional, expensive to compute) */
    distinctCount?: bigint;
}
/**
 * Configuration for bloom filter creation
 */
export interface BloomFilterConfig {
    /** Column names to create bloom filters for */
    columns: string[];
    /** Expected number of distinct values (affects filter size) */
    expectedDistinct?: number;
    /** Target false positive probability (default: 0.01 = 1%) */
    fpp?: number;
}
/** Supported compression codecs */
export type CompressionCodec = 'UNCOMPRESSED' | 'SNAPPY' | 'LZ4' | 'GZIP' | 'ZSTD';
/** Write mode for append operations */
export type WriteMode = 'append' | 'atomic-rename';
/**
 * Options for append row group operations
 */
export interface AppendRowGroupOptions {
    /** Target size for row groups in bytes (default: 1MB) */
    targetRowGroupSize?: number;
    /** Compression codec to use (default: SNAPPY) */
    compression?: CompressionCodec;
    /** Bloom filter configuration */
    bloomFilter?: BloomFilterConfig;
    /** Columns to sort data by within the row group */
    sortBy?: string[];
    /** Write mode: 'append' (default) or 'atomic-rename' for safer concurrent writes */
    writeMode?: WriteMode;
}
/**
 * Result of an append operation
 */
export interface AppendResult {
    /** Total number of row groups after append */
    numRowGroups: number;
    /** Total number of rows after append */
    numRows: bigint;
    /** Bytes written for the new row group(s) */
    bytesWritten: bigint;
    /** New total file size */
    newFileSize: bigint;
    /** Metadata for the appended row groups */
    appendedRowGroups: RowGroupMetadata[];
}
/**
 * Creates an AsyncBuffer from a StorageBackend for efficient byte-range reads.
 *
 * @param storage - Storage backend to read from
 * @param path - Path to the file
 * @returns AsyncBuffer interface for the file
 * @throws {AppendRowGroupError} If file is not found
 *
 * @example
 * ```typescript
 * const buffer = await createAsyncBuffer(storage, 'data.parquet')
 * const footer = await buffer.slice(buffer.byteLength - 8)
 * ```
 */
export declare function createAsyncBuffer(storage: StorageBackend, path: string): Promise<AsyncBuffer>;
/**
 * Reads and parses the footer metadata from a Parquet file.
 *
 * @param storage - Storage backend to read from
 * @param path - Path to the Parquet file
 * @returns Parsed footer metadata including schema, row groups, and custom metadata
 * @throws {AppendRowGroupError} If file not found or invalid Parquet format
 *
 * @example
 * ```typescript
 * const footer = await readParquetFooter(storage, 'events.parquet')
 * console.log(`File has ${footer.numRowGroups} row groups with ${footer.numRows} total rows`)
 * ```
 */
export declare function readParquetFooter(storage: StorageBackend, path: string): Promise<ParquetFooter>;
/**
 * Reads all row groups from a Parquet file and returns them as separate arrays.
 *
 * @param storage - Storage backend to read from
 * @param path - Path to the Parquet file
 * @returns Array of row groups, each containing an array of messages
 * @throws {AppendRowGroupError} If file not found
 *
 * @example
 * ```typescript
 * const rowGroups = await readAllRowGroups<MyEvent>(storage, 'events.parquet')
 * for (const group of rowGroups) {
 *   console.log(`Row group has ${group.length} messages`)
 * }
 * ```
 */
export declare function readAllRowGroups<T = unknown>(storage: StorageBackend, path: string): Promise<KafkaLakeMessage<T>[][]>;
/**
 * Validates the structure of a Parquet file.
 *
 * Checks:
 * - File exists and meets minimum size requirements
 * - Header and footer magic bytes are present
 * - Footer length is valid
 * - Metadata can be parsed
 *
 * @param storage - Storage backend to read from
 * @param path - Path to the Parquet file
 * @returns Validation result with list of any errors found
 *
 * @example
 * ```typescript
 * const result = await validateParquetFile(storage, 'events.parquet')
 * if (!result.valid) {
 *   console.error('Validation errors:', result.errors)
 * }
 * ```
 */
export declare function validateParquetFile(storage: StorageBackend, path: string): Promise<{
    valid: boolean;
    errors: string[];
}>;
/**
 * Gets a bloom filter interface for a specific column in a row group.
 *
 * Note: This is a simplified implementation that uses min/max statistics
 * for range checking, as hyparquet-writer doesn't support full bloom filters.
 *
 * @param storage - Storage backend to read from
 * @param path - Path to the Parquet file
 * @param column - Column name to get bloom filter for
 * @param rowGroupIndex - Index of the row group
 * @returns Bloom filter interface or null if not available
 *
 * @example
 * ```typescript
 * const filter = await getBloomFilter(storage, 'events.parquet', '_offset', 0)
 * if (filter?.contains(42n)) {
 *   // Value might be in this row group
 * }
 * ```
 */
export declare function getBloomFilter(storage: StorageBackend, path: string, column: string, rowGroupIndex: number): Promise<{
    contains(value: unknown): boolean;
} | null>;
/**
 * Creates a new Parquet file with an initial row group.
 *
 * @param storage - Storage backend to write to
 * @param path - Path for the new file
 * @param messages - Messages to write as the first row group
 * @param options - Write options (compression, etc.)
 * @returns Result containing file statistics
 * @throws {AppendRowGroupError} If messages array is empty
 *
 * @example
 * ```typescript
 * const result = await createParquetFile(storage, 'events.parquet', messages, {
 *   compression: 'ZSTD'
 * })
 * console.log(`Created file with ${result.numRows} rows`)
 * ```
 */
export declare function createParquetFile<T = unknown>(storage: StorageBackend, path: string, messages: KafkaLakeMessage<T>[], options?: AppendRowGroupOptions): Promise<AppendResult>;
/**
 * Appends messages as a new row group to an existing Parquet file.
 *
 * If the file doesn't exist, creates a new file.
 * Uses locking to ensure safe concurrent access.
 *
 * @param storage - Storage backend to use
 * @param path - Path to the Parquet file
 * @param messages - Messages to append
 * @param options - Append options (compression, write mode, etc.)
 * @returns Result containing updated file statistics
 * @throws {AppendRowGroupError} If messages array is empty or lock timeout
 *
 * @example
 * ```typescript
 * const result = await appendRowGroup(storage, 'events.parquet', newMessages, {
 *   compression: 'SNAPPY',
 *   writeMode: 'atomic-rename'
 * })
 * console.log(`File now has ${result.numRowGroups} row groups`)
 * ```
 */
export declare function appendRowGroup<T = unknown>(storage: StorageBackend, path: string, messages: KafkaLakeMessage<T>[], options?: AppendRowGroupOptions): Promise<AppendResult>;
/**
 * Acquires a lock for append operations on a specific file.
 *
 * Uses an in-memory lock registry with expiration to prevent deadlocks.
 * For distributed scenarios, consider using storage-level locking.
 *
 * @param storage - Storage backend (unused in current implementation, reserved for future)
 * @param path - Path to lock
 * @param options - Lock options (timeout, retries)
 * @returns Lock handle with release function
 * @throws {AppendRowGroupError} If lock cannot be acquired within timeout
 *
 * @example
 * ```typescript
 * const lock = await acquireAppendLock(storage, 'events.parquet', { timeout: 5000 })
 * try {
 *   // Perform operations
 * } finally {
 *   await lock.release()
 * }
 * ```
 */
export declare function acquireAppendLock(_storage: StorageBackend, path: string, options?: {
    timeout?: number;
    retries?: number;
}): Promise<{
    release(): Promise<void>;
    token: string;
}>;
//# sourceMappingURL=append-row-groups.d.ts.map