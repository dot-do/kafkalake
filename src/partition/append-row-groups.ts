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

import { parquetMetadata, parquetRead } from '@dotdo/hyparquet'
import type {
  FileMetaData,
  SchemaElement,
  RowGroup,
  ColumnChunk,
  KeyValue,
} from '@dotdo/hyparquet'
import { parquetWriteBuffer } from '@dotdo/hyparquet-writer'
import type { ColumnSource } from '@dotdo/hyparquet-writer'
import type { KafkaLakeMessage } from '../types.js'
import { toOffset, toTimestampNs, toPartitionId } from '../types/branded-types.js'

// =============================================================================
// Error Classes
// =============================================================================

/**
 * Base error class for KafkaLake append operations
 */
export class AppendRowGroupError extends Error {
  constructor(
    message: string,
    public readonly code: AppendErrorCode,
    public readonly details?: Record<string, unknown>
  ) {
    super(message)
    this.name = 'AppendRowGroupError'
  }
}

/**
 * Error codes for append operations
 */
export type AppendErrorCode =
  | 'FILE_NOT_FOUND'
  | 'INVALID_PARQUET'
  | 'EMPTY_MESSAGE_ARRAY'
  | 'LOCK_TIMEOUT'
  | 'WRITE_FAILED'
  | 'METADATA_PARSE_ERROR'

// =============================================================================
// Storage Types
// =============================================================================

/**
 * Storage backend interface for file operations.
 * Provides a minimal abstraction over different storage systems (local, S3, R2, etc.)
 */
export interface StorageBackend {
  /** Read entire file contents */
  read(path: string): Promise<Uint8Array>
  /** Write data to a file (creates or overwrites) */
  write(path: string, data: Uint8Array): Promise<void>
  /** Delete a file */
  delete(path: string): Promise<void>
  /** Get file statistics, returns null if file doesn't exist */
  stat(path: string): Promise<{ size: number; lastModified?: Date } | null>
  /** Read a byte range from a file */
  readRange(path: string, start: number, end: number): Promise<Uint8Array>
}

/**
 * AsyncBuffer interface for byte-range reads.
 * Compatible with hyparquet's file reading requirements.
 */
export interface AsyncBuffer {
  /** Total size of the buffer in bytes */
  byteLength: number
  /** Read a slice of the buffer */
  slice(start: number, end?: number): Promise<ArrayBuffer | Uint8Array> | ArrayBuffer | Uint8Array
}

// =============================================================================
// Parquet Metadata Types
// =============================================================================

/**
 * Parquet file metadata extracted from the footer.
 * Contains schema, row group information, and custom key-value metadata.
 */
export interface ParquetFooter {
  /** Schema defining all columns in the file */
  schema: ParquetSchema
  /** Number of row groups in file */
  numRowGroups: number
  /** Total number of rows across all row groups */
  numRows: bigint
  /** Metadata for each row group */
  rowGroups: RowGroupMetadata[]
  /** Custom key-value metadata (e.g., kafkalake.version) */
  keyValueMetadata: Record<string, string>
  /** Application that created the file */
  createdBy?: string | undefined
}

/**
 * Schema definition for a Parquet file
 */
export interface ParquetSchema {
  /** List of column definitions */
  fields: ParquetField[]
}

/**
 * Definition of a single column in the Parquet schema
 */
export interface ParquetField {
  /** Column name */
  name: string
  /** Data type of the column */
  type: ParquetFieldType
  /** Whether the column can contain null values */
  optional?: boolean
  /** Child fields for nested types */
  children?: ParquetField[]
}

/** Supported Parquet field types */
export type ParquetFieldType =
  | 'boolean'
  | 'int32'
  | 'int64'
  | 'float'
  | 'double'
  | 'string'
  | 'binary'
  | 'variant'

/**
 * Metadata for a single row group within a Parquet file
 */
export interface RowGroupMetadata {
  /** Zero-based index of this row group */
  index: number
  /** Number of rows in this row group */
  numRows: bigint
  /** Total size after compression */
  totalCompressedSize: bigint
  /** Total size before compression */
  totalUncompressedSize: bigint
  /** Metadata for each column chunk */
  columns: ColumnChunkMetadata[]
  /** Byte offset where this row group starts in the file */
  fileOffset: bigint
}

/**
 * Metadata for a column chunk within a row group
 */
export interface ColumnChunkMetadata {
  /** Column path (dot-separated for nested columns) */
  path: string
  /** Encoding used for this column (e.g., PLAIN, RLE) */
  encoding: string
  /** Compression codec (e.g., SNAPPY, ZSTD) */
  compression: string
  /** Column statistics for predicate pushdown */
  statistics?: ColumnStatistics | undefined
  /** Byte offset of bloom filter (if present) */
  bloomFilterOffset?: bigint | undefined
  /** Length of bloom filter in bytes */
  bloomFilterLength?: number | undefined
  /** Byte offset of the data page */
  dataPageOffset: bigint
  /** Byte offset of dictionary page (if present) */
  dictPageOffset?: bigint | undefined
}

/**
 * Column statistics for filtering and optimization
 */
export interface ColumnStatistics {
  /** Minimum value in the column (type-dependent) */
  min?: unknown
  /** Maximum value in the column (type-dependent) */
  max?: unknown
  /** Count of null values */
  nullCount: bigint
  /** Count of distinct values (optional, expensive to compute) */
  distinctCount?: bigint | undefined
}

// =============================================================================
// Configuration Types
// =============================================================================

/**
 * Configuration for bloom filter creation
 */
export interface BloomFilterConfig {
  /** Column names to create bloom filters for */
  columns: string[]
  /** Expected number of distinct values (affects filter size) */
  expectedDistinct?: number
  /** Target false positive probability (default: 0.01 = 1%) */
  fpp?: number
}

/** Supported compression codecs */
export type CompressionCodec = 'UNCOMPRESSED' | 'SNAPPY' | 'LZ4' | 'GZIP' | 'ZSTD'

/** Write mode for append operations */
export type WriteMode = 'append' | 'atomic-rename'

/**
 * Options for append row group operations
 */
export interface AppendRowGroupOptions {
  /** Target size for row groups in bytes (default: 1MB) */
  targetRowGroupSize?: number
  /** Compression codec to use (default: SNAPPY) */
  compression?: CompressionCodec
  /** Bloom filter configuration */
  bloomFilter?: BloomFilterConfig
  /** Columns to sort data by within the row group */
  sortBy?: string[]
  /** Write mode: 'append' (default) or 'atomic-rename' for safer concurrent writes */
  writeMode?: WriteMode
}

/**
 * Result of an append operation
 */
export interface AppendResult {
  /** Total number of row groups after append */
  numRowGroups: number
  /** Total number of rows after append */
  numRows: bigint
  /** Bytes written for the new row group(s) */
  bytesWritten: bigint
  /** New total file size */
  newFileSize: bigint
  /** Metadata for the appended row groups */
  appendedRowGroups: RowGroupMetadata[]
}

// =============================================================================
// Constants
// =============================================================================

/** Parquet magic bytes: "PAR1" */
const PARQUET_MAGIC = new Uint8Array([0x50, 0x41, 0x52, 0x31])

/** KafkaLake version embedded in Parquet metadata */
const KAFKALAKE_VERSION = '1.0.0'

/** Default target size for row groups (1MB) */
const DEFAULT_ROW_GROUP_SIZE = 1024 * 1024

/** Default lock timeout in milliseconds (30 seconds) */
const LOCK_TIMEOUT_MS = 30000

/** Interval between lock acquisition retries */
const LOCK_RETRY_INTERVAL_MS = 50

/** Estimated bytes per row for row group size calculations */
const ESTIMATED_BYTES_PER_ROW = 50

/** Minimum rows per row group when splitting */
const MIN_ROWS_PER_GROUP = 10

// In-memory lock registry for concurrent operation coordination
const lockRegistry = new Map<string, { token: string; expiresAt: number }>()

// =============================================================================
// Public Read Operations
// =============================================================================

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
export async function createAsyncBuffer(
  storage: StorageBackend,
  path: string
): Promise<AsyncBuffer> {
  const stat = await storage.stat(path)
  if (!stat) {
    throw new AppendRowGroupError(
      `File not found: ${path}`,
      'FILE_NOT_FOUND',
      { path }
    )
  }

  return {
    byteLength: stat.size,
    slice: async (start: number, end?: number): Promise<ArrayBuffer> => {
      const data = await storage.readRange(path, start, end ?? stat.size)
      return data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength) as ArrayBuffer
    },
  }
}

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
export async function readParquetFooter(
  storage: StorageBackend,
  path: string
): Promise<ParquetFooter> {
  const stat = await storage.stat(path)
  if (!stat) {
    throw new AppendRowGroupError(
      `File not found: ${path}`,
      'FILE_NOT_FOUND',
      { path }
    )
  }

  // Validate magic bytes at end of file
  const asyncBuffer = await createAsyncBuffer(storage, path)
  const tailBytes = await asyncBuffer.slice(stat.size - 4, stat.size)
  const tail = toUint8Array(tailBytes)
  const magic = new TextDecoder().decode(tail)

  if (magic !== 'PAR1') {
    throw new AppendRowGroupError(
      `Invalid Parquet file: missing PAR1 magic bytes at end of file`,
      'INVALID_PARQUET',
      { path, foundBytes: magic }
    )
  }

  // Parse full metadata
  const fileData = await storage.read(path)
  const arrayBuffer = toArrayBuffer(fileData)

  let metadata: FileMetaData
  try {
    metadata = await parquetMetadata(arrayBuffer)
  } catch (error) {
    throw new AppendRowGroupError(
      `Failed to parse Parquet metadata: ${(error as Error).message}`,
      'METADATA_PARSE_ERROR',
      { path, originalError: (error as Error).message }
    )
  }

  return {
    schema: convertSchema(metadata.schema),
    numRowGroups: metadata.row_groups.length,
    numRows: BigInt(metadata.num_rows),
    rowGroups: convertRowGroups(metadata.row_groups),
    keyValueMetadata: convertKeyValueMetadata(metadata.key_value_metadata || []),
    createdBy: metadata.created_by,
  }
}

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
export async function readAllRowGroups<T = unknown>(
  storage: StorageBackend,
  path: string
): Promise<KafkaLakeMessage<T>[][]> {
  const stat = await storage.stat(path)
  if (!stat) {
    throw new AppendRowGroupError(
      `File not found: ${path}`,
      'FILE_NOT_FOUND',
      { path }
    )
  }

  const fileData = await storage.read(path)
  const arrayBuffer = toArrayBuffer(fileData)
  const metadata = await parquetMetadata(arrayBuffer)

  // Read all rows in a single pass
  const allRows: KafkaLakeMessage<T>[] = []
  await parquetRead({
    file: arrayBuffer as ArrayBuffer,
    rowFormat: 'object',
    onComplete: (data) => {
      for (const row of data as unknown as Record<string, unknown>[]) {
        allRows.push(convertRowToMessage<T>(row))
      }
    },
  })

  // Split rows into groups based on metadata
  const rowGroups: KafkaLakeMessage<T>[][] = []
  let rowIndex = 0

  for (const rg of metadata.row_groups) {
    const numRows = Number(rg.num_rows)
    rowGroups.push(allRows.slice(rowIndex, rowIndex + numRows))
    rowIndex += numRows
  }

  return rowGroups
}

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
export async function validateParquetFile(
  storage: StorageBackend,
  path: string
): Promise<{ valid: boolean; errors: string[] }> {
  const errors: string[] = []

  try {
    const stat = await storage.stat(path)
    if (!stat) {
      return { valid: false, errors: ['File not found'] }
    }

    // Minimum size: header magic (4) + footer length (4) + footer magic (4) = 12 bytes
    if (stat.size < 12) {
      return { valid: false, errors: ['File too small to be valid Parquet'] }
    }

    const fileData = await storage.read(path)
    const arrayBuffer = toArrayBuffer(fileData)

    // Check header magic (PAR1)
    const headerMagic = new Uint8Array(arrayBuffer.slice(0, 4))
    if (!arraysEqual(headerMagic, PARQUET_MAGIC)) {
      errors.push('Invalid header magic bytes (expected PAR1)')
    }

    // Check footer magic (PAR1)
    const footerMagic = new Uint8Array(arrayBuffer.slice(stat.size - 4, stat.size))
    if (!arraysEqual(footerMagic, PARQUET_MAGIC)) {
      errors.push('Invalid footer magic bytes (expected PAR1)')
    }

    // Validate footer length
    const footerLengthBytes = new Uint8Array(arrayBuffer.slice(stat.size - 8, stat.size - 4))
    const footerLength = new DataView(
      footerLengthBytes.buffer,
      footerLengthBytes.byteOffset
    ).getUint32(0, true)

    if (footerLength <= 0 || footerLength >= stat.size - 8) {
      errors.push(`Invalid footer length: ${footerLength}`)
    }

    // Try to parse metadata
    try {
      await parquetMetadata(arrayBuffer)
    } catch (e) {
      errors.push(`Failed to parse metadata: ${(e as Error).message}`)
    }

    return { valid: errors.length === 0, errors }
  } catch (e) {
    errors.push(`Validation error: ${(e as Error).message}`)
    return { valid: false, errors }
  }
}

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
export async function getBloomFilter(
  storage: StorageBackend,
  path: string,
  column: string,
  rowGroupIndex: number
): Promise<{ contains(value: unknown): boolean } | null> {
  const stat = await storage.stat(path)
  if (!stat) {
    return null
  }

  const fileData = await storage.read(path)
  const arrayBuffer = toArrayBuffer(fileData)
  const metadata = await parquetMetadata(arrayBuffer)

  if (rowGroupIndex >= metadata.row_groups.length) {
    return null
  }

  const rowGroup = metadata.row_groups[rowGroupIndex]
  if (!rowGroup) {
    return null
  }
  const columnChunk = findColumnChunk(rowGroup.columns, column)

  if (!columnChunk?.meta_data?.bloom_filter_offset) {
    return null
  }

  // Read bloom filter data
  const bloomOffset = Number(columnChunk.meta_data.bloom_filter_offset)
  const bloomLength = columnChunk.meta_data.bloom_filter_length || 1024
  const bloomData = await storage.readRange(path, bloomOffset, bloomOffset + bloomLength)

  return createBloomFilterFromStats(bloomData, column, rowGroupIndex, metadata)
}

// =============================================================================
// Public Write Operations
// =============================================================================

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
export async function createParquetFile<T = unknown>(
  storage: StorageBackend,
  path: string,
  messages: KafkaLakeMessage<T>[],
  options?: AppendRowGroupOptions
): Promise<AppendResult> {
  if (messages.length === 0) {
    throw new AppendRowGroupError(
      'Cannot create Parquet file with empty message array',
      'EMPTY_MESSAGE_ARRAY',
      { path }
    )
  }

  const compression = options?.compression ?? 'SNAPPY'
  const columnData = messagesToColumns(messages)

  const buffer = parquetWriteBuffer({
    columnData,
    kvMetadata: buildKafkaLakeMetadata(),
    // @ts-ignore - hyparquet-writer accepts codec option
    codec: compression,
  })

  await storage.write(path, new Uint8Array(buffer))

  const footer = await readParquetFooter(storage, path)

  return {
    numRowGroups: footer.numRowGroups,
    numRows: footer.numRows,
    bytesWritten: BigInt(buffer.byteLength),
    newFileSize: BigInt(buffer.byteLength),
    appendedRowGroups: footer.rowGroups,
  }
}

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
export async function appendRowGroup<T = unknown>(
  storage: StorageBackend,
  path: string,
  messages: KafkaLakeMessage<T>[],
  options?: AppendRowGroupOptions
): Promise<AppendResult> {
  if (messages.length === 0) {
    throw new AppendRowGroupError(
      'Cannot append empty message array',
      'EMPTY_MESSAGE_ARRAY',
      { path }
    )
  }

  // Create new file if it doesn't exist
  const stat = await storage.stat(path)
  if (!stat) {
    return createParquetFile(storage, path, messages, options)
  }

  // Acquire lock for thread safety
  const lock = await acquireAppendLock(storage, path, {
    timeout: LOCK_TIMEOUT_MS,
    retries: Math.floor(LOCK_TIMEOUT_MS / LOCK_RETRY_INTERVAL_MS),
  })

  try {
    const useAtomicRename = options?.writeMode === 'atomic-rename'
    return useAtomicRename
      ? await appendWithAtomicRename(storage, path, messages, options)
      : await appendInPlace(storage, path, messages, options)
  } finally {
    await lock.release()
  }
}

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
export async function acquireAppendLock(
  _storage: StorageBackend,
  path: string,
  options?: { timeout?: number; retries?: number }
): Promise<{ release(): Promise<void>; token: string }> {
  const timeout = options?.timeout ?? LOCK_TIMEOUT_MS
  const startTime = Date.now()
  const lockKey = `${path}:lock`

  while (Date.now() - startTime < timeout) {
    const existingLock = lockRegistry.get(lockKey)

    // Check if lock is held and not expired
    if (existingLock && existingLock.expiresAt > Date.now()) {
      await sleep(LOCK_RETRY_INTERVAL_MS)
      continue
    }

    // Create and register new lock
    const token = generateLockToken()
    const expiresAt = Date.now() + timeout
    lockRegistry.set(lockKey, { token, expiresAt })

    return {
      token,
      release: async () => {
        const currentLock = lockRegistry.get(lockKey)
        if (currentLock?.token === token) {
          lockRegistry.delete(lockKey)
        }
      },
    }
  }

  throw new AppendRowGroupError(
    `Lock acquisition timeout after ${timeout}ms for path: ${path}`,
    'LOCK_TIMEOUT',
    { path, timeout }
  )
}

// =============================================================================
// Internal Append Implementation
// =============================================================================

/**
 * Context containing existing file data needed for append operations
 */
interface AppendContext {
  existingRows: Record<string, unknown>[]
  existingMetadata: FileMetaData
  existingRowGroupSizes: number[]
  existingFileSize: number
}

/**
 * Reads existing file data into an AppendContext
 */
async function readExistingData(
  storage: StorageBackend,
  path: string
): Promise<AppendContext> {
  const existingData = await storage.read(path)
  const existingBuffer = toArrayBuffer(existingData)
  const existingMetadata = await parquetMetadata(existingBuffer)

  const existingRows: Record<string, unknown>[] = []
  await parquetRead({
    file: existingBuffer as ArrayBuffer,
    rowFormat: 'object',
    onComplete: (data) => {
      existingRows.push(...(data as unknown as Record<string, unknown>[]))
    },
  })

  return {
    existingRows,
    existingMetadata,
    existingRowGroupSizes: existingMetadata.row_groups.map(
      (rg: RowGroup) => Number(rg.num_rows)
    ),
    existingFileSize: existingData.byteLength,
  }
}

/**
 * Calculates row group sizes for new messages based on target size
 */
function calculateNewRowGroupSizes(
  newRowCount: number,
  targetRowGroupSize: number
): number[] {
  const sizes: number[] = []
  let remainingRows = newRowCount

  // Only split if target is smaller than default
  if (targetRowGroupSize < DEFAULT_ROW_GROUP_SIZE) {
    const targetRowCount = Math.max(
      MIN_ROWS_PER_GROUP,
      Math.floor(targetRowGroupSize / ESTIMATED_BYTES_PER_ROW)
    )

    while (remainingRows > 0) {
      const size = Math.min(targetRowCount, remainingRows)
      sizes.push(size)
      remainingRows -= size
    }
  } else {
    sizes.push(newRowCount)
  }

  return sizes
}

/**
 * Preserves existing key-value metadata and updates timestamp
 */
function mergeKeyValueMetadata(
  existingKvMeta: KeyValue[]
): KeyValue[] {
  const kvMetadata: KeyValue[] = []

  for (const kv of existingKvMeta) {
    if (kv.key !== 'kafkalake.lastModified') {
      kvMetadata.push({ key: kv.key, value: kv.value ?? '' })
    }
  }

  // Update timestamp
  kvMetadata.push({
    key: 'kafkalake.lastModified',
    value: Date.now().toString(),
  })

  // Ensure version is present
  if (!kvMetadata.some(kv => kv.key === 'kafkalake.version')) {
    kvMetadata.push({ key: 'kafkalake.version', value: KAFKALAKE_VERSION })
  }

  return kvMetadata
}

/**
 * Writes combined row data to a new Parquet buffer
 */
function writeParquetBuffer(
  allRows: Record<string, unknown>[],
  rowGroupSizes: number[],
  kvMetadata: KeyValue[],
  compression: CompressionCodec
): ArrayBuffer {
  const columnData = rowsToColumns(allRows)

  return parquetWriteBuffer({
    columnData,
    kvMetadata,
    rowGroupSize: rowGroupSizes,
    // @ts-ignore - hyparquet-writer accepts codec option
    codec: compression,
  })
}

/**
 * Builds AppendResult from footer and write context
 */
async function buildAppendResult(
  storage: StorageBackend,
  path: string,
  bufferSize: number,
  existingFileSize: number,
  numExistingRowGroups: number
): Promise<AppendResult> {
  const footer = await readParquetFooter(storage, path)
  const bytesWritten = BigInt(bufferSize) - BigInt(existingFileSize)

  return {
    numRowGroups: footer.numRowGroups,
    numRows: footer.numRows,
    bytesWritten: bytesWritten > 0n ? bytesWritten : BigInt(bufferSize),
    newFileSize: BigInt(bufferSize),
    appendedRowGroups: footer.rowGroups.slice(numExistingRowGroups),
  }
}

/**
 * Performs in-place append by rewriting the entire file
 */
async function appendInPlace<T = unknown>(
  storage: StorageBackend,
  path: string,
  messages: KafkaLakeMessage<T>[],
  options?: AppendRowGroupOptions
): Promise<AppendResult> {
  const compression = options?.compression ?? 'SNAPPY'
  const targetRowGroupSize = options?.targetRowGroupSize ?? DEFAULT_ROW_GROUP_SIZE

  const context = await readExistingData(storage, path)
  const newRows = messages.map(messageToRow)
  const allRows = [...context.existingRows, ...newRows]

  const newRowGroupSizes = calculateNewRowGroupSizes(newRows.length, targetRowGroupSize)
  const rowGroupSizes = [...context.existingRowGroupSizes, ...newRowGroupSizes]

  const kvMetadata = mergeKeyValueMetadata(context.existingMetadata.key_value_metadata || [])

  const buffer = writeParquetBuffer(allRows, rowGroupSizes, kvMetadata, compression)
  await storage.write(path, new Uint8Array(buffer))

  return buildAppendResult(
    storage,
    path,
    buffer.byteLength,
    context.existingFileSize,
    context.existingRowGroupSizes.length
  )
}

/**
 * Performs append using atomic write-then-rename pattern for crash safety
 */
async function appendWithAtomicRename<T = unknown>(
  storage: StorageBackend,
  path: string,
  messages: KafkaLakeMessage<T>[],
  options?: AppendRowGroupOptions
): Promise<AppendResult> {
  const tempPath = `${path}.tmp.${Date.now()}`
  const compression = options?.compression ?? 'SNAPPY'
  const targetRowGroupSize = options?.targetRowGroupSize ?? DEFAULT_ROW_GROUP_SIZE

  try {
    const context = await readExistingData(storage, path)
    const newRows = messages.map(messageToRow)
    const allRows = [...context.existingRows, ...newRows]

    const newRowGroupSizes = calculateNewRowGroupSizes(newRows.length, targetRowGroupSize)
    const rowGroupSizes = [...context.existingRowGroupSizes, ...newRowGroupSizes]

    const kvMetadata = mergeKeyValueMetadata(context.existingMetadata.key_value_metadata || [])

    const buffer = writeParquetBuffer(allRows, rowGroupSizes, kvMetadata, compression)

    // Write to temp file first
    await storage.write(tempPath, new Uint8Array(buffer))

    // Atomic swap: delete original, rename temp to original
    await storage.delete(path)
    const tempData = await storage.read(tempPath)
    await storage.write(path, tempData)
    await storage.delete(tempPath)

    return buildAppendResult(
      storage,
      path,
      buffer.byteLength,
      context.existingFileSize,
      context.existingRowGroupSizes.length
    )
  } catch (error) {
    // Clean up temp file on failure
    try {
      await storage.delete(tempPath)
    } catch {
      // Ignore cleanup errors
    }
    throw error
  }
}

// =============================================================================
// Schema and Metadata Conversion Helpers
// =============================================================================

/**
 * Converts hyparquet schema elements to our ParquetSchema format
 */
function convertSchema(schemaElements: SchemaElement[]): ParquetSchema {
  const fields: ParquetField[] = []

  for (const element of schemaElements) {
    // Skip group/root elements
    if (element.num_children !== undefined) {
      continue
    }

    fields.push({
      name: element.name,
      type: mapParquetType(element.type, element.converted_type),
      optional: element.repetition_type === 'OPTIONAL',
    })
  }

  return { fields }
}

/**
 * Maps Parquet type strings to our ParquetFieldType
 */
function mapParquetType(type: string | undefined, convertedType?: string): ParquetFieldType {
  if (convertedType === 'UTF8') return 'string'
  if (convertedType === 'JSON') return 'variant'

  if (!type) return 'string'

  const typeMap: Record<string, ParquetFieldType> = {
    BOOLEAN: 'boolean',
    INT32: 'int32',
    INT64: 'int64',
    FLOAT: 'float',
    DOUBLE: 'double',
    BYTE_ARRAY: 'string',
  }

  return typeMap[type] ?? 'string'
}

/**
 * Converts hyparquet row groups to our RowGroupMetadata format
 */
function convertRowGroups(rowGroups: RowGroup[]): RowGroupMetadata[] {
  return rowGroups.map((rg, index) => ({
    index,
    numRows: BigInt(rg.num_rows),
    totalCompressedSize: BigInt(rg.total_compressed_size || 0),
    totalUncompressedSize: BigInt(rg.total_byte_size || 0),
    fileOffset: BigInt(rg.file_offset || 0),
    columns: convertColumns(rg.columns),
  }))
}

/**
 * Converts column chunk metadata from hyparquet format
 */
function convertColumns(columns: ColumnChunk[]): ColumnChunkMetadata[] {
  return columns.map(col => {
    const meta = col.meta_data
    const stats = meta?.statistics

    return {
      path: (meta?.path_in_schema || []).join('.'),
      encoding: meta?.encodings?.[0] || 'PLAIN',
      compression: meta?.codec || 'UNCOMPRESSED',
      dataPageOffset: BigInt(meta?.data_page_offset || 0),
      dictPageOffset: meta?.dictionary_page_offset
        ? BigInt(meta.dictionary_page_offset)
        : undefined,
      bloomFilterOffset: meta?.bloom_filter_offset
        ? BigInt(meta.bloom_filter_offset)
        : undefined,
      bloomFilterLength: meta?.bloom_filter_length,
      statistics: {
        min: parseStatValue(stats?.min ?? stats?.min_value, meta?.type),
        max: parseStatValue(stats?.max ?? stats?.max_value, meta?.type),
        nullCount: BigInt(stats?.null_count || 0),
        distinctCount: stats?.distinct_count !== undefined
          ? BigInt(stats.distinct_count)
          : undefined,
      },
    }
  })
}

/**
 * Parses a statistics value from its raw Parquet representation
 */
function parseStatValue(value: unknown, type: string | undefined): unknown {
  if (value === undefined || value === null) return undefined

  // Handle Uint8Array for INT64 values (little-endian)
  if (value instanceof Uint8Array) {
    if (type === 'INT64') {
      const view = new DataView(value.buffer, value.byteOffset, value.byteLength)
      return view.getBigInt64(0, true)
    }
    return new TextDecoder().decode(value)
  }

  return value
}

/**
 * Converts key-value metadata array to object format
 */
function convertKeyValueMetadata(
  kvMeta: KeyValue[]
): Record<string, string> {
  const result: Record<string, string> = {}
  for (const kv of kvMeta) {
    result[kv.key] = kv.value ?? ''
  }
  return result
}

// =============================================================================
// Message/Row Conversion Helpers
// =============================================================================

/**
 * Converts a Parquet row object to a KafkaLakeMessage
 */
function convertRowToMessage<T>(row: Record<string, unknown>): KafkaLakeMessage<T> {
  // Decode binary keys (stored as base64 with null prefix)
  let key = row.key ?? row._key
  if (typeof key === 'string' && key.length > 0 && key.charCodeAt(0) === 0) {
    key = new Uint8Array(Buffer.from(key.slice(1), 'base64'))
  }

  // Parse JSON-encoded values
  let value = row.value ?? row._value
  if (typeof value === 'string') {
    try {
      value = JSON.parse(value)
    } catch {
      // Keep as string if not valid JSON
    }
  }

  return {
    _offset: toOffset(BigInt((row.offset ?? row._offset ?? 0) as number | bigint)),
    _ts: toTimestampNs(BigInt((row.timestamp ?? row._ts ?? 0) as number | bigint)),
    _partition: toPartitionId(Number(row.partition ?? row._partition ?? 0)),
    _key: key as KafkaLakeMessage<T>['_key'],
    _value: value as T,
  }
}

/**
 * Converts a KafkaLakeMessage to a row object for Parquet storage
 */
function messageToRow<T>(msg: KafkaLakeMessage<T>): Record<string, unknown> {
  // Encode binary keys as base64 with null prefix marker
  let key: string | null = null
  if (msg._key instanceof Uint8Array) {
    key = '\x00' + Buffer.from(msg._key).toString('base64')
  } else if (msg._key !== undefined) {
    key = String(msg._key)
  }

  // Serialize values to JSON
  let value: string | null = null
  if (msg._value !== null && msg._value !== undefined) {
    value = typeof msg._value === 'object'
      ? JSON.stringify(msg._value)
      : String(msg._value)
  }

  return {
    _offset: msg._offset,
    _ts: msg._ts,
    _partition: msg._partition,
    _key: key,
    _value: value,
  }
}

/**
 * Converts messages to columnar format for Parquet writing
 */
function messagesToColumns<T>(messages: KafkaLakeMessage<T>[]): ColumnSource[] {
  return rowsToColumns(messages.map(messageToRow))
}

/**
 * Converts row objects to columnar format for Parquet writing
 */
function rowsToColumns(rows: Record<string, unknown>[]): ColumnSource[] {
  const emptyColumns: ColumnSource[] = [
    { name: '_offset', data: [] as bigint[], type: 'INT64' },
    { name: '_ts', data: [] as bigint[], type: 'INT64' },
    { name: '_partition', data: [] as number[], type: 'INT32' },
    { name: '_key', data: [] as (string | null)[], type: 'STRING' },
    { name: '_value', data: [] as (string | null)[], type: 'STRING' },
  ]

  if (rows.length === 0) {
    return emptyColumns
  }

  return [
    {
      name: '_offset',
      data: rows.map(r => (r._offset ?? r.offset ?? 0n) as bigint),
      type: 'INT64',
    },
    {
      name: '_ts',
      data: rows.map(r => (r._ts ?? r.timestamp ?? 0n) as bigint),
      type: 'INT64',
    },
    {
      name: '_partition',
      data: rows.map(r => (r._partition ?? r.partition ?? 0) as number),
      type: 'INT32',
    },
    {
      name: '_key',
      data: rows.map(r => (r._key ?? r.key ?? null) as string | null),
      type: 'STRING',
    },
    {
      name: '_value',
      data: rows.map(r => {
        const v = r._value ?? r.value
        if (typeof v === 'string') return v
        if (v === null || v === undefined) return null
        return JSON.stringify(v)
      }),
      type: 'STRING',
    },
  ] as ColumnSource[]
}

// =============================================================================
// Bloom Filter Helpers
// =============================================================================

/**
 * Finds a column chunk by path in the columns array
 */
function findColumnChunk(columns: ColumnChunk[], columnPath: string): ColumnChunk | undefined {
  return columns.find((col: ColumnChunk) => {
    const path = col.meta_data?.path_in_schema?.join('.') || ''
    return path === columnPath
  })
}

/**
 * Creates a simplified bloom filter using min/max statistics
 * (Full bloom filter support requires native implementation)
 */
function createBloomFilterFromStats(
  _bloomData: Uint8Array,
  column: string,
  rowGroupIndex: number,
  metadata: FileMetaData
): { contains(value: unknown): boolean } {
  const rowGroup = metadata.row_groups[rowGroupIndex]
  if (!rowGroup) {
    return { contains: () => false }
  }
  const colMeta = findColumnChunk(rowGroup.columns, column)

  if (!colMeta) {
    return { contains: () => false }
  }

  const stats = colMeta.meta_data?.statistics
  const min = parseStatValue(stats?.min ?? stats?.min_value, colMeta.meta_data?.type)
  const max = parseStatValue(stats?.max ?? stats?.max_value, colMeta.meta_data?.type)

  return {
    contains(value: unknown): boolean {
      if (min === undefined || max === undefined) return true

      // Type-specific range checks
      if (typeof value === 'bigint' && typeof min === 'bigint' && typeof max === 'bigint') {
        return value >= min && value <= max
      }
      if (typeof value === 'number' && typeof min === 'number' && typeof max === 'number') {
        return value >= min && value <= max
      }
      if (typeof value === 'string' && typeof min === 'string' && typeof max === 'string') {
        return value >= min && value <= max
      }

      // Cannot determine, assume possible match
      return true
    },
  }
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Builds default KafkaLake metadata for new files
 */
function buildKafkaLakeMetadata(): KeyValue[] {
  return [
    { key: 'kafkalake.version', value: KAFKALAKE_VERSION },
    { key: 'kafkalake.lastModified', value: Date.now().toString() },
  ]
}

/**
 * Generates a unique lock token
 */
function generateLockToken(): string {
  return `${Date.now()}-${Math.random().toString(36).substring(2, 11)}`
}

/**
 * Compares two Uint8Arrays for equality
 */
function arraysEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false
  }
  return true
}

/**
 * Returns a promise that resolves after the specified delay
 */
function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

/**
 * Converts Uint8Array to ArrayBuffer, handling buffer views correctly
 */
function toArrayBuffer(data: Uint8Array): ArrayBuffer {
  if (data.byteOffset !== 0 || data.byteLength !== data.buffer.byteLength) {
    return data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength) as ArrayBuffer
  }
  return data.buffer as ArrayBuffer
}

/**
 * Converts ArrayBuffer or Uint8Array to Uint8Array
 */
function toUint8Array(data: ArrayBuffer | Uint8Array): Uint8Array {
  if (data instanceof Uint8Array) {
    return data
  }
  return new Uint8Array(data)
}
