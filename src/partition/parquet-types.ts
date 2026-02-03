/**
 * Type definitions for Parquet metadata handling
 *
 * Re-exports and extends types from hyparquet for use in KafkaLake.
 * These types provide proper typing for Parquet file metadata operations.
 *
 * @module partition/parquet-types
 */

// Re-export types from hyparquet for external use
export type {
  FileMetaData,
  SchemaElement,
  RowGroup,
  ColumnChunk,
  ColumnMetaData,
  KeyValue,
  Statistics,
  ParquetType,
  FieldRepetitionType,
  ConvertedType,
  Encoding,
  CompressionCodec as HyparquetCompressionCodec,
} from '@dotdo/hyparquet'

// Re-export types from hyparquet-writer
export type { ColumnSource, BasicType } from '@dotdo/hyparquet-writer'

/**
 * Type for column data used in Parquet writing.
 * Matches the ColumnSource interface from hyparquet-writer.
 */
export interface ParquetColumnData {
  /** Column name */
  name: string
  /** Column data array */
  data: (bigint | number | string | null | undefined)[]
  /** Column type (e.g., 'INT64', 'STRING') */
  type: string
}
