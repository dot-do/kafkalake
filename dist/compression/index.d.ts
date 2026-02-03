/**
 * Pluggable compression codec interface and built-in implementations for KafkaLake.
 *
 * Compression in KafkaLake is applied at the Parquet level. This module provides
 * a configurable codec interface so users can control which compression algorithm
 * is used when writing Parquet files, and supply custom codecs if needed.
 *
 * Built-in codecs:
 * - `noneCodec` - No compression (passthrough)
 * - `snappyCodec` - Snappy compression (stub, requires snappy library)
 * - `gzipCodec` - Gzip compression (stub, requires pako or similar)
 *
 * @module compression
 */
/**
 * Compression codec interface.
 *
 * Implementations must provide synchronous or asynchronous compress/decompress
 * methods along with a codec name that maps to Parquet compression types.
 *
 * @example Custom LZ4 codec
 * ```typescript
 * import lz4 from 'lz4js'
 *
 * const lz4Codec: CompressionCodec = {
 *   name: 'lz4',
 *   async compress(data: Uint8Array): Promise<Uint8Array> {
 *     return lz4.compress(data)
 *   },
 *   async decompress(data: Uint8Array): Promise<Uint8Array> {
 *     return lz4.decompress(data)
 *   },
 * }
 * ```
 */
export interface CompressionCodec {
    /** Codec name, matching Parquet compression type (e.g., 'none', 'snappy', 'gzip', 'lz4', 'zstd') */
    readonly name: string;
    /** Compress raw data */
    compress(data: Uint8Array): Promise<Uint8Array>;
    /** Decompress compressed data back to original */
    decompress(data: Uint8Array): Promise<Uint8Array>;
}
/**
 * Configuration for compression in KafkaLake.
 *
 * Controls which compression codec is used when writing Parquet files.
 * When not specified, KafkaLake uses no compression (passthrough).
 *
 * @example Use gzip compression
 * ```typescript
 * import { createClient, gzipCodec } from '@dotdo/kafkalake'
 *
 * const client = createClient({
 *   compression: {
 *     codec: gzipCodec,
 *   }
 * })
 * ```
 *
 * @example Use a custom codec
 * ```typescript
 * const client = createClient({
 *   compression: {
 *     codec: myZstdCodec,
 *   }
 * })
 * ```
 */
export interface CompressionConfig {
    /** Compression codec to use for Parquet writes (default: noneCodec) */
    codec: CompressionCodec;
}
/**
 * No-op compression codec (passthrough).
 *
 * Data is stored uncompressed. This is the default when no compression
 * is configured. Useful when storage size is not a concern and you want
 * maximum read/write throughput.
 *
 * @example
 * ```typescript
 * import { noneCodec } from '@dotdo/kafkalake'
 *
 * const client = createClient({
 *   compression: { codec: noneCodec }
 * })
 * ```
 */
export declare const noneCodec: CompressionCodec;
/**
 * Snappy compression codec (stub).
 *
 * Snappy provides fast compression/decompression with moderate compression
 * ratios. This is the most common codec for Kafka and Parquet workloads.
 *
 * This is a stub implementation that throws at runtime. To use Snappy
 * compression, install a Snappy library and provide a real implementation
 * via the `CompressionCodec` interface, or replace the compress/decompress
 * methods on this object.
 *
 * @example Replacing with a real implementation
 * ```typescript
 * import snappy from 'snappyjs'
 * import { snappyCodec } from '@dotdo/kafkalake'
 *
 * // Override with real implementation
 * const realSnappy: CompressionCodec = {
 *   ...snappyCodec,
 *   compress: async (data) => snappy.compress(data),
 *   decompress: async (data) => snappy.uncompress(data),
 * }
 *
 * const client = createClient({
 *   compression: { codec: realSnappy }
 * })
 * ```
 */
export declare const snappyCodec: CompressionCodec;
/**
 * Gzip compression codec (stub).
 *
 * Gzip provides high compression ratios at the cost of slower
 * compression/decompression speed. Best for archival workloads
 * or when storage cost is a primary concern.
 *
 * This is a stub implementation that throws at runtime. To use Gzip
 * compression, install a gzip library and provide a real implementation
 * via the `CompressionCodec` interface, or replace the compress/decompress
 * methods on this object.
 *
 * @example Replacing with a real implementation
 * ```typescript
 * import pako from 'pako'
 * import { gzipCodec } from '@dotdo/kafkalake'
 *
 * const realGzip: CompressionCodec = {
 *   ...gzipCodec,
 *   compress: async (data) => pako.gzip(data),
 *   decompress: async (data) => pako.ungzip(data),
 * }
 *
 * const client = createClient({
 *   compression: { codec: realGzip }
 * })
 * ```
 */
export declare const gzipCodec: CompressionCodec;
/**
 * Resolve compression configuration to a codec.
 *
 * Returns the configured codec, or `noneCodec` if no compression is configured.
 *
 * @param config - Optional compression configuration
 * @returns The resolved compression codec
 */
export declare function resolveCompression(config?: CompressionConfig): CompressionCodec;
//# sourceMappingURL=index.d.ts.map