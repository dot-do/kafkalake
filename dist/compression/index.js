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
// =============================================================================
// Built-in Codecs
// =============================================================================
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
export const noneCodec = {
    name: 'none',
    async compress(data) {
        return data;
    },
    async decompress(data) {
        return data;
    },
};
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
export const snappyCodec = {
    name: 'snappy',
    async compress(_data) {
        throw new Error('Snappy codec is a stub. Install a snappy library (e.g., snappyjs) and provide a real CompressionCodec implementation.');
    },
    async decompress(_data) {
        throw new Error('Snappy codec is a stub. Install a snappy library (e.g., snappyjs) and provide a real CompressionCodec implementation.');
    },
};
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
export const gzipCodec = {
    name: 'gzip',
    async compress(_data) {
        throw new Error('Gzip codec is a stub. Install a gzip library (e.g., pako) and provide a real CompressionCodec implementation.');
    },
    async decompress(_data) {
        throw new Error('Gzip codec is a stub. Install a gzip library (e.g., pako) and provide a real CompressionCodec implementation.');
    },
};
/**
 * Resolve compression configuration to a codec.
 *
 * Returns the configured codec, or `noneCodec` if no compression is configured.
 *
 * @param config - Optional compression configuration
 * @returns The resolved compression codec
 */
export function resolveCompression(config) {
    return config?.codec ?? noneCodec;
}
//# sourceMappingURL=index.js.map