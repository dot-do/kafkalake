/**
 * Unit tests for compression codec interface and built-in implementations
 */

import { describe, it, expect } from 'vitest'
import {
  noneCodec,
  snappyCodec,
  gzipCodec,
  resolveCompression,
} from '../../src/compression/index.js'
import type { CompressionCodec, CompressionConfig } from '../../src/compression/index.js'

// =============================================================================
// noneCodec Tests
// =============================================================================

describe('noneCodec', () => {
  it('should have name "none"', () => {
    expect(noneCodec.name).toBe('none')
  })

  it('should pass data through on compress', async () => {
    const data = new Uint8Array([1, 2, 3, 4, 5])
    const result = await noneCodec.compress(data)
    expect(result).toBe(data)
  })

  it('should pass data through on decompress', async () => {
    const data = new Uint8Array([10, 20, 30])
    const result = await noneCodec.decompress(data)
    expect(result).toBe(data)
  })

  it('should handle empty data', async () => {
    const empty = new Uint8Array(0)
    const compressed = await noneCodec.compress(empty)
    const decompressed = await noneCodec.decompress(compressed)
    expect(decompressed.length).toBe(0)
  })

  it('should roundtrip arbitrary data', async () => {
    const data = new Uint8Array([0, 127, 255, 128, 64, 32, 16, 8, 4, 2, 1])
    const compressed = await noneCodec.compress(data)
    const decompressed = await noneCodec.decompress(compressed)
    expect(decompressed).toEqual(data)
  })
})

// =============================================================================
// snappyCodec Tests (Stub)
// =============================================================================

describe('snappyCodec', () => {
  it('should have name "snappy"', () => {
    expect(snappyCodec.name).toBe('snappy')
  })

  it('should throw on compress (stub)', async () => {
    const data = new Uint8Array([1, 2, 3])
    await expect(snappyCodec.compress(data)).rejects.toThrow('Snappy codec is a stub')
  })

  it('should throw on decompress (stub)', async () => {
    const data = new Uint8Array([1, 2, 3])
    await expect(snappyCodec.decompress(data)).rejects.toThrow('Snappy codec is a stub')
  })
})

// =============================================================================
// gzipCodec Tests (Stub)
// =============================================================================

describe('gzipCodec', () => {
  it('should have name "gzip"', () => {
    expect(gzipCodec.name).toBe('gzip')
  })

  it('should throw on compress (stub)', async () => {
    const data = new Uint8Array([1, 2, 3])
    await expect(gzipCodec.compress(data)).rejects.toThrow('Gzip codec is a stub')
  })

  it('should throw on decompress (stub)', async () => {
    const data = new Uint8Array([1, 2, 3])
    await expect(gzipCodec.decompress(data)).rejects.toThrow('Gzip codec is a stub')
  })
})

// =============================================================================
// Custom CompressionCodec Tests
// =============================================================================

describe('custom CompressionCodec', () => {
  it('should support custom codec implementations', async () => {
    // Simple XOR-based "compression" for testing
    const xorCodec: CompressionCodec = {
      name: 'xor-test',
      async compress(data: Uint8Array): Promise<Uint8Array> {
        const result = new Uint8Array(data.length)
        for (let i = 0; i < data.length; i++) {
          result[i] = data[i]! ^ 0x42
        }
        return result
      },
      async decompress(data: Uint8Array): Promise<Uint8Array> {
        const result = new Uint8Array(data.length)
        for (let i = 0; i < data.length; i++) {
          result[i] = data[i]! ^ 0x42
        }
        return result
      },
    }

    expect(xorCodec.name).toBe('xor-test')

    const original = new Uint8Array([72, 101, 108, 108, 111]) // "Hello"
    const compressed = await xorCodec.compress(original)

    // Verify it actually transformed the data
    expect(compressed).not.toEqual(original)

    // Verify roundtrip
    const decompressed = await xorCodec.decompress(compressed)
    expect(decompressed).toEqual(original)
  })
})

// =============================================================================
// resolveCompression Tests
// =============================================================================

describe('resolveCompression', () => {
  it('should return noneCodec when no config provided', () => {
    const codec = resolveCompression()
    expect(codec).toBe(noneCodec)
    expect(codec.name).toBe('none')
  })

  it('should return noneCodec when config is undefined', () => {
    const codec = resolveCompression(undefined)
    expect(codec).toBe(noneCodec)
  })

  it('should return configured codec', () => {
    const config: CompressionConfig = { codec: snappyCodec }
    const codec = resolveCompression(config)
    expect(codec).toBe(snappyCodec)
    expect(codec.name).toBe('snappy')
  })

  it('should return gzip codec when configured', () => {
    const config: CompressionConfig = { codec: gzipCodec }
    const codec = resolveCompression(config)
    expect(codec).toBe(gzipCodec)
    expect(codec.name).toBe('gzip')
  })

  it('should return custom codec when configured', () => {
    const customCodec: CompressionCodec = {
      name: 'zstd',
      async compress(data) { return data },
      async decompress(data) { return data },
    }
    const config: CompressionConfig = { codec: customCodec }
    const codec = resolveCompression(config)
    expect(codec).toBe(customCodec)
    expect(codec.name).toBe('zstd')
  })
})

// =============================================================================
// KafkaLakeOptions Integration (Type-level)
// =============================================================================

describe('KafkaLakeOptions compression field', () => {
  it('should accept compression config in KafkaLakeOptions', () => {
    // Type-level test: ensure the compression field is accepted
    const options: import('../../src/types/config-types.js').KafkaLakeOptions = {
      compression: { codec: noneCodec },
    }
    expect(options.compression?.codec.name).toBe('none')
  })

  it('should allow omitting compression in KafkaLakeOptions', () => {
    const options: import('../../src/types/config-types.js').KafkaLakeOptions = {}
    expect(options.compression).toBeUndefined()
  })
})
