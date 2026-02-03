/**
 * Unit tests for API versioning
 */

import { describe, it, expect } from 'vitest'
import {
  API_VERSION,
  VERSION_HEADER,
  MIN_SUPPORTED_VERSION,
  MAX_SUPPORTED_VERSION,
  isVersionSupported,
  getEffectiveVersion,
  createVersionedHeaders,
  extractVersionFromRequest,
} from '../../src/api/index.js'

describe('API Version Constants', () => {
  it('should have API_VERSION set to "1"', () => {
    expect(API_VERSION).toBe('1')
  })

  it('should have VERSION_HEADER set to "X-KafkaLake-Version"', () => {
    expect(VERSION_HEADER).toBe('X-KafkaLake-Version')
  })

  it('should have MIN_SUPPORTED_VERSION set to "1"', () => {
    expect(MIN_SUPPORTED_VERSION).toBe('1')
  })

  it('should have MAX_SUPPORTED_VERSION set to "1"', () => {
    expect(MAX_SUPPORTED_VERSION).toBe('1')
  })
})

describe('isVersionSupported', () => {
  it('should return true for missing version (backward compatibility)', () => {
    expect(isVersionSupported(undefined)).toBe(true)
    expect(isVersionSupported(null)).toBe(true)
    expect(isVersionSupported('')).toBe(true)
  })

  it('should return true for version "1"', () => {
    expect(isVersionSupported('1')).toBe(true)
  })

  it('should return false for version "0"', () => {
    expect(isVersionSupported('0')).toBe(false)
  })

  it('should return false for version "2" (not yet supported)', () => {
    expect(isVersionSupported('2')).toBe(false)
  })

  it('should return false for invalid version strings', () => {
    expect(isVersionSupported('abc')).toBe(false)
    expect(isVersionSupported('v1')).toBe(false)
    expect(isVersionSupported('1.0')).toBe(false)
  })
})

describe('getEffectiveVersion', () => {
  it('should return API_VERSION for missing version (backward compatibility)', () => {
    expect(getEffectiveVersion(undefined)).toBe(API_VERSION)
    expect(getEffectiveVersion(null)).toBe(API_VERSION)
    expect(getEffectiveVersion('')).toBe(API_VERSION)
  })

  it('should return the version for valid supported versions', () => {
    expect(getEffectiveVersion('1')).toBe('1')
  })

  it('should clamp to MIN_SUPPORTED_VERSION for versions below minimum', () => {
    expect(getEffectiveVersion('0')).toBe(MIN_SUPPORTED_VERSION)
    expect(getEffectiveVersion('-1')).toBe(MIN_SUPPORTED_VERSION)
  })

  it('should clamp to MAX_SUPPORTED_VERSION for versions above maximum', () => {
    expect(getEffectiveVersion('2')).toBe(MAX_SUPPORTED_VERSION)
    expect(getEffectiveVersion('10')).toBe(MAX_SUPPORTED_VERSION)
  })

  it('should return API_VERSION for invalid version strings', () => {
    expect(getEffectiveVersion('abc')).toBe(API_VERSION)
    expect(getEffectiveVersion('v1')).toBe(API_VERSION)
  })
})

describe('createVersionedHeaders', () => {
  it('should include VERSION_HEADER with API_VERSION', () => {
    const headers = createVersionedHeaders()
    expect(headers[VERSION_HEADER]).toBe(API_VERSION)
  })

  it('should merge with additional headers', () => {
    const headers = createVersionedHeaders({
      'Content-Type': 'application/json',
      'Authorization': 'Bearer token',
    })

    expect(headers[VERSION_HEADER]).toBe(API_VERSION)
    expect(headers['Content-Type']).toBe('application/json')
    expect(headers['Authorization']).toBe('Bearer token')
  })

  it('should allow additional headers to override version header', () => {
    const headers = createVersionedHeaders({
      [VERSION_HEADER]: '2',
    })

    // Additional headers take precedence
    expect(headers[VERSION_HEADER]).toBe('2')
  })
})

describe('extractVersionFromRequest', () => {
  it('should extract version from request headers', () => {
    const request = new Request('http://test.com', {
      headers: {
        [VERSION_HEADER]: '1',
      },
    })

    expect(extractVersionFromRequest(request)).toBe('1')
  })

  it('should return undefined for missing version header', () => {
    const request = new Request('http://test.com')

    expect(extractVersionFromRequest(request)).toBeUndefined()
  })

  it('should return the exact value from the header', () => {
    const request = new Request('http://test.com', {
      headers: {
        [VERSION_HEADER]: '2',
      },
    })

    expect(extractVersionFromRequest(request)).toBe('2')
  })
})
