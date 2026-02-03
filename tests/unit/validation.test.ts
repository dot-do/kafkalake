/**
 * Unit tests for KafkaLake validation utilities
 */

import { describe, it, expect } from 'vitest'
import {
  validateTopicName,
  encodeTopicForUrl,
  buildR2Path,
  validateMessageSize,
  validateBatchSize,
  validateRequestSize,
  escapeSqlIdentifier,
  escapeSqlString,
  escapeJsonFieldName,
  ValidationError,
  DEFAULT_LIMITS,
} from '../../src/validation.js'

describe('validateTopicName', () => {
  describe('valid topic names', () => {
    it('should accept simple alphanumeric names', () => {
      expect(validateTopicName('events')).toBe('events')
      expect(validateTopicName('Events123')).toBe('Events123')
      expect(validateTopicName('my-topic')).toBe('my-topic')
      expect(validateTopicName('my_topic')).toBe('my_topic')
      expect(validateTopicName('my.topic')).toBe('my.topic')
    })

    it('should accept names with mixed valid characters', () => {
      expect(validateTopicName('user-events_v2.prod')).toBe('user-events_v2.prod')
      expect(validateTopicName('amplitude-events')).toBe('amplitude-events')
      expect(validateTopicName('segment_events')).toBe('segment_events')
    })

    it('should accept single character names', () => {
      expect(validateTopicName('a')).toBe('a')
      expect(validateTopicName('Z')).toBe('Z')
      expect(validateTopicName('9')).toBe('9')
    })
  })

  describe('invalid topic names', () => {
    it('should reject empty or non-string inputs', () => {
      expect(() => validateTopicName('')).toThrow(ValidationError)
      expect(() => validateTopicName(null as unknown as string)).toThrow(ValidationError)
      expect(() => validateTopicName(undefined as unknown as string)).toThrow(ValidationError)
      expect(() => validateTopicName(123 as unknown as string)).toThrow(ValidationError)
    })

    it('should reject path traversal attempts', () => {
      expect(() => validateTopicName('../admin')).toThrow(ValidationError)
      expect(() => validateTopicName('topic/../secret')).toThrow(ValidationError)
      expect(() => validateTopicName('events/..')).toThrow(ValidationError)
      expect(() => validateTopicName('..')).toThrow(ValidationError)
    })

    it('should reject double slashes', () => {
      expect(() => validateTopicName('topic//name')).toThrow(ValidationError)
      expect(() => validateTopicName('//topic')).toThrow(ValidationError)
    })

    it('should reject backslashes', () => {
      expect(() => validateTopicName('topic\\name')).toThrow(ValidationError)
      expect(() => validateTopicName('\\topic')).toThrow(ValidationError)
    })

    it('should reject names starting with non-alphanumeric', () => {
      expect(() => validateTopicName('-topic')).toThrow(ValidationError)
      expect(() => validateTopicName('_topic')).toThrow(ValidationError)
      expect(() => validateTopicName('.topic')).toThrow(ValidationError)
    })

    it('should reject names with invalid characters', () => {
      expect(() => validateTopicName('topic/name')).toThrow(ValidationError)
      expect(() => validateTopicName('topic name')).toThrow(ValidationError)
      expect(() => validateTopicName('topic@name')).toThrow(ValidationError)
      expect(() => validateTopicName('topic#name')).toThrow(ValidationError)
    })

    it('should reject names exceeding 255 characters', () => {
      const longName = 'a'.repeat(256)
      expect(() => validateTopicName(longName)).toThrow(ValidationError)
    })
  })
})

describe('encodeTopicForUrl', () => {
  it('should validate and encode topic names', () => {
    expect(encodeTopicForUrl('my-topic')).toBe('my-topic')
    expect(encodeTopicForUrl('my_topic')).toBe('my_topic')
    expect(encodeTopicForUrl('my.topic')).toBe('my.topic')
  })

  it('should throw for invalid topic names', () => {
    expect(() => encodeTopicForUrl('../admin')).toThrow(ValidationError)
    expect(() => encodeTopicForUrl('topic/path')).toThrow(ValidationError)
  })
})

describe('buildR2Path', () => {
  it('should build valid R2 paths', () => {
    expect(buildR2Path('events', 0)).toBe('events/_data/partition=0')
    expect(buildR2Path('events', 1)).toBe('events/_data/partition=1')
    expect(buildR2Path('my-topic', 5)).toBe('my-topic/_data/partition=5')
  })

  it('should include filename when provided', () => {
    expect(buildR2Path('events', 0, '0-100.parquet')).toBe('events/_data/partition=0/0-100.parquet')
  })

  it('should reject invalid topic names', () => {
    expect(() => buildR2Path('../admin', 0)).toThrow(ValidationError)
    expect(() => buildR2Path('topic/path', 0)).toThrow(ValidationError)
  })

  it('should reject invalid partition numbers', () => {
    expect(() => buildR2Path('events', -1)).toThrow(ValidationError)
    expect(() => buildR2Path('events', 1.5)).toThrow(ValidationError)
    expect(() => buildR2Path('events', NaN)).toThrow(ValidationError)
  })

  it('should reject filenames with path traversal', () => {
    expect(() => buildR2Path('events', 0, '../secret.parquet')).toThrow(ValidationError)
    expect(() => buildR2Path('events', 0, 'data/file.parquet')).toThrow(ValidationError)
    expect(() => buildR2Path('events', 0, 'data\\file.parquet')).toThrow(ValidationError)
  })
})

describe('validateMessageSize', () => {
  it('should accept messages within size limit', () => {
    expect(() => validateMessageSize('hello')).not.toThrow()
    expect(() => validateMessageSize(new Uint8Array(1000))).not.toThrow()
  })

  it('should reject messages exceeding size limit', () => {
    const largeMessage = 'a'.repeat(DEFAULT_LIMITS.MAX_MESSAGE_SIZE + 1)
    expect(() => validateMessageSize(largeMessage)).toThrow(ValidationError)
  })

  it('should respect custom size limits', () => {
    expect(() => validateMessageSize('hello', { maxMessageSize: 3 })).toThrow(ValidationError)
    expect(() => validateMessageSize('hi', { maxMessageSize: 3 })).not.toThrow()
  })
})

describe('validateBatchSize', () => {
  it('should accept batches within limits', () => {
    expect(() => validateBatchSize([{ value: 1 }, { value: 2 }])).not.toThrow()
  })

  it('should reject batches with too many messages', () => {
    const largeBatch = Array.from({ length: DEFAULT_LIMITS.MAX_BATCH_COUNT + 1 }, (_, i) => ({ value: i }))
    expect(() => validateBatchSize(largeBatch)).toThrow(ValidationError)
  })

  it('should respect custom count limits', () => {
    expect(() => validateBatchSize([1, 2, 3], { maxBatchCount: 2 })).toThrow(ValidationError)
    expect(() => validateBatchSize([1, 2], { maxBatchCount: 2 })).not.toThrow()
  })
})

describe('validateRequestSize', () => {
  it('should accept requests within size limit', () => {
    expect(() => validateRequestSize('1000')).not.toThrow()
    expect(() => validateRequestSize(1000)).not.toThrow()
  })

  it('should allow null/undefined (no Content-Length header)', () => {
    expect(() => validateRequestSize(null)).not.toThrow()
    expect(() => validateRequestSize(undefined)).not.toThrow()
  })

  it('should reject requests exceeding size limit', () => {
    const tooLarge = DEFAULT_LIMITS.MAX_REQUEST_SIZE + 1
    expect(() => validateRequestSize(tooLarge)).toThrow(ValidationError)
    expect(() => validateRequestSize(tooLarge.toString())).toThrow(ValidationError)
  })

  it('should reject invalid Content-Length values', () => {
    expect(() => validateRequestSize('not-a-number')).toThrow(ValidationError)
    expect(() => validateRequestSize('-100')).toThrow(ValidationError)
  })

  it('should respect custom size limits', () => {
    expect(() => validateRequestSize(1000, { maxRequestSize: 500 })).toThrow(ValidationError)
    expect(() => validateRequestSize(500, { maxRequestSize: 1000 })).not.toThrow()
  })
})

// =============================================================================
// SQL Escaping Functions
// =============================================================================

describe('escapeSqlIdentifier', () => {
  describe('valid identifiers', () => {
    it('should wrap simple identifiers in double quotes', () => {
      expect(escapeSqlIdentifier('my_table')).toBe('"my_table"')
      expect(escapeSqlIdentifier('users')).toBe('"users"')
      expect(escapeSqlIdentifier('events')).toBe('"events"')
    })

    it('should escape double quotes by doubling them', () => {
      expect(escapeSqlIdentifier('table"name')).toBe('"table""name"')
      expect(escapeSqlIdentifier('"quoted"')).toBe('"""quoted"""')
      expect(escapeSqlIdentifier('a"b"c')).toBe('"a""b""c"')
    })

    it('should handle identifiers with special characters', () => {
      expect(escapeSqlIdentifier('my-topic')).toBe('"my-topic"')
      expect(escapeSqlIdentifier('user input')).toBe('"user input"')
      expect(escapeSqlIdentifier("it's")).toBe('"it\'s"')
    })

    it('should handle single character identifiers', () => {
      expect(escapeSqlIdentifier('a')).toBe('"a"')
      expect(escapeSqlIdentifier('1')).toBe('"1"')
    })

    it('should handle identifiers with SQL keywords', () => {
      expect(escapeSqlIdentifier('SELECT')).toBe('"SELECT"')
      expect(escapeSqlIdentifier('FROM')).toBe('"FROM"')
      expect(escapeSqlIdentifier('table')).toBe('"table"')
    })
  })

  describe('invalid identifiers', () => {
    it('should throw for empty string', () => {
      expect(() => escapeSqlIdentifier('')).toThrow(ValidationError)
    })

    it('should throw for non-string inputs', () => {
      expect(() => escapeSqlIdentifier(null as unknown as string)).toThrow(ValidationError)
      expect(() => escapeSqlIdentifier(undefined as unknown as string)).toThrow(ValidationError)
      expect(() => escapeSqlIdentifier(123 as unknown as string)).toThrow(ValidationError)
    })
  })

  describe('SQL injection prevention', () => {
    it('should safely escape injection attempts', () => {
      // Attempt to break out of identifier quotes
      // Input: " OR 1=1 -- -> escapes embedded " to "" -> wrapped: """ OR 1=1 --"
      expect(escapeSqlIdentifier('" OR 1=1 --')).toBe('""" OR 1=1 --"')
      // Input: ";DROP... -> escapes embedded " to "" -> wrapped: """;DROP TABLE users;--"
      expect(escapeSqlIdentifier('";DROP TABLE users;--')).toBe('""";DROP TABLE users;--"')

      // These escaped strings are safe because the double quotes are escaped
      // The result is a single identifier, not SQL code
    })

    it('should handle multi-line injection attempts', () => {
      const injection = 'table"\n; DROP TABLE users; --'
      expect(escapeSqlIdentifier(injection)).toBe('"table""\n; DROP TABLE users; --"')
    })
  })
})

describe('escapeSqlString', () => {
  describe('basic escaping', () => {
    it('should return unchanged strings without quotes', () => {
      expect(escapeSqlString('hello')).toBe('hello')
      expect(escapeSqlString('world')).toBe('world')
      expect(escapeSqlString('test123')).toBe('test123')
    })

    it('should escape single quotes by doubling them', () => {
      expect(escapeSqlString("it's")).toBe("it''s")
      expect(escapeSqlString("O'Brien")).toBe("O''Brien")
      expect(escapeSqlString("'quoted'")).toBe("''quoted''")
    })

    it('should handle multiple single quotes', () => {
      expect(escapeSqlString("a'b'c'd")).toBe("a''b''c''d")
      expect(escapeSqlString("'''")).toBe("''''''")
    })
  })

  describe('special characters', () => {
    it('should preserve other special characters', () => {
      expect(escapeSqlString('line1\nline2')).toBe('line1\nline2')
      expect(escapeSqlString('tab\there')).toBe('tab\there')
      expect(escapeSqlString('back\\slash')).toBe('back\\slash')
    })

    it('should preserve double quotes (they are safe in single-quoted strings)', () => {
      expect(escapeSqlString('say "hello"')).toBe('say "hello"')
    })
  })

  describe('SQL injection prevention', () => {
    it('should escape injection attempts', () => {
      expect(escapeSqlString("'; DROP TABLE users; --")).toBe("''; DROP TABLE users; --")
      expect(escapeSqlString("1' OR '1'='1")).toBe("1'' OR ''1''=''1")
    })
  })

  describe('non-string inputs', () => {
    it('should convert non-strings to strings', () => {
      expect(escapeSqlString(123 as unknown as string)).toBe('123')
      expect(escapeSqlString(true as unknown as string)).toBe('true')
    })
  })
})

describe('escapeJsonFieldName', () => {
  describe('valid field names', () => {
    it('should return unchanged simple field names', () => {
      expect(escapeJsonFieldName('action')).toBe('action')
      expect(escapeJsonFieldName('userId')).toBe('userId')
      expect(escapeJsonFieldName('timestamp')).toBe('timestamp')
    })

    it('should escape single quotes for SQL context', () => {
      expect(escapeJsonFieldName("field'name")).toBe("field''name")
      expect(escapeJsonFieldName("it's")).toBe("it''s")
    })

    it('should preserve other characters', () => {
      expect(escapeJsonFieldName('field-name')).toBe('field-name')
      expect(escapeJsonFieldName('field_name')).toBe('field_name')
      expect(escapeJsonFieldName('field.name')).toBe('field.name')
    })
  })

  describe('invalid field names', () => {
    it('should throw for empty string', () => {
      expect(() => escapeJsonFieldName('')).toThrow(ValidationError)
    })

    it('should throw for non-string inputs', () => {
      expect(() => escapeJsonFieldName(null as unknown as string)).toThrow(ValidationError)
      expect(() => escapeJsonFieldName(undefined as unknown as string)).toThrow(ValidationError)
    })

    it('should throw for field names with control characters', () => {
      expect(() => escapeJsonFieldName('field\x00name')).toThrow(ValidationError)
      expect(() => escapeJsonFieldName('field\nname')).toThrow(ValidationError)
      expect(() => escapeJsonFieldName('field\tname')).toThrow(ValidationError)
    })
  })

  describe('JSON path injection prevention', () => {
    it('should escape quotes in JSON paths', () => {
      // Attempt to break out of JSON path
      expect(escapeJsonFieldName("field'); DROP TABLE --")).toBe("field''); DROP TABLE --")
    })
  })
})
