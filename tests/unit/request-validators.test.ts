/**
 * Unit tests for request body validators
 */

import { describe, it, expect } from 'vitest'
import {
  validateProduceRequest,
  validateConsumeRequest,
  validateCommitRequest,
  validateQueryRequest,
  validateSQLQueryRequest,
  validateAcquireRequest,
  validateAcknowledgeRequest,
  validateJoinRequest,
  ValidationError,
} from '../../src/validation/request-validators.js'

describe('validateProduceRequest', () => {
  describe('valid requests', () => {
    it('should accept a minimal valid produce request', () => {
      const body = {
        topic: 'events',
        partition: 0,
        messages: [{ value: { action: 'click' } }],
      }
      expect(validateProduceRequest(body)).toEqual(body)
    })

    it('should accept messages with keys', () => {
      const body = {
        topic: 'events',
        partition: 0,
        messages: [
          { key: 'user-123', value: { action: 'click' } },
          { key: 42, value: { action: 'scroll' } },
        ],
      }
      expect(validateProduceRequest(body)).toEqual(body)
    })

    it('should accept messages with headers', () => {
      const body = {
        topic: 'events',
        partition: 0,
        messages: [
          {
            value: { action: 'click' },
            headers: { 'content-type': 'application/json' },
          },
        ],
      }
      expect(validateProduceRequest(body)).toEqual(body)
    })

    it('should accept messages with various value types', () => {
      const body = {
        topic: 'events',
        partition: 0,
        messages: [
          { value: 'string value' },
          { value: 42 },
          { value: null },
          { value: [1, 2, 3] },
          { value: { nested: { deep: true } } },
        ],
      }
      expect(validateProduceRequest(body)).toEqual(body)
    })
  })

  describe('invalid requests', () => {
    it('should reject non-object body', () => {
      expect(() => validateProduceRequest(null)).toThrow(ValidationError)
      expect(() => validateProduceRequest(undefined)).toThrow(ValidationError)
      expect(() => validateProduceRequest('string')).toThrow(ValidationError)
      expect(() => validateProduceRequest(123)).toThrow(ValidationError)
      expect(() => validateProduceRequest([1, 2])).toThrow(ValidationError)
    })

    it('should reject missing topic', () => {
      const body = { partition: 0, messages: [{ value: 'test' }] }
      expect(() => validateProduceRequest(body)).toThrow('Missing required field: topic')
    })

    it('should reject empty topic', () => {
      const body = { topic: '', partition: 0, messages: [{ value: 'test' }] }
      expect(() => validateProduceRequest(body)).toThrow('must be a non-empty string')
    })

    it('should reject non-string topic', () => {
      const body = { topic: 123, partition: 0, messages: [{ value: 'test' }] }
      expect(() => validateProduceRequest(body)).toThrow('must be a non-empty string')
    })

    it('should reject missing partition', () => {
      const body = { topic: 'events', messages: [{ value: 'test' }] }
      expect(() => validateProduceRequest(body)).toThrow('Missing required field: partition')
    })

    it('should reject negative partition', () => {
      const body = { topic: 'events', partition: -1, messages: [{ value: 'test' }] }
      expect(() => validateProduceRequest(body)).toThrow('non-negative integer')
    })

    it('should reject non-integer partition', () => {
      const body = { topic: 'events', partition: 1.5, messages: [{ value: 'test' }] }
      expect(() => validateProduceRequest(body)).toThrow('non-negative integer')
    })

    it('should reject missing messages', () => {
      const body = { topic: 'events', partition: 0 }
      expect(() => validateProduceRequest(body)).toThrow('Missing required field: messages')
    })

    it('should reject non-array messages', () => {
      const body = { topic: 'events', partition: 0, messages: 'not an array' }
      expect(() => validateProduceRequest(body)).toThrow('must be an array')
    })

    it('should reject empty messages array', () => {
      const body = { topic: 'events', partition: 0, messages: [] }
      expect(() => validateProduceRequest(body)).toThrow('at least one message')
    })

    it('should reject non-object message', () => {
      const body = { topic: 'events', partition: 0, messages: ['not an object'] }
      expect(() => validateProduceRequest(body)).toThrow('messages[0] must be an object')
    })

    it('should reject message without value', () => {
      const body = { topic: 'events', partition: 0, messages: [{ key: 'test' }] }
      expect(() => validateProduceRequest(body)).toThrow('messages[0].value is required')
    })

    it('should reject invalid key type', () => {
      const body = {
        topic: 'events',
        partition: 0,
        messages: [{ key: { invalid: true }, value: 'test' }],
      }
      expect(() => validateProduceRequest(body)).toThrow('key must be a string, number, or Uint8Array')
    })

    it('should reject non-object headers', () => {
      const body = {
        topic: 'events',
        partition: 0,
        messages: [{ value: 'test', headers: 'not an object' }],
      }
      expect(() => validateProduceRequest(body)).toThrow('headers must be an object')
    })

    it('should reject non-string header value', () => {
      const body = {
        topic: 'events',
        partition: 0,
        messages: [{ value: 'test', headers: { key: 123 } }],
      }
      expect(() => validateProduceRequest(body)).toThrow('headers["key"] must be a string')
    })
  })
})

describe('validateConsumeRequest', () => {
  describe('valid requests', () => {
    it('should accept a minimal consume request', () => {
      const body = { topic: 'events' }
      expect(validateConsumeRequest(body)).toEqual(body)
    })

    it('should accept all optional fields', () => {
      const body = {
        topic: 'events',
        partition: 0,
        startOffset: '100',
        maxMessages: 50,
        groupId: 'my-group',
      }
      expect(validateConsumeRequest(body)).toEqual(body)
    })

    it('should accept numeric startOffset', () => {
      const body = { topic: 'events', startOffset: 100 }
      expect(validateConsumeRequest(body)).toEqual(body)
    })

    it('should accept bigint startOffset', () => {
      const body = { topic: 'events', startOffset: 100n }
      expect(validateConsumeRequest(body)).toEqual(body)
    })
  })

  describe('invalid requests', () => {
    it('should reject non-object body', () => {
      expect(() => validateConsumeRequest(null)).toThrow(ValidationError)
      expect(() => validateConsumeRequest('string')).toThrow(ValidationError)
    })

    it('should reject missing topic', () => {
      expect(() => validateConsumeRequest({})).toThrow('Missing required field: topic')
    })

    it('should reject empty topic', () => {
      expect(() => validateConsumeRequest({ topic: '' })).toThrow('non-empty string')
    })

    it('should reject invalid partition', () => {
      expect(() => validateConsumeRequest({ topic: 'events', partition: -1 })).toThrow('non-negative integer')
      expect(() => validateConsumeRequest({ topic: 'events', partition: 'invalid' })).toThrow('non-negative integer')
    })

    it('should reject invalid startOffset type', () => {
      expect(() => validateConsumeRequest({ topic: 'events', startOffset: {} })).toThrow('string, number, or bigint')
    })

    it('should reject non-positive maxMessages', () => {
      expect(() => validateConsumeRequest({ topic: 'events', maxMessages: 0 })).toThrow('positive integer')
      expect(() => validateConsumeRequest({ topic: 'events', maxMessages: -1 })).toThrow('positive integer')
    })

    it('should reject empty groupId', () => {
      expect(() => validateConsumeRequest({ topic: 'events', groupId: '' })).toThrow('non-empty string')
    })
  })
})

describe('validateCommitRequest', () => {
  describe('valid requests', () => {
    it('should accept a valid commit request', () => {
      const body = {
        memberId: 'consumer-1',
        offsets: {
          events: { 0: '100', 1: '200' },
        },
      }
      expect(validateCommitRequest(body)).toEqual(body)
    })

    it('should accept numeric offsets', () => {
      const body = {
        memberId: 'consumer-1',
        offsets: {
          events: { 0: 100, 1: 200 },
        },
      }
      expect(validateCommitRequest(body)).toEqual(body)
    })

    it('should accept bigint offsets', () => {
      const body = {
        memberId: 'consumer-1',
        offsets: {
          events: { 0: 100n, 1: 200n },
        },
      }
      expect(validateCommitRequest(body)).toEqual(body)
    })

    it('should accept empty offsets', () => {
      const body = {
        memberId: 'consumer-1',
        offsets: {},
      }
      expect(validateCommitRequest(body)).toEqual(body)
    })
  })

  describe('invalid requests', () => {
    it('should reject non-object body', () => {
      expect(() => validateCommitRequest(null)).toThrow(ValidationError)
    })

    it('should reject missing memberId', () => {
      expect(() => validateCommitRequest({ offsets: {} })).toThrow('Missing required field: memberId')
    })

    it('should reject empty memberId', () => {
      expect(() => validateCommitRequest({ memberId: '', offsets: {} })).toThrow('non-empty string')
    })

    it('should reject missing offsets', () => {
      expect(() => validateCommitRequest({ memberId: 'consumer-1' })).toThrow('Missing required field: offsets')
    })

    it('should reject non-object offsets', () => {
      expect(() => validateCommitRequest({ memberId: 'consumer-1', offsets: 'invalid' })).toThrow('must be an object')
    })

    it('should reject non-object partition offsets', () => {
      expect(() => validateCommitRequest({ memberId: 'consumer-1', offsets: { events: 'invalid' } })).toThrow('must be an object')
    })

    it('should reject invalid partition keys', () => {
      expect(() => validateCommitRequest({ memberId: 'consumer-1', offsets: { events: { '-1': 100 } } })).toThrow('non-negative integer')
    })

    it('should reject invalid offset values', () => {
      expect(() => validateCommitRequest({ memberId: 'consumer-1', offsets: { events: { 0: {} } } })).toThrow('string, number, or bigint')
    })
  })
})

describe('validateQueryRequest', () => {
  describe('valid requests', () => {
    it('should accept empty request', () => {
      expect(validateQueryRequest({})).toEqual({})
    })

    it('should accept filter with direct values', () => {
      const body = { filter: { status: 'active', count: 5 } }
      expect(validateQueryRequest(body)).toEqual(body)
    })

    it('should accept filter with comparison operators', () => {
      const body = {
        filter: {
          count: { $gte: 10, $lt: 100 },
          status: { $in: ['active', 'pending'] },
          deleted: { $exists: false },
        },
      }
      expect(validateQueryRequest(body)).toEqual(body)
    })

    it('should accept filter with $regex', () => {
      const body = {
        filter: { name: { $regex: '^test' } },
      }
      expect(validateQueryRequest(body)).toEqual(body)
    })

    it('should accept valid options', () => {
      const body = {
        options: {
          limit: 100,
          skip: 0,
          sort: { _offset: -1 },
          projection: { _value: 1 },
        },
      }
      expect(validateQueryRequest(body)).toEqual(body)
    })
  })

  describe('invalid requests', () => {
    it('should reject non-object body', () => {
      expect(() => validateQueryRequest(null)).toThrow(ValidationError)
    })

    it('should reject non-object filter', () => {
      expect(() => validateQueryRequest({ filter: 'invalid' })).toThrow('must be an object')
    })

    it('should reject unknown comparison operators', () => {
      expect(() => validateQueryRequest({ filter: { count: { $unknown: 10 } } })).toThrow('Unknown comparison operator')
    })

    it('should reject $in with non-array value', () => {
      expect(() => validateQueryRequest({ filter: { status: { $in: 'active' } } })).toThrow('requires an array')
    })

    it('should reject $exists with non-boolean value', () => {
      expect(() => validateQueryRequest({ filter: { deleted: { $exists: 'yes' } } })).toThrow('requires a boolean')
    })

    it('should reject $regex with invalid type', () => {
      expect(() => validateQueryRequest({ filter: { name: { $regex: 123 } } })).toThrow('requires a string or RegExp')
    })

    it('should reject non-object options', () => {
      expect(() => validateQueryRequest({ options: 'invalid' })).toThrow('must be an object')
    })

    it('should reject non-positive limit', () => {
      expect(() => validateQueryRequest({ options: { limit: 0 } })).toThrow('positive integer')
    })

    it('should reject negative skip', () => {
      expect(() => validateQueryRequest({ options: { skip: -1 } })).toThrow('non-negative integer')
    })

    it('should reject invalid sort direction', () => {
      expect(() => validateQueryRequest({ options: { sort: { _offset: 0 } } })).toThrow('must be 1 or -1')
    })

    it('should reject invalid projection value', () => {
      expect(() => validateQueryRequest({ options: { projection: { _value: 2 } } })).toThrow('must be 0 or 1')
    })
  })
})

describe('validateSQLQueryRequest', () => {
  describe('valid requests', () => {
    it('should accept valid SQL query', () => {
      const body = { query: 'SELECT * FROM events' }
      expect(validateSQLQueryRequest(body)).toEqual(body)
    })
  })

  describe('invalid requests', () => {
    it('should reject non-object body', () => {
      expect(() => validateSQLQueryRequest(null)).toThrow(ValidationError)
    })

    it('should reject missing query', () => {
      expect(() => validateSQLQueryRequest({})).toThrow('Missing required field: query')
    })

    it('should reject empty query', () => {
      expect(() => validateSQLQueryRequest({ query: '' })).toThrow('non-empty string')
    })

    it('should reject non-string query', () => {
      expect(() => validateSQLQueryRequest({ query: 123 })).toThrow('non-empty string')
    })
  })
})

describe('validateAcquireRequest', () => {
  describe('valid requests', () => {
    it('should accept valid acquire request', () => {
      const body = {
        memberId: 'worker-1',
        topic: 'tasks',
        partition: 0,
        maxMessages: 10,
      }
      expect(validateAcquireRequest(body)).toEqual(body)
    })
  })

  describe('invalid requests', () => {
    it('should reject non-object body', () => {
      expect(() => validateAcquireRequest(null)).toThrow(ValidationError)
    })

    it('should reject missing memberId', () => {
      expect(() => validateAcquireRequest({ topic: 'tasks', partition: 0, maxMessages: 10 })).toThrow('Missing required field: memberId')
    })

    it('should reject empty memberId', () => {
      expect(() => validateAcquireRequest({ memberId: '', topic: 'tasks', partition: 0, maxMessages: 10 })).toThrow('non-empty string')
    })

    it('should reject missing topic', () => {
      expect(() => validateAcquireRequest({ memberId: 'worker-1', partition: 0, maxMessages: 10 })).toThrow('Missing required field: topic')
    })

    it('should reject missing partition', () => {
      expect(() => validateAcquireRequest({ memberId: 'worker-1', topic: 'tasks', maxMessages: 10 })).toThrow('Missing required field: partition')
    })

    it('should reject negative partition', () => {
      expect(() => validateAcquireRequest({ memberId: 'worker-1', topic: 'tasks', partition: -1, maxMessages: 10 })).toThrow('non-negative integer')
    })

    it('should reject missing maxMessages', () => {
      expect(() => validateAcquireRequest({ memberId: 'worker-1', topic: 'tasks', partition: 0 })).toThrow('Missing required field: maxMessages')
    })

    it('should reject non-positive maxMessages', () => {
      expect(() => validateAcquireRequest({ memberId: 'worker-1', topic: 'tasks', partition: 0, maxMessages: 0 })).toThrow('positive integer')
    })
  })
})

describe('validateAcknowledgeRequest', () => {
  describe('valid requests', () => {
    it('should accept minimal acknowledge request', () => {
      const body = { acquisitionId: 'acq-123' }
      expect(validateAcknowledgeRequest(body)).toEqual(body)
    })

    it('should accept request with memberId', () => {
      const body = { acquisitionId: 'acq-123', memberId: 'worker-1' }
      expect(validateAcknowledgeRequest(body)).toEqual(body)
    })

    it('should accept reject request with error', () => {
      const body = { acquisitionId: 'acq-123', memberId: 'worker-1', error: 'Processing failed' }
      expect(validateAcknowledgeRequest(body)).toEqual(body)
    })
  })

  describe('invalid requests', () => {
    it('should reject non-object body', () => {
      expect(() => validateAcknowledgeRequest(null)).toThrow(ValidationError)
    })

    it('should reject missing acquisitionId', () => {
      expect(() => validateAcknowledgeRequest({})).toThrow('Missing required field: acquisitionId')
    })

    it('should reject empty acquisitionId', () => {
      expect(() => validateAcknowledgeRequest({ acquisitionId: '' })).toThrow('non-empty string')
    })

    it('should reject empty memberId', () => {
      expect(() => validateAcknowledgeRequest({ acquisitionId: 'acq-123', memberId: '' })).toThrow('non-empty string')
    })

    it('should reject non-string error', () => {
      expect(() => validateAcknowledgeRequest({ acquisitionId: 'acq-123', error: 123 })).toThrow('must be a string')
    })
  })
})

describe('validateJoinRequest', () => {
  describe('valid requests', () => {
    it('should accept minimal join request', () => {
      const body = { groupId: 'my-group', memberId: 'consumer-1' }
      expect(validateJoinRequest(body)).toEqual(body)
    })

    it('should accept request with all fields', () => {
      const body = {
        groupId: 'my-group',
        memberId: 'consumer-1',
        clientId: 'my-app',
        topics: ['events', 'logs'],
      }
      expect(validateJoinRequest(body)).toEqual(body)
    })

    it('should accept empty topics array', () => {
      const body = {
        groupId: 'my-group',
        memberId: 'consumer-1',
        topics: [],
      }
      expect(validateJoinRequest(body)).toEqual(body)
    })
  })

  describe('invalid requests', () => {
    it('should reject non-object body', () => {
      expect(() => validateJoinRequest(null)).toThrow(ValidationError)
    })

    it('should reject missing groupId', () => {
      expect(() => validateJoinRequest({ memberId: 'consumer-1' })).toThrow('Missing required field: groupId')
    })

    it('should reject empty groupId', () => {
      expect(() => validateJoinRequest({ groupId: '', memberId: 'consumer-1' })).toThrow('non-empty string')
    })

    it('should reject missing memberId', () => {
      expect(() => validateJoinRequest({ groupId: 'my-group' })).toThrow('Missing required field: memberId')
    })

    it('should reject empty memberId', () => {
      expect(() => validateJoinRequest({ groupId: 'my-group', memberId: '' })).toThrow('non-empty string')
    })

    it('should reject non-string clientId', () => {
      expect(() => validateJoinRequest({ groupId: 'my-group', memberId: 'consumer-1', clientId: 123 })).toThrow('must be a string')
    })

    it('should reject non-array topics', () => {
      expect(() => validateJoinRequest({ groupId: 'my-group', memberId: 'consumer-1', topics: 'events' })).toThrow('must be an array')
    })

    it('should reject non-string topic in array', () => {
      expect(() => validateJoinRequest({ groupId: 'my-group', memberId: 'consumer-1', topics: ['events', 123] })).toThrow('topics[1] must be a non-empty string')
    })

    it('should reject empty string in topics array', () => {
      expect(() => validateJoinRequest({ groupId: 'my-group', memberId: 'consumer-1', topics: ['events', ''] })).toThrow('topics[1] must be a non-empty string')
    })
  })
})
