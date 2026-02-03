/**
 * Unit tests for consumer group state validation
 *
 * Tests the validateConsumerGroupState function which ensures
 * consumer group state loaded from JSON has the correct schema.
 */

import { describe, it, expect } from 'vitest'
import {
  validateConsumerGroupState,
  ConsumerGroupValidationError,
} from '../../src/validation.js'
import type { ConsumerGroupState } from '../../src/types.js'

describe('validateConsumerGroupState', () => {
  describe('valid states', () => {
    it('should accept a valid ConsumerGroupState', () => {
      const validState = {
        groupId: 'my-group',
        offsets: {
          'topic-1': { 0: 100n, 1: 200n },
          'topic-2': { 0: 50n },
        },
        updatedAt: 1704067200000,
      }

      const result = validateConsumerGroupState(validState)

      expect(result.groupId).toBe('my-group')
      expect(result.offsets['topic-1'][0]).toBe(100n)
      expect(result.offsets['topic-1'][1]).toBe(200n)
      expect(result.offsets['topic-2'][0]).toBe(50n)
      expect(result.updatedAt).toBe(1704067200000)
    })

    it('should accept a state with empty offsets', () => {
      const validState = {
        groupId: 'empty-group',
        offsets: {},
        updatedAt: 1704067200000,
      }

      const result = validateConsumerGroupState(validState)

      expect(result.groupId).toBe('empty-group')
      expect(result.offsets).toEqual({})
      expect(result.updatedAt).toBe(1704067200000)
    })

    it('should accept a state with string offsets (from JSON)', () => {
      // When loaded from JSON, bigints are converted to strings by bigintReplacer
      const jsonState = {
        groupId: 'json-group',
        offsets: {
          'topic-1': { 0: '100', 1: '200' },
        },
        updatedAt: 1704067200000,
      }

      const result = validateConsumerGroupState(jsonState)

      // Should convert string offsets back to bigints
      expect(result.offsets['topic-1'][0]).toBe(100n)
      expect(result.offsets['topic-1'][1]).toBe(200n)
    })

    it('should allow extra fields for forward compatibility', () => {
      const stateWithExtras = {
        groupId: 'future-group',
        offsets: {},
        updatedAt: 1704067200000,
        // Extra fields that might be added in future versions
        version: 2,
        metadata: { region: 'us-east-1' },
        newFeatureFlag: true,
      }

      // Should not throw for extra fields
      const result = validateConsumerGroupState(stateWithExtras)

      expect(result.groupId).toBe('future-group')
      // Extra fields are preserved
      expect((result as Record<string, unknown>).version).toBe(2)
    })
  })

  describe('missing required fields', () => {
    it('should throw ConsumerGroupValidationError for missing groupId', () => {
      const invalidState = {
        offsets: {},
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/groupId/)
    })

    it('should throw ConsumerGroupValidationError for missing offsets', () => {
      const invalidState = {
        groupId: 'my-group',
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/offsets/)
    })

    it('should throw ConsumerGroupValidationError for missing updatedAt', () => {
      const invalidState = {
        groupId: 'my-group',
        offsets: {},
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/updatedAt/)
    })
  })

  describe('wrong field types', () => {
    it('should throw ConsumerGroupValidationError for non-string groupId', () => {
      const invalidState = {
        groupId: 123,
        offsets: {},
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/groupId.*string/)
    })

    it('should throw ConsumerGroupValidationError for non-object offsets', () => {
      const invalidState = {
        groupId: 'my-group',
        offsets: 'not-an-object',
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/offsets.*object/)
    })

    it('should throw ConsumerGroupValidationError for array offsets', () => {
      const invalidState = {
        groupId: 'my-group',
        offsets: [],
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)
    })

    it('should throw ConsumerGroupValidationError for non-number updatedAt', () => {
      const invalidState = {
        groupId: 'my-group',
        offsets: {},
        updatedAt: '2024-01-01',
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/updatedAt.*number/)
    })

    it('should throw ConsumerGroupValidationError for non-object partition offsets', () => {
      const invalidState = {
        groupId: 'my-group',
        offsets: {
          'topic-1': 'not-an-object',
        },
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/topic-1.*object/)
    })

    it('should throw ConsumerGroupValidationError for non-numeric partition key', () => {
      const invalidState = {
        groupId: 'my-group',
        offsets: {
          'topic-1': { 'not-a-number': 100n },
        },
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/Partition key.*must be an integer/)
    })

    it('should throw ConsumerGroupValidationError for invalid offset value', () => {
      const invalidState = {
        groupId: 'my-group',
        offsets: {
          'topic-1': { 0: 'not-a-bigint-or-number' },
        },
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/must be convertible to bigint/)
    })
  })

  describe('corrupted JSON handling', () => {
    it('should throw meaningful error for null input', () => {
      expect(() => validateConsumerGroupState(null))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(null))
        .toThrow(/must be an object/)
    })

    it('should throw meaningful error for undefined input', () => {
      expect(() => validateConsumerGroupState(undefined))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(undefined))
        .toThrow(/must be an object/)
    })

    it('should throw meaningful error for primitive input', () => {
      expect(() => validateConsumerGroupState('string'))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(42))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(true))
        .toThrow(ConsumerGroupValidationError)
    })

    it('should throw meaningful error for array input', () => {
      expect(() => validateConsumerGroupState([]))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState([]))
        .toThrow(/must be an object/)
    })
  })

  describe('edge cases', () => {
    it('should handle empty string groupId', () => {
      const invalidState = {
        groupId: '',
        offsets: {},
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/groupId.*non-empty/)
    })

    it('should handle negative updatedAt', () => {
      const validState = {
        groupId: 'my-group',
        offsets: {},
        updatedAt: -1,
      }

      // Negative timestamps are technically valid (before epoch)
      // but we should reject them as they indicate data corruption
      expect(() => validateConsumerGroupState(validState))
        .toThrow(ConsumerGroupValidationError)
    })

    it('should handle negative partition number', () => {
      const invalidState = {
        groupId: 'my-group',
        offsets: {
          'topic-1': { '-1': 100n },
        },
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/Partition key.*must be a non-negative integer/)
    })

    it('should handle negative offset value', () => {
      const invalidState = {
        groupId: 'my-group',
        offsets: {
          'topic-1': { 0: -100n },
        },
        updatedAt: 1704067200000,
      }

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(ConsumerGroupValidationError)

      expect(() => validateConsumerGroupState(invalidState))
        .toThrow(/Offset value.*must be a non-negative bigint/)
    })

    it('should handle numeric string offset that can be converted to bigint', () => {
      const state = {
        groupId: 'my-group',
        offsets: {
          'topic-1': { 0: '9007199254740993' }, // Larger than MAX_SAFE_INTEGER
        },
        updatedAt: 1704067200000,
      }

      const result = validateConsumerGroupState(state)

      expect(result.offsets['topic-1'][0]).toBe(9007199254740993n)
    })

    it('should handle number offset within safe integer range', () => {
      const state = {
        groupId: 'my-group',
        offsets: {
          'topic-1': { 0: 1000 }, // Regular number
        },
        updatedAt: 1704067200000,
      }

      const result = validateConsumerGroupState(state)

      expect(result.offsets['topic-1'][0]).toBe(1000n)
    })
  })
})
