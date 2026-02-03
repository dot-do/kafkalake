/**
 * Unit tests for deep semantic pipeline validation
 */

import { describe, it, expect } from 'vitest'
import { validatePipeline } from '../../src/validation/pipeline-validator.js'
import { ValidationError } from '../../src/errors.js'

describe('validatePipeline', () => {
  // ===========================================================================
  // Valid pipelines
  // ===========================================================================

  describe('valid pipelines', () => {
    it('should accept a simple $match pipeline', () => {
      expect(() => validatePipeline([
        { $match: { status: 'active' } },
      ])).not.toThrow()
    })

    it('should accept a full pipeline with multiple stages', () => {
      expect(() => validatePipeline([
        { $match: { type: 'purchase' } },
        { $group: { _id: '$userId', total: { $sum: '$amount' }, count: { $count: {} } } },
        { $sort: { total: -1 } },
        { $limit: 10 },
      ])).not.toThrow()
    })

    it('should accept $group with null _id', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, total: { $sum: '$amount' } } },
      ])).not.toThrow()
    })

    it('should accept $group with string _id', () => {
      expect(() => validatePipeline([
        { $group: { _id: '$category', count: { $count: {} } } },
      ])).not.toThrow()
    })

    it('should accept $group with compound _id', () => {
      expect(() => validatePipeline([
        { $group: { _id: { year: '$year', month: '$month' }, total: { $sum: 1 } } },
      ])).not.toThrow()
    })

    it('should accept all valid accumulators', () => {
      expect(() => validatePipeline([
        {
          $group: {
            _id: '$cat',
            s: { $sum: '$price' },
            a: { $avg: '$price' },
            mn: { $min: '$price' },
            mx: { $max: '$price' },
            c: { $count: {} },
            f: { $first: '$name' },
            l: { $last: '$name' },
            p: { $push: '$tag' },
            as: { $addToSet: '$tag' },
          },
        },
      ])).not.toThrow()
    })

    it('should accept $sum with numeric literal', () => {
      expect(() => validatePipeline([
        { $group: { _id: '$cat', count: { $sum: 1 } } },
      ])).not.toThrow()
    })

    it('should accept $sort with single field', () => {
      expect(() => validatePipeline([
        { $sort: { createdAt: 1 } },
      ])).not.toThrow()
    })

    it('should accept $sort with multiple fields', () => {
      expect(() => validatePipeline([
        { $sort: { priority: -1, createdAt: 1 } },
      ])).not.toThrow()
    })

    it('should accept $limit with positive integer', () => {
      expect(() => validatePipeline([
        { $limit: 100 },
      ])).not.toThrow()
    })

    it('should accept $skip with zero', () => {
      expect(() => validatePipeline([
        { $skip: 0 },
      ])).not.toThrow()
    })

    it('should accept $skip with positive integer', () => {
      expect(() => validatePipeline([
        { $skip: 50 },
      ])).not.toThrow()
    })

    it('should accept $project with inclusion/exclusion', () => {
      expect(() => validatePipeline([
        { $project: { name: 1, _id: 0 } },
      ])).not.toThrow()
    })

    it('should accept $project with field references', () => {
      expect(() => validatePipeline([
        { $project: { userName: '$name', total: '$amount' } },
      ])).not.toThrow()
    })

    it('should accept $unwind with string path', () => {
      expect(() => validatePipeline([
        { $unwind: '$tags' },
      ])).not.toThrow()
    })

    it('should accept $unwind with config object', () => {
      expect(() => validatePipeline([
        { $unwind: { path: '$items', preserveNullAndEmptyArrays: true } },
      ])).not.toThrow()
    })

    it('should accept $count with string', () => {
      expect(() => validatePipeline([
        { $count: 'totalDocuments' },
      ])).not.toThrow()
    })

    it('should accept $match with complex filter including $and', () => {
      expect(() => validatePipeline([
        {
          $match: {
            $and: [
              { status: 'active' },
              { count: { $gte: 5 } },
            ],
          },
        },
      ])).not.toThrow()
    })
  })

  // ===========================================================================
  // Invalid pipeline structure
  // ===========================================================================

  describe('invalid pipeline structure', () => {
    it('should reject non-array pipeline', () => {
      expect(() => validatePipeline('not an array')).toThrow(ValidationError)
      expect(() => validatePipeline('not an array')).toThrow('must be an array')
    })

    it('should reject non-array pipeline (object)', () => {
      expect(() => validatePipeline({ $match: {} })).toThrow('must be an array')
    })

    it('should reject empty pipeline', () => {
      expect(() => validatePipeline([])).toThrow('at least one stage')
    })

    it('should reject non-object stage', () => {
      expect(() => validatePipeline(['not an object'])).toThrow('must be an object')
    })

    it('should reject empty stage object', () => {
      expect(() => validatePipeline([{}])).toThrow('exactly one stage operator')
    })

    it('should reject stage with multiple keys', () => {
      expect(() => validatePipeline([
        { $match: {}, $sort: { a: 1 } },
      ])).toThrow('exactly one stage operator')
    })
  })

  // ===========================================================================
  // Invalid stage names
  // ===========================================================================

  describe('invalid stage names', () => {
    it('should reject unknown stage name', () => {
      expect(() => validatePipeline([
        { $lookup: {} },
      ])).toThrow('Unknown pipeline stage "$lookup"')
    })

    it('should reject $aggregate (not a valid stage)', () => {
      expect(() => validatePipeline([
        { $aggregate: {} },
      ])).toThrow('Unknown pipeline stage')
    })

    it('should list valid stages in error message', () => {
      expect(() => validatePipeline([
        { $invalid: {} },
      ])).toThrow('$match')
    })
  })

  // ===========================================================================
  // $group validation
  // ===========================================================================

  describe('$group validation', () => {
    it('should reject $group without _id', () => {
      expect(() => validatePipeline([
        { $group: { total: { $sum: '$amount' } } },
      ])).toThrow('must have an "_id" field')
    })

    it('should reject $group that is not an object', () => {
      expect(() => validatePipeline([
        { $group: 'invalid' },
      ])).toThrow('must be an object')
    })

    it('should reject $group with invalid _id type', () => {
      expect(() => validatePipeline([
        { $group: { _id: 42, total: { $sum: '$amount' } } },
      ])).toThrow('must be null, a string field reference, or an object')
    })

    it('should reject $group with non-string compound key values', () => {
      expect(() => validatePipeline([
        { $group: { _id: { year: 2024 }, count: { $count: {} } } },
      ])).toThrow('must be a string field reference')
    })

    it('should reject unknown accumulator', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, total: { $unknown: '$amount' } } },
      ])).toThrow('Unknown accumulator "$unknown"')
    })

    it('should reject accumulator that is not an object', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, total: 'not an accumulator' } },
      ])).toThrow('must be an accumulator object')
    })

    it('should reject accumulator with multiple operators', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, total: { $sum: '$a', $avg: '$a' } } },
      ])).toThrow('exactly one accumulator operator')
    })

    it('should reject empty accumulator object', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, total: {} } },
      ])).toThrow('must contain an accumulator operator')
    })

    it('should reject $sum with invalid value', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, total: { $sum: true } } },
      ])).toThrow('must be a field reference string or a number')
    })

    it('should reject $avg with non-string value', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, avg: { $avg: 42 } } },
      ])).toThrow('must be a field reference string')
    })

    it('should reject $min with non-string value', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, min: { $min: 42 } } },
      ])).toThrow('must be a field reference string')
    })

    it('should reject $max with non-string value', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, max: { $max: null } } },
      ])).toThrow('must be a field reference string')
    })

    it('should reject $count with non-empty object', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, c: { $count: { field: 'x' } } } },
      ])).toThrow('must be an empty object')
    })

    it('should reject $count with string value', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, c: { $count: '$field' } } },
      ])).toThrow('must be an empty object')
    })

    it('should reject $first with non-string value', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, f: { $first: 42 } } },
      ])).toThrow('must be a field reference string')
    })

    it('should reject $last with non-string value', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, l: { $last: true } } },
      ])).toThrow('must be a field reference string')
    })

    it('should reject $push with non-string value', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, p: { $push: 42 } } },
      ])).toThrow('must be a field reference string')
    })

    it('should reject $addToSet with non-string value', () => {
      expect(() => validatePipeline([
        { $group: { _id: null, s: { $addToSet: null } } },
      ])).toThrow('must be a field reference string')
    })
  })

  // ===========================================================================
  // $sort validation
  // ===========================================================================

  describe('$sort validation', () => {
    it('should reject $sort that is not an object', () => {
      expect(() => validatePipeline([
        { $sort: 'invalid' },
      ])).toThrow('must be an object')
    })

    it('should reject empty $sort', () => {
      expect(() => validatePipeline([
        { $sort: {} },
      ])).toThrow('at least one field')
    })

    it('should reject $sort with value 0', () => {
      expect(() => validatePipeline([
        { $sort: { count: 0 } },
      ])).toThrow('must be 1 (ascending) or -1 (descending)')
    })

    it('should reject $sort with value 2', () => {
      expect(() => validatePipeline([
        { $sort: { count: 2 } },
      ])).toThrow('must be 1 (ascending) or -1 (descending)')
    })

    it('should reject $sort with string value', () => {
      expect(() => validatePipeline([
        { $sort: { count: 'asc' } },
      ])).toThrow('must be 1 (ascending) or -1 (descending)')
    })
  })

  // ===========================================================================
  // $limit validation
  // ===========================================================================

  describe('$limit validation', () => {
    it('should reject $limit with zero', () => {
      expect(() => validatePipeline([
        { $limit: 0 },
      ])).toThrow('must be a positive integer')
    })

    it('should reject $limit with negative number', () => {
      expect(() => validatePipeline([
        { $limit: -5 },
      ])).toThrow('must be a positive integer')
    })

    it('should reject $limit with float', () => {
      expect(() => validatePipeline([
        { $limit: 10.5 },
      ])).toThrow('must be a positive integer')
    })

    it('should reject $limit with string', () => {
      expect(() => validatePipeline([
        { $limit: '10' },
      ])).toThrow('must be a positive integer')
    })
  })

  // ===========================================================================
  // $skip validation
  // ===========================================================================

  describe('$skip validation', () => {
    it('should reject $skip with negative number', () => {
      expect(() => validatePipeline([
        { $skip: -1 },
      ])).toThrow('must be a non-negative integer')
    })

    it('should reject $skip with float', () => {
      expect(() => validatePipeline([
        { $skip: 5.5 },
      ])).toThrow('must be a non-negative integer')
    })

    it('should reject $skip with string', () => {
      expect(() => validatePipeline([
        { $skip: '10' },
      ])).toThrow('must be a non-negative integer')
    })
  })

  // ===========================================================================
  // $project validation
  // ===========================================================================

  describe('$project validation', () => {
    it('should reject $project that is not an object', () => {
      expect(() => validatePipeline([
        { $project: 'invalid' },
      ])).toThrow('must be an object')
    })

    it('should reject empty $project', () => {
      expect(() => validatePipeline([
        { $project: {} },
      ])).toThrow('at least one field')
    })
  })

  // ===========================================================================
  // $unwind validation
  // ===========================================================================

  describe('$unwind validation', () => {
    it('should reject $unwind path without $ prefix', () => {
      expect(() => validatePipeline([
        { $unwind: 'tags' },
      ])).toThrow('must start with "$"')
    })

    it('should reject $unwind with just "$"', () => {
      expect(() => validatePipeline([
        { $unwind: '$' },
      ])).toThrow('must reference a field')
    })

    it('should reject $unwind with numeric value', () => {
      expect(() => validatePipeline([
        { $unwind: 42 },
      ])).toThrow('must be a string path or an object')
    })

    it('should reject $unwind object without path', () => {
      expect(() => validatePipeline([
        { $unwind: { preserveNullAndEmptyArrays: true } },
      ])).toThrow('must have a "path" field')
    })

    it('should reject $unwind object with non-string path', () => {
      expect(() => validatePipeline([
        { $unwind: { path: 42 } },
      ])).toThrow('must be a string')
    })

    it('should reject $unwind object path without $ prefix', () => {
      expect(() => validatePipeline([
        { $unwind: { path: 'tags' } },
      ])).toThrow('must start with "$"')
    })

    it('should reject $unwind with non-boolean preserveNullAndEmptyArrays', () => {
      expect(() => validatePipeline([
        { $unwind: { path: '$tags', preserveNullAndEmptyArrays: 'yes' } },
      ])).toThrow('must be a boolean')
    })
  })

  // ===========================================================================
  // $count validation
  // ===========================================================================

  describe('$count validation', () => {
    it('should reject $count with non-string', () => {
      expect(() => validatePipeline([
        { $count: 42 },
      ])).toThrow('must be a string')
    })

    it('should reject $count with empty string', () => {
      expect(() => validatePipeline([
        { $count: '' },
      ])).toThrow('must be a non-empty string')
    })

    it('should reject $count starting with $', () => {
      expect(() => validatePipeline([
        { $count: '$total' },
      ])).toThrow('must not start with "$"')
    })
  })

  // ===========================================================================
  // $match deep validation via filter-validator
  // ===========================================================================

  describe('$match deep validation', () => {
    it('should reject $match that is not an object', () => {
      expect(() => validatePipeline([
        { $match: 'invalid' },
      ])).toThrow('must be a filter object')
    })

    it('should reject $match with invalid operator', () => {
      expect(() => validatePipeline([
        { $match: { count: { $badOp: 5 } } },
      ])).toThrow('Unknown comparison operator')
    })

    it('should reject $match with invalid $in value', () => {
      expect(() => validatePipeline([
        { $match: { status: { $in: 'not-array' } } },
      ])).toThrow('requires an array')
    })
  })
})
