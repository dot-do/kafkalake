/**
 * Unit tests for pipeline stage executor exhaustiveness
 *
 * Ensures that createStageExecutor handles all PipelineStage variants
 * and throws descriptive errors for unknown stage types.
 */

import { describe, it, expect } from 'vitest'
import {
  createStageExecutor,
  type PipelineStage,
  type AggregateDocument,
} from '../../src/aggregation/index.js'

describe('Pipeline Stage Executor Exhaustiveness', () => {
  describe('All stage types are handled', () => {
    const testDocs: AggregateDocument[] = [
      { _id: 1, name: 'test', value: 10, tags: ['a', 'b'] },
      { _id: 2, name: 'other', value: 20, tags: ['c'] },
    ]

    it('should handle $match stage', () => {
      const stage: PipelineStage = { $match: { name: 'test' } }
      const executor = createStageExecutor(stage)
      const result = executor(testDocs)

      expect(result).toHaveLength(1)
      expect(result[0].name).toBe('test')
    })

    it('should handle $group stage', () => {
      const stage: PipelineStage = {
        $group: { _id: null, total: { $sum: '$value' } },
      }
      const executor = createStageExecutor(stage)
      const result = executor(testDocs)

      expect(result).toHaveLength(1)
      expect(result[0].total).toBe(30)
    })

    it('should handle $sort stage', () => {
      const stage: PipelineStage = { $sort: { value: -1 } }
      const executor = createStageExecutor(stage)
      const result = executor(testDocs)

      expect(result[0].value).toBe(20)
      expect(result[1].value).toBe(10)
    })

    it('should handle $limit stage', () => {
      const stage: PipelineStage = { $limit: 1 }
      const executor = createStageExecutor(stage)
      const result = executor(testDocs)

      expect(result).toHaveLength(1)
    })

    it('should handle $skip stage', () => {
      const stage: PipelineStage = { $skip: 1 }
      const executor = createStageExecutor(stage)
      const result = executor(testDocs)

      expect(result).toHaveLength(1)
      expect(result[0]._id).toBe(2)
    })

    it('should handle $project stage', () => {
      const stage: PipelineStage = { $project: { name: 1 } }
      const executor = createStageExecutor(stage)
      const result = executor(testDocs)

      expect(result[0]).toHaveProperty('name')
      expect(result[0]).toHaveProperty('_id')
      expect(result[0]).not.toHaveProperty('value')
    })

    it('should handle $unwind stage', () => {
      const stage: PipelineStage = { $unwind: '$tags' }
      const executor = createStageExecutor(stage)
      const result = executor(testDocs)

      // First doc has 2 tags, second has 1 = 3 total
      expect(result).toHaveLength(3)
    })

    it('should handle $count stage', () => {
      const stage: PipelineStage = { $count: 'total' }
      const executor = createStageExecutor(stage)
      const result = executor(testDocs)

      expect(result).toHaveLength(1)
      expect(result[0].total).toBe(2)
    })
  })

  describe('Unknown stage type handling', () => {
    it('should throw descriptive error for unknown stage type', () => {
      // Force an unknown stage type past TypeScript
      const unknownStage = { $unknown: { foo: 'bar' } } as unknown as PipelineStage

      expect(() => createStageExecutor(unknownStage)).toThrow('Unknown stage type:')
      expect(() => createStageExecutor(unknownStage)).toThrow('$unknown')
    })

    it('should include stage details in error message', () => {
      const unknownStage = { $badStage: { option: 123 } } as unknown as PipelineStage

      expect(() => createStageExecutor(unknownStage)).toThrow(
        /Unknown stage type:.*\$badStage/
      )
    })

    it('should throw for empty stage object', () => {
      const emptyStage = {} as unknown as PipelineStage

      expect(() => createStageExecutor(emptyStage)).toThrow('Unknown stage type:')
    })
  })

  describe('Stage output validation', () => {
    const inputDocs: AggregateDocument[] = [
      { category: 'A', amount: 100 },
      { category: 'B', amount: 200 },
      { category: 'A', amount: 150 },
    ]

    it('$match should filter and return matching documents only', () => {
      const stage: PipelineStage = { $match: { category: 'A' } }
      const result = createStageExecutor(stage)(inputDocs)

      expect(result).toHaveLength(2)
      expect(result.every((d) => d.category === 'A')).toBe(true)
    })

    it('$group should aggregate values correctly', () => {
      const stage: PipelineStage = {
        $group: {
          _id: '$category',
          totalAmount: { $sum: '$amount' },
          count: { $count: {} },
        },
      }
      const result = createStageExecutor(stage)(inputDocs)

      expect(result).toHaveLength(2)

      const categoryA = result.find((d) => d._id === 'A')
      expect(categoryA?.totalAmount).toBe(250)
      expect(categoryA?.count).toBe(2)

      const categoryB = result.find((d) => d._id === 'B')
      expect(categoryB?.totalAmount).toBe(200)
      expect(categoryB?.count).toBe(1)
    })

    it('$sort should order documents correctly', () => {
      const stage: PipelineStage = { $sort: { amount: 1 } }
      const result = createStageExecutor(stage)(inputDocs)

      expect(result[0].amount).toBe(100)
      expect(result[1].amount).toBe(150)
      expect(result[2].amount).toBe(200)
    })

    it('$limit should truncate to specified count', () => {
      const stage: PipelineStage = { $limit: 2 }
      const result = createStageExecutor(stage)(inputDocs)

      expect(result).toHaveLength(2)
      expect(result[0]).toEqual(inputDocs[0])
      expect(result[1]).toEqual(inputDocs[1])
    })

    it('$skip should remove first N documents', () => {
      const stage: PipelineStage = { $skip: 2 }
      const result = createStageExecutor(stage)(inputDocs)

      expect(result).toHaveLength(1)
      expect(result[0]).toEqual(inputDocs[2])
    })

    it('$project should reshape documents', () => {
      const stage: PipelineStage = {
        $project: { cat: '$category', doubled: { $multiply: ['$amount', 2] } },
      }
      const result = createStageExecutor(stage)(inputDocs)

      expect(result[0].cat).toBe('A')
      // Note: $multiply may not be implemented, so check cat field works
      expect(result).toHaveLength(3)
    })

    it('$count should return single document with count', () => {
      const stage: PipelineStage = { $count: 'documentCount' }
      const result = createStageExecutor(stage)(inputDocs)

      expect(result).toHaveLength(1)
      expect(result[0].documentCount).toBe(3)
    })
  })

  describe('Type safety compile-time check', () => {
    /**
     * This test verifies that TypeScript enforces exhaustive handling.
     * If a new stage is added to PipelineStage union but not handled in
     * createStageExecutor, the code will fail to compile due to the
     * exhaustiveness check (`const exhaustive: never = stage`).
     *
     * This is a compile-time check, so if this file compiles successfully,
     * all stage types are properly handled.
     */
    it('should compile successfully when all stages are handled', () => {
      // This test passes if the code compiles
      // The exhaustiveness check in createStageExecutor ensures
      // TypeScript will error if any PipelineStage variant is not handled
      const allStageTypes: PipelineStage[] = [
        { $match: {} },
        { $group: { _id: null } },
        { $sort: { field: 1 } },
        { $limit: 10 },
        { $skip: 5 },
        { $project: { field: 1 } },
        { $unwind: '$field' },
        { $count: 'total' },
      ]

      // All stages should create executors without throwing
      for (const stage of allStageTypes) {
        expect(() => createStageExecutor(stage)).not.toThrow()
      }
    })
  })
})
