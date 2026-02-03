/**
 * Aggregation Pipeline Stages
 *
 * Implements MongoDB-style aggregation stages for analytics queries.
 */

import type { QueryFilter } from '../types.js'
import { ValidationError } from '../errors.js'
import {
  getAccumulator,
  evaluateExpression,
  extractFieldPath,
  getFieldValue,
  type AccumulatorState,
} from './accumulators.js'
import {
  isComparable,
  safeGreaterThan,
  safeGreaterThanOrEqual,
  safeLessThan,
  safeLessThanOrEqual,
} from '../utils/type-guards.js'

/**
 * Document type for aggregation pipeline
 */
export type AggregateDocument = Record<string, unknown>

/**
 * Stage executor function type
 */
export type StageExecutor = (docs: AggregateDocument[]) => AggregateDocument[]

/**
 * $match stage - filters documents
 */
export interface MatchStage {
  $match: QueryFilter
}

/**
 * $group stage - groups documents and computes aggregations
 */
export interface GroupStage {
  $group: {
    _id: unknown // Field reference or literal for grouping
    [key: string]: unknown // Accumulator expressions
  }
}

/**
 * $sort stage - sorts documents
 */
export interface SortStage {
  $sort: Record<string, 1 | -1>
}

/**
 * $limit stage - limits output documents
 */
export interface LimitStage {
  $limit: number
}

/**
 * $skip stage - skips documents
 */
export interface SkipStage {
  $skip: number
}

/**
 * $project stage - reshapes documents
 */
export interface ProjectStage {
  $project: Record<string, 0 | 1 | unknown>
}

/**
 * $unwind stage - deconstructs array field
 */
export interface UnwindStage {
  $unwind: string | { path: string; preserveNullAndEmptyArrays?: boolean }
}

/**
 * $count stage - counts documents
 */
export interface CountStage {
  $count: string
}

/**
 * Union of all stage types
 */
export type PipelineStage =
  | MatchStage
  | GroupStage
  | SortStage
  | LimitStage
  | SkipStage
  | ProjectStage
  | UnwindStage
  | CountStage

/**
 * Execute $match stage
 */
export function executeMatch(filter: QueryFilter): StageExecutor {
  return (docs) => {
    return docs.filter((doc) => matchesFilter(doc, filter))
  }
}

/**
 * Check if a document matches a MongoDB-style filter
 */
function matchesFilter(doc: AggregateDocument, filter: QueryFilter): boolean {
  for (const [key, condition] of Object.entries(filter)) {
    const fieldValue = getFieldValue(doc, key)

    if (typeof condition === 'object' && condition !== null && !Array.isArray(condition)) {
      const ops = condition as Record<string, unknown>

      if ('$eq' in ops && fieldValue !== ops.$eq) return false
      if ('$ne' in ops && fieldValue === ops.$ne) return false
      if ('$gt' in ops) {
        if (!isComparable(fieldValue) || !isComparable(ops.$gt)) return false
        if (!safeGreaterThan(fieldValue, ops.$gt)) return false
      }
      if ('$gte' in ops) {
        if (!isComparable(fieldValue) || !isComparable(ops.$gte)) return false
        if (!safeGreaterThanOrEqual(fieldValue, ops.$gte)) return false
      }
      if ('$lt' in ops) {
        if (!isComparable(fieldValue) || !isComparable(ops.$lt)) return false
        if (!safeLessThan(fieldValue, ops.$lt)) return false
      }
      if ('$lte' in ops) {
        if (!isComparable(fieldValue) || !isComparable(ops.$lte)) return false
        if (!safeLessThanOrEqual(fieldValue, ops.$lte)) return false
      }
      if ('$in' in ops && !(ops.$in as unknown[]).includes(fieldValue)) return false
      if ('$nin' in ops && (ops.$nin as unknown[]).includes(fieldValue)) return false
      if ('$exists' in ops) {
        const exists = fieldValue !== undefined
        if (ops.$exists !== exists) return false
      }
      if ('$regex' in ops) {
        const regex = new RegExp(ops.$regex as string)
        if (!regex.test(String(fieldValue))) return false
      }
    } else {
      // Direct equality check
      if (fieldValue !== condition) return false
    }
  }

  return true
}

/**
 * Execute $group stage
 */
export function executeGroup(
  groupSpec: GroupStage['$group']
): StageExecutor {
  return (docs) => {
    const { _id, ...accumulatorSpecs } = groupSpec
    const groups = new Map<string, { key: unknown; accumulators: Map<string, AccumulatorState> }>()

    // Initialize accumulators for each field
    const accumulatorFactories = new Map<string, { operator: string; expr: unknown }>()
    for (const [fieldName, spec] of Object.entries(accumulatorSpecs)) {
      if (typeof spec === 'object' && spec !== null) {
        const specObj = spec as Record<string, unknown>
        const operator = Object.keys(specObj)[0]
        if (operator) {
          accumulatorFactories.set(fieldName, { operator, expr: specObj[operator] })
        }
      }
    }

    // Process each document
    for (const doc of docs) {
      // Compute group key
      let groupKey: unknown
      if (_id === null) {
        groupKey = null
      } else if (typeof _id === 'string' && _id.startsWith('$')) {
        groupKey = getFieldValue(doc, _id.slice(1))
      } else if (typeof _id === 'object' && _id !== null) {
        // Compound key
        const keyObj: Record<string, unknown> = {}
        for (const [keyField, keyExpr] of Object.entries(_id as Record<string, unknown>)) {
          keyObj[keyField] = evaluateExpression(keyExpr, doc)
        }
        groupKey = keyObj
      } else {
        groupKey = _id
      }

      // Create string key for map lookup
      const groupKeyStr = JSON.stringify(groupKey)

      // Get or create group
      if (!groups.has(groupKeyStr)) {
        const accumulators = new Map<string, AccumulatorState>()
        Array.from(accumulatorFactories.entries()).forEach(([fieldName, { operator }]) => {
          const factory = getAccumulator(operator)
          accumulators.set(fieldName, factory.init())
        })
        groups.set(groupKeyStr, { key: groupKey, accumulators })
      }

      const group = groups.get(groupKeyStr)!

      // Accumulate values
      Array.from(accumulatorFactories.entries()).forEach(([fieldName, { operator, expr }]) => {
        const factory = getAccumulator(operator)
        const value = evaluateExpression(expr, doc)
        const currentState = group.accumulators.get(fieldName)!
        group.accumulators.set(fieldName, factory.accumulate(currentState, value))
      })
    }

    // Finalize and build result documents
    const results: AggregateDocument[] = []
    Array.from(groups.values()).forEach(({ key, accumulators }) => {
      const result: AggregateDocument = { _id: key }
      Array.from(accumulatorFactories.entries()).forEach(([fieldName, { operator }]) => {
        const factory = getAccumulator(operator)
        const state = accumulators.get(fieldName)!
        result[fieldName] = factory.finalize(state)
      })
      results.push(result)
    })

    return results
  }
}

/**
 * Execute $sort stage
 */
export function executeSort(sortSpec: Record<string, 1 | -1>): StageExecutor {
  return (docs) => {
    const sortFields = Object.entries(sortSpec)

    return [...docs].sort((a, b) => {
      for (const [field, direction] of sortFields) {
        const aValue = getFieldValue(a, field)
        const bValue = getFieldValue(b, field)

        let comparison = 0
        if (aValue === bValue) {
          comparison = 0
        } else if (aValue === null || aValue === undefined) {
          comparison = -1
        } else if (bValue === null || bValue === undefined) {
          comparison = 1
        } else if (typeof aValue === 'number' && typeof bValue === 'number') {
          comparison = aValue - bValue
        } else if (typeof aValue === 'string' && typeof bValue === 'string') {
          comparison = aValue.localeCompare(bValue)
        } else if (typeof aValue === 'bigint' && typeof bValue === 'bigint') {
          comparison = aValue < bValue ? -1 : 1
        } else {
          comparison = String(aValue).localeCompare(String(bValue))
        }

        if (comparison !== 0) {
          return comparison * direction
        }
      }
      return 0
    })
  }
}

/**
 * Execute $limit stage
 */
export function executeLimit(limit: number): StageExecutor {
  return (docs) => docs.slice(0, limit)
}

/**
 * Execute $skip stage
 */
export function executeSkip(skip: number): StageExecutor {
  return (docs) => docs.slice(skip)
}

/**
 * Execute $project stage
 */
export function executeProject(projectSpec: Record<string, 0 | 1 | unknown>): StageExecutor {
  return (docs) => {
    return docs.map((doc) => {
      const result: AggregateDocument = {}

      // Check what types of values we have
      const hasInclusions = Object.values(projectSpec).some((v) => v === 1)
      const hasExclusions = Object.values(projectSpec).some((v) => v === 0)
      const hasExpressions = Object.entries(projectSpec).some(
        ([key, v]) => key !== '_id' && v !== 0 && v !== 1
      )

      if (hasExclusions && !hasInclusions && !hasExpressions) {
        // Pure exclusion mode: include all except specified fields
        for (const [field, value] of Object.entries(doc)) {
          if (projectSpec[field] !== 0) {
            result[field] = value
          }
        }
      } else {
        // Inclusion/expression/mixed mode
        // Include _id unless explicitly excluded
        if (projectSpec._id !== 0 && '_id' in doc) {
          result._id = doc._id
        }
        for (const [field, value] of Object.entries(projectSpec)) {
          if (field === '_id') continue
          if (value === 0) continue
          if (value === 1) {
            const fieldValue = getFieldValue(doc, field)
            if (fieldValue !== undefined) {
              result[field] = fieldValue
            }
          } else {
            // Expression
            result[field] = evaluateExpression(value, doc)
          }
        }
      }

      return result
    })
  }
}

/**
 * Execute $unwind stage
 */
export function executeUnwind(
  unwindSpec: string | { path: string; preserveNullAndEmptyArrays?: boolean }
): StageExecutor {
  return (docs) => {
    const path = typeof unwindSpec === 'string' ? unwindSpec : unwindSpec.path
    const preserveNullAndEmpty =
      typeof unwindSpec === 'object' ? unwindSpec.preserveNullAndEmptyArrays : false
    const fieldPath = path.startsWith('$') ? path.slice(1) : path

    const results: AggregateDocument[] = []

    for (const doc of docs) {
      const arrayValue = getFieldValue(doc, fieldPath)

      if (Array.isArray(arrayValue)) {
        if (arrayValue.length === 0) {
          if (preserveNullAndEmpty) {
            results.push({ ...doc })
          }
        } else {
          for (const item of arrayValue) {
            results.push({ ...doc, [fieldPath]: item })
          }
        }
      } else if (arrayValue === null || arrayValue === undefined) {
        if (preserveNullAndEmpty) {
          results.push({ ...doc })
        }
      } else {
        // Non-array value: treat as single-element array
        results.push({ ...doc })
      }
    }

    return results
  }
}

/**
 * Execute $count stage
 */
export function executeCount(fieldName: string): StageExecutor {
  return (docs) => {
    return [{ [fieldName]: docs.length }]
  }
}

/**
 * Create a stage executor from a stage specification
 */
export function createStageExecutor(stage: PipelineStage): StageExecutor {
  if ('$match' in stage) {
    return executeMatch(stage.$match)
  }
  if ('$group' in stage) {
    return executeGroup(stage.$group)
  }
  if ('$sort' in stage) {
    return executeSort(stage.$sort)
  }
  if ('$limit' in stage) {
    return executeLimit(stage.$limit)
  }
  if ('$skip' in stage) {
    return executeSkip(stage.$skip)
  }
  if ('$project' in stage) {
    return executeProject(stage.$project)
  }
  if ('$unwind' in stage) {
    return executeUnwind(stage.$unwind)
  }
  if ('$count' in stage) {
    return executeCount(stage.$count)
  }

  // Exhaustiveness check: TypeScript will error if any PipelineStage variant is not handled above
  const exhaustive: never = stage
  throw new ValidationError(`Unknown stage type: ${JSON.stringify(exhaustive)}`)
}
