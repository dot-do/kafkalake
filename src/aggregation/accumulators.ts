/**
 * Aggregation Accumulators
 *
 * Implements MongoDB-style group accumulators for the aggregation pipeline.
 * These are used by $group stage to compute aggregated values.
 */

import { ValidationError } from '../errors.js'

/**
 * Accumulator state for tracking aggregation values
 */
export interface AccumulatorState {
  /** Accumulated value */
  value: unknown
  /** Count for avg calculation */
  count?: number
  /** Sum for avg calculation */
  sum?: number
  /** Array for $push accumulator */
  values?: unknown[]
}

/**
 * Accumulator factory creates initial state and update function
 */
export interface AccumulatorFactory {
  /** Create initial accumulator state */
  init(): AccumulatorState
  /** Accumulate a new value */
  accumulate(state: AccumulatorState, value: unknown): AccumulatorState
  /** Get final value from state */
  finalize(state: AccumulatorState): unknown
}

/**
 * $sum accumulator - adds up numeric values
 */
export const sumAccumulator: AccumulatorFactory = {
  init() {
    return { value: 0 }
  },
  accumulate(state, value) {
    const numValue = typeof value === 'number' ? value : 0
    return { value: (state.value as number) + numValue }
  },
  finalize(state) {
    return state.value
  },
}

/**
 * $avg accumulator - computes average of numeric values
 */
export const avgAccumulator: AccumulatorFactory = {
  init() {
    return { value: 0, count: 0, sum: 0 }
  },
  accumulate(state, value) {
    if (typeof value === 'number') {
      return {
        value: 0,
        count: (state.count ?? 0) + 1,
        sum: (state.sum ?? 0) + value,
      }
    }
    return state
  },
  finalize(state) {
    const count = state.count ?? 0
    if (count === 0) return null
    return (state.sum ?? 0) / count
  },
}

/**
 * $min accumulator - finds minimum value
 */
export const minAccumulator: AccumulatorFactory = {
  init() {
    return { value: undefined }
  },
  accumulate(state, value) {
    if (value === undefined || value === null) return state
    if (state.value === undefined) return { value }
    if (typeof value === 'number' && typeof state.value === 'number') {
      return { value: Math.min(state.value, value) }
    }
    if (typeof value === 'string' && typeof state.value === 'string') {
      return { value: value < state.value ? value : state.value }
    }
    return state
  },
  finalize(state) {
    return state.value ?? null
  },
}

/**
 * $max accumulator - finds maximum value
 */
export const maxAccumulator: AccumulatorFactory = {
  init() {
    return { value: undefined }
  },
  accumulate(state, value) {
    if (value === undefined || value === null) return state
    if (state.value === undefined) return { value }
    if (typeof value === 'number' && typeof state.value === 'number') {
      return { value: Math.max(state.value, value) }
    }
    if (typeof value === 'string' && typeof state.value === 'string') {
      return { value: value > state.value ? value : state.value }
    }
    return state
  },
  finalize(state) {
    return state.value ?? null
  },
}

/**
 * $count accumulator - counts documents
 */
export const countAccumulator: AccumulatorFactory = {
  init() {
    return { value: 0 }
  },
  accumulate(state) {
    return { value: (state.value as number) + 1 }
  },
  finalize(state) {
    return state.value
  },
}

/**
 * $first accumulator - keeps first value
 */
export const firstAccumulator: AccumulatorFactory = {
  init() {
    return { value: undefined }
  },
  accumulate(state, value) {
    if (state.value === undefined) {
      return { value }
    }
    return state
  },
  finalize(state) {
    return state.value ?? null
  },
}

/**
 * $last accumulator - keeps last value
 */
export const lastAccumulator: AccumulatorFactory = {
  init() {
    return { value: undefined }
  },
  accumulate(state, value) {
    return { value }
  },
  finalize(state) {
    return state.value ?? null
  },
}

/**
 * $push accumulator - collects values into an array
 */
export const pushAccumulator: AccumulatorFactory = {
  init() {
    return { value: [], values: [] }
  },
  accumulate(state, value) {
    const values = [...(state.values ?? []), value]
    return { value: values, values }
  },
  finalize(state) {
    return state.values ?? []
  },
}

/**
 * $addToSet accumulator - collects unique values into an array
 */
export const addToSetAccumulator: AccumulatorFactory = {
  init() {
    return { value: new Set(), values: [] }
  },
  accumulate(state, value) {
    const set = state.value as Set<unknown>
    const key = JSON.stringify(value)
    if (!set.has(key)) {
      const newSet = new Set(set)
      newSet.add(key)
      const values = [...(state.values ?? []), value]
      return { value: newSet, values }
    }
    return state
  },
  finalize(state) {
    return state.values ?? []
  },
}

/**
 * Get accumulator factory by operator name
 */
export function getAccumulator(operator: string): AccumulatorFactory {
  switch (operator) {
    case '$sum':
      return sumAccumulator
    case '$avg':
      return avgAccumulator
    case '$min':
      return minAccumulator
    case '$max':
      return maxAccumulator
    case '$count':
      return countAccumulator
    case '$first':
      return firstAccumulator
    case '$last':
      return lastAccumulator
    case '$push':
      return pushAccumulator
    case '$addToSet':
      return addToSetAccumulator
    default:
      throw new ValidationError(`Unknown accumulator operator: ${operator}`)
  }
}

/**
 * Extract field path from expression
 * Handles "$fieldName" syntax
 */
export function extractFieldPath(expr: unknown): string | null {
  if (typeof expr === 'string' && expr.startsWith('$')) {
    return expr.slice(1)
  }
  return null
}

/**
 * Get nested field value from document
 */
export function getFieldValue(doc: Record<string, unknown>, path: string): unknown {
  const parts = path.split('.')
  let value: unknown = doc

  for (const part of parts) {
    if (value === null || value === undefined) return undefined
    if (typeof value !== 'object') return undefined
    value = (value as Record<string, unknown>)[part]
  }

  return value
}

/**
 * Evaluate an expression against a document
 * Supports field references ($field) and literal values
 */
export function evaluateExpression(expr: unknown, doc: Record<string, unknown>): unknown {
  const fieldPath = extractFieldPath(expr)
  if (fieldPath !== null) {
    return getFieldValue(doc, fieldPath)
  }
  return expr
}
