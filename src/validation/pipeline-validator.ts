/**
 * Deep semantic validation for aggregation pipelines.
 *
 * Validates stage names, $group accumulators, $sort values,
 * $limit/$skip values, and overall pipeline structure.
 */

import { ValidationError } from '../errors.js'
import { assertNever } from '../types/utility-types.js'
import { validateQueryFilter } from './filter-validator.js'

// ============================================================================
// Constants
// ============================================================================

/** Recognized aggregation pipeline stage names */
type StageName = '$match' | '$group' | '$sort' | '$limit' | '$skip' | '$project' | '$unwind' | '$count'

const VALID_STAGES = new Set<StageName>([
  '$match', '$group', '$sort', '$limit', '$skip', '$project', '$unwind', '$count',
])

/** Recognized accumulator operators for $group stage */
type AccumulatorOperator = '$sum' | '$avg' | '$min' | '$max' | '$count' | '$first' | '$last' | '$push' | '$addToSet'

const VALID_ACCUMULATORS = new Set<AccumulatorOperator>([
  '$sum', '$avg', '$min', '$max', '$count', '$first', '$last', '$push', '$addToSet',
])

// ============================================================================
// Type Guards
// ============================================================================

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function isPositiveInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value > 0
}

function isNonNegativeInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= 0
}

// ============================================================================
// Public API
// ============================================================================

/**
 * Validate an aggregation pipeline for semantic correctness.
 *
 * Checks:
 * - Pipeline is a non-empty array
 * - Each stage is an object with exactly one recognized stage key
 * - $match stages have valid query filters
 * - $group stages have _id and valid accumulators
 * - $sort values are 1 or -1
 * - $limit/$skip are positive/non-negative integers
 * - $project has valid projection values
 * - $unwind has a valid path string or config object
 * - $count has a non-empty string value
 *
 * @param pipeline - The aggregation pipeline to validate
 * @throws ValidationError if the pipeline is semantically invalid
 */
export function validatePipeline(pipeline: unknown): void {
  if (!Array.isArray(pipeline)) {
    throw new ValidationError('Aggregation pipeline must be an array')
  }

  if (pipeline.length === 0) {
    throw new ValidationError('Aggregation pipeline must contain at least one stage')
  }

  for (let i = 0; i < pipeline.length; i++) {
    validateStage(pipeline[i], i)
  }
}

// ============================================================================
// Stage Validators
// ============================================================================

/**
 * Validate a single pipeline stage.
 */
function validateStage(stage: unknown, index: number): void {
  if (!isObject(stage)) {
    throw new ValidationError(`Pipeline stage [${index}] must be an object`)
  }

  const keys = Object.keys(stage)

  if (keys.length === 0) {
    throw new ValidationError(`Pipeline stage [${index}] must have exactly one stage operator`)
  }

  if (keys.length > 1) {
    throw new ValidationError(
      `Pipeline stage [${index}] must have exactly one stage operator, ` +
      `got: ${keys.join(', ')}`
    )
  }

  const stageName = keys[0]!
  const stageValue = stage[stageName]

  if (!VALID_STAGES.has(stageName as StageName)) {
    throw new ValidationError(
      `Unknown pipeline stage "${stageName}" at stage [${index}]. ` +
      `Valid stages: ${[...VALID_STAGES].join(', ')}`
    )
  }

  // After the membership check above, stageName is guaranteed to be a StageName
  const stage$ = stageName as StageName

  switch (stage$) {
    case '$match':
      validateMatchStage(stageValue, index)
      break
    case '$group':
      validateGroupStage(stageValue, index)
      break
    case '$sort':
      validateSortStage(stageValue, index)
      break
    case '$limit':
      validateLimitStage(stageValue, index)
      break
    case '$skip':
      validateSkipStage(stageValue, index)
      break
    case '$project':
      validateProjectStage(stageValue, index)
      break
    case '$unwind':
      validateUnwindStage(stageValue, index)
      break
    case '$count':
      validateCountStage(stageValue, index)
      break
    default:
      assertNever(stage$)
  }
}

/**
 * Validate $match stage: must be a valid query filter.
 */
function validateMatchStage(value: unknown, index: number): void {
  if (!isObject(value)) {
    throw new ValidationError(`$match at stage [${index}] must be a filter object`)
  }
  // Delegate to the filter validator for deep validation
  validateQueryFilter(value, `pipeline[${index}].$match`)
}

/**
 * Validate $group stage: must have _id and valid accumulators.
 */
function validateGroupStage(value: unknown, index: number): void {
  if (!isObject(value)) {
    throw new ValidationError(`$group at stage [${index}] must be an object`)
  }

  // _id is required
  if (!('_id' in value)) {
    throw new ValidationError(
      `$group at stage [${index}] must have an "_id" field for the group key`
    )
  }

  const groupId = value._id
  // _id can be: null, a string (field ref like "$fieldName"), or an object (compound key)
  if (groupId !== null && typeof groupId !== 'string' && !isObject(groupId)) {
    throw new ValidationError(
      `$group._id at stage [${index}] must be null, a string field reference, or an object for compound keys`
    )
  }

  // If _id is a compound key object, validate its values are field references
  if (isObject(groupId)) {
    for (const [key, fieldRef] of Object.entries(groupId)) {
      if (typeof fieldRef !== 'string') {
        throw new ValidationError(
          `$group._id.${key} at stage [${index}] must be a string field reference (e.g. "$fieldName")`
        )
      }
    }
  }

  // Validate accumulator fields (every key besides _id)
  for (const [field, accumulator] of Object.entries(value)) {
    if (field === '_id') continue

    if (!isObject(accumulator)) {
      throw new ValidationError(
        `$group.${field} at stage [${index}] must be an accumulator object (e.g. { $sum: "$amount" })`
      )
    }

    const accKeys = Object.keys(accumulator)

    if (accKeys.length === 0) {
      throw new ValidationError(
        `$group.${field} at stage [${index}] must contain an accumulator operator`
      )
    }

    if (accKeys.length > 1) {
      throw new ValidationError(
        `$group.${field} at stage [${index}] must contain exactly one accumulator operator, ` +
        `got: ${accKeys.join(', ')}`
      )
    }

    const accOp = accKeys[0]!
    const accValue = accumulator[accOp]

    if (!VALID_ACCUMULATORS.has(accOp as AccumulatorOperator)) {
      throw new ValidationError(
        `Unknown accumulator "${accOp}" in $group.${field} at stage [${index}]. ` +
        `Valid accumulators: ${[...VALID_ACCUMULATORS].join(', ')}`
      )
    }

    // After the membership check above, accOp is guaranteed to be an AccumulatorOperator
    validateAccumulatorValue(accOp as AccumulatorOperator, accValue, field, index)
  }
}

/**
 * Validate accumulator value types.
 */
function validateAccumulatorValue(
  accOp: AccumulatorOperator,
  value: unknown,
  field: string,
  index: number
): void {
  switch (accOp) {
    case '$sum':
      // $sum accepts a field reference string or a numeric literal
      if (typeof value !== 'string' && typeof value !== 'number') {
        throw new ValidationError(
          `$group.${field}.$sum at stage [${index}] must be a field reference string or a number`
        )
      }
      break

    case '$avg':
    case '$min':
    case '$max':
    case '$first':
    case '$last':
    case '$push':
    case '$addToSet':
      // These accept a field reference string
      if (typeof value !== 'string') {
        throw new ValidationError(
          `$group.${field}.${accOp} at stage [${index}] must be a field reference string (e.g. "$amount")`
        )
      }
      break

    case '$count':
      // $count accepts an empty object {}
      if (!isObject(value) || Object.keys(value).length > 0) {
        throw new ValidationError(
          `$group.${field}.$count at stage [${index}] must be an empty object {}`
        )
      }
      break

    default:
      assertNever(accOp)
  }
}

/**
 * Validate $sort stage: values must be 1 or -1.
 */
function validateSortStage(value: unknown, index: number): void {
  if (!isObject(value)) {
    throw new ValidationError(`$sort at stage [${index}] must be an object`)
  }

  if (Object.keys(value).length === 0) {
    throw new ValidationError(`$sort at stage [${index}] must specify at least one field to sort by`)
  }

  for (const [field, direction] of Object.entries(value)) {
    if (direction !== 1 && direction !== -1) {
      throw new ValidationError(
        `$sort.${field} at stage [${index}] must be 1 (ascending) or -1 (descending), got ${JSON.stringify(direction)}`
      )
    }
  }
}

/**
 * Validate $limit stage: must be a positive integer.
 */
function validateLimitStage(value: unknown, index: number): void {
  if (!isPositiveInteger(value)) {
    throw new ValidationError(
      `$limit at stage [${index}] must be a positive integer`
    )
  }
}

/**
 * Validate $skip stage: must be a non-negative integer.
 */
function validateSkipStage(value: unknown, index: number): void {
  if (!isNonNegativeInteger(value)) {
    throw new ValidationError(
      `$skip at stage [${index}] must be a non-negative integer`
    )
  }
}

/**
 * Validate $project stage: values can be 0, 1, string field refs, or expressions.
 */
function validateProjectStage(value: unknown, index: number): void {
  if (!isObject(value)) {
    throw new ValidationError(`$project at stage [${index}] must be an object`)
  }

  if (Object.keys(value).length === 0) {
    throw new ValidationError(`$project at stage [${index}] must specify at least one field`)
  }

  // We don't deeply validate expression values since $project supports
  // a wide variety of value types (0, 1, string refs, computed expressions).
  // Basic validation: ensure it's not completely wrong.
  for (const [field, fieldValue] of Object.entries(value)) {
    if (fieldValue === undefined) {
      throw new ValidationError(
        `$project.${field} at stage [${index}] must not be undefined`
      )
    }
  }
}

/**
 * Validate $unwind stage: must be a string path or config object.
 */
function validateUnwindStage(value: unknown, index: number): void {
  if (typeof value === 'string') {
    // Simple path string - must start with $
    if (!value.startsWith('$')) {
      throw new ValidationError(
        `$unwind at stage [${index}] path must start with "$" (e.g. "$arrayField")`
      )
    }
    if (value.length < 2) {
      throw new ValidationError(
        `$unwind at stage [${index}] path must reference a field (e.g. "$arrayField")`
      )
    }
    return
  }

  if (isObject(value)) {
    // Config object: { path: "$field", preserveNullAndEmptyArrays?: boolean }
    if (!('path' in value)) {
      throw new ValidationError(
        `$unwind at stage [${index}] object must have a "path" field`
      )
    }
    if (typeof value.path !== 'string') {
      throw new ValidationError(
        `$unwind.path at stage [${index}] must be a string`
      )
    }
    if (!value.path.startsWith('$')) {
      throw new ValidationError(
        `$unwind.path at stage [${index}] must start with "$" (e.g. "$arrayField")`
      )
    }
    if ('preserveNullAndEmptyArrays' in value && typeof value.preserveNullAndEmptyArrays !== 'boolean') {
      throw new ValidationError(
        `$unwind.preserveNullAndEmptyArrays at stage [${index}] must be a boolean`
      )
    }
    return
  }

  throw new ValidationError(
    `$unwind at stage [${index}] must be a string path or an object with { path, preserveNullAndEmptyArrays? }`
  )
}

/**
 * Validate $count stage: must be a non-empty string.
 */
function validateCountStage(value: unknown, index: number): void {
  if (typeof value !== 'string') {
    throw new ValidationError(`$count at stage [${index}] must be a string (the output field name)`)
  }
  if (value.length === 0) {
    throw new ValidationError(`$count at stage [${index}] must be a non-empty string`)
  }
  if (value.startsWith('$')) {
    throw new ValidationError(
      `$count at stage [${index}] field name must not start with "$"`
    )
  }
}
