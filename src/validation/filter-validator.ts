/**
 * Deep semantic validation for MongoDB-style query filters.
 *
 * Validates operator names, operator value types, and nested
 * $and/$or/$not logical operator structure.
 */

import { ValidationError } from '../errors.js'
import { assertNever } from '../types/utility-types.js'

// ============================================================================
// Constants
// ============================================================================

/** Recognized comparison operator names */
type ComparisonOperator = '$eq' | '$ne' | '$gt' | '$gte' | '$lt' | '$lte' | '$in' | '$nin' | '$regex' | '$exists'

/** Recognized comparison operators */
const COMPARISON_OPERATORS = new Set<ComparisonOperator>([
  '$eq', '$ne', '$gt', '$gte', '$lt', '$lte', '$in', '$nin', '$regex', '$exists',
])

/** Operators that require comparable values (number, bigint, Date, string) */
const COMPARABLE_OPERATORS = new Set(['$gt', '$gte', '$lt', '$lte'])

/** Logical operators that combine multiple conditions */
const LOGICAL_OPERATORS = new Set(['$and', '$or', '$nor'])

/** All recognized top-level operator names (comparison + logical + $not) */
const ALL_OPERATORS = new Set([
  ...COMPARISON_OPERATORS,
  ...LOGICAL_OPERATORS,
  '$not',
])

// ============================================================================
// Type Guards
// ============================================================================

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function isComparable(value: unknown): boolean {
  const type = typeof value
  return (
    type === 'number' ||
    type === 'bigint' ||
    type === 'string' ||
    value instanceof Date
  )
}

// ============================================================================
// Public API
// ============================================================================

/**
 * Validate a query filter object for semantic correctness.
 *
 * Checks:
 * - All operator names are recognized
 * - Operator value types are appropriate (e.g. $gt requires comparable)
 * - $and/$or/$nor are arrays of filter objects
 * - $not is an object with valid operators
 * - $in/$nin values are arrays
 * - $exists values are booleans
 * - $regex values are strings or RegExp
 *
 * @param filter - The filter object to validate
 * @param path - Optional path prefix for error messages (used in recursion)
 * @throws ValidationError if the filter is semantically invalid
 */
export function validateQueryFilter(
  filter: unknown,
  path = 'filter'
): void {
  if (filter === undefined || filter === null) {
    return // null/undefined filters are allowed (means "no filter")
  }

  if (!isObject(filter)) {
    throw new ValidationError(`${path} must be an object`)
  }

  for (const [key, value] of Object.entries(filter)) {
    if (key === '$and' || key === '$or' || key === '$nor') {
      validateLogicalOperator(key, value, path)
    } else if (key === '$not') {
      validateNotOperator(value, path)
    } else if (key.startsWith('$')) {
      // A top-level $operator that isn't logical -- not valid at field level
      if (!LOGICAL_OPERATORS.has(key) && key !== '$not') {
        throw new ValidationError(
          `Unknown top-level operator "${key}" in ${path}. ` +
          `Comparison operators must be nested inside a field, e.g. { fieldName: { ${key}: value } }`
        )
      }
    } else {
      // Field-level filter: value can be a direct value or operator object
      validateFieldFilter(key, value, `${path}.${key}`)
    }
  }
}

// ============================================================================
// Internal Helpers
// ============================================================================

/**
 * Validate a logical operator ($and, $or, $nor).
 * Must be an array of filter objects.
 */
function validateLogicalOperator(
  operator: string,
  value: unknown,
  path: string
): void {
  if (!Array.isArray(value)) {
    throw new ValidationError(
      `${path}.${operator} must be an array of filter objects`
    )
  }

  if (value.length === 0) {
    throw new ValidationError(
      `${path}.${operator} must contain at least one filter object`
    )
  }

  for (let i = 0; i < value.length; i++) {
    const item = value[i]
    if (!isObject(item)) {
      throw new ValidationError(
        `${path}.${operator}[${i}] must be a filter object`
      )
    }
    validateQueryFilter(item, `${path}.${operator}[${i}]`)
  }
}

/**
 * Validate the $not operator.
 * Must be an object containing field filters or comparison operators.
 */
function validateNotOperator(
  value: unknown,
  path: string
): void {
  if (!isObject(value)) {
    throw new ValidationError(
      `${path}.$not must be an object`
    )
  }

  // $not at top level wraps a filter object
  validateQueryFilter(value, `${path}.$not`)
}

/**
 * Validate a field-level filter value.
 *
 * A field value can be:
 * - A direct value (implicit $eq): string, number, boolean, null, bigint
 * - An object with comparison operators: { $gte: 10, $lt: 100 }
 * - An array (implicit $eq with array)
 */
function validateFieldFilter(
  field: string,
  value: unknown,
  path: string
): void {
  // Null/undefined are valid (implicit $eq null)
  if (value === null || value === undefined) {
    return
  }

  // Arrays are valid direct values
  if (Array.isArray(value)) {
    return
  }

  // Non-object values are direct matches (implicit $eq)
  if (!isObject(value)) {
    return
  }

  // Object value: check if it contains operators or is a plain value
  const keys = Object.keys(value)
  const hasOperators = keys.some((k) => k.startsWith('$'))

  if (!hasOperators) {
    // Plain object value (implicit $eq with object) - valid
    return
  }

  // Validate each operator in the field filter
  for (const [op, opValue] of Object.entries(value)) {
    if (!op.startsWith('$')) {
      // Mixing operators with non-operator keys
      throw new ValidationError(
        `${path} cannot mix operator keys (like $gt) with non-operator keys (like "${op}"). ` +
        `Use either all operators or a direct value.`
      )
    }

    if (op === '$not') {
      // $not at field level wraps an operator object
      if (!isObject(opValue)) {
        throw new ValidationError(
          `${path}.$not must be an object containing comparison operators`
        )
      }
      // Recursively validate the inner operators
      for (const [innerOp, innerVal] of Object.entries(opValue)) {
        validateSingleOperator(field, innerOp, innerVal, `${path}.$not`)
      }
    } else {
      validateSingleOperator(field, op, opValue, path)
    }
  }
}

/**
 * Validate a single comparison operator and its value.
 */
function validateSingleOperator(
  field: string,
  operator: string,
  value: unknown,
  path: string
): void {
  if (!COMPARISON_OPERATORS.has(operator as ComparisonOperator)) {
    throw new ValidationError(
      `Unknown comparison operator "${operator}" for field "${field}" at ${path}`
    )
  }

  // After the membership check above, operator is guaranteed to be a ComparisonOperator
  const op = operator as ComparisonOperator

  switch (op) {
    case '$eq':
    case '$ne':
      // Accept any value
      break

    case '$gt':
    case '$gte':
    case '$lt':
    case '$lte':
      if (value !== null && value !== undefined && !isComparable(value)) {
        throw new ValidationError(
          `Operator "${op}" for field "${field}" at ${path} requires a comparable value ` +
          `(number, bigint, string, or Date), got ${typeof value}`
        )
      }
      break

    case '$in':
    case '$nin':
      if (!Array.isArray(value)) {
        throw new ValidationError(
          `Operator "${op}" for field "${field}" at ${path} requires an array`
        )
      }
      break

    case '$exists':
      if (typeof value !== 'boolean') {
        throw new ValidationError(
          `Operator "$exists" for field "${field}" at ${path} requires a boolean`
        )
      }
      break

    case '$regex':
      if (typeof value !== 'string' && !(value instanceof RegExp)) {
        throw new ValidationError(
          `Operator "$regex" for field "${field}" at ${path} requires a string or RegExp`
        )
      }
      break

    default:
      assertNever(op)
  }
}
