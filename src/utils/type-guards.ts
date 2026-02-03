/**
 * Type Guard Functions
 *
 * Provides runtime type checking with TypeScript type narrowing.
 * These guards eliminate the need for unsafe 'as' casts and provide
 * proper type predicates for comparisons.
 */

/**
 * Check if a value is a number (excluding NaN).
 * Use this before numeric comparisons to avoid unsafe casts.
 */
export function isNumber(value: unknown): value is number {
  return typeof value === 'number' && !Number.isNaN(value)
}

/**
 * Check if a value is a string.
 */
export function isString(value: unknown): value is string {
  return typeof value === 'string'
}

/**
 * Check if a value is a bigint.
 * Use this for KafkaLake offset and timestamp comparisons.
 */
export function isBigInt(value: unknown): value is bigint {
  return typeof value === 'bigint'
}

/**
 * Check if a value is a valid Date instance.
 * Invalid dates (e.g., new Date('invalid')) return false.
 */
export function isDate(value: unknown): value is Date {
  return value instanceof Date && !Number.isNaN(value.getTime())
}

/**
 * Check if a value is an array.
 */
export function isArray(value: unknown): value is unknown[] {
  return Array.isArray(value)
}

/**
 * Check if a value is a plain object (Record<string, unknown>).
 * Returns false for arrays, null, Date, Map, Set, and other class instances.
 */
export function isRecord(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object') {
    return false
  }
  if (Array.isArray(value)) {
    return false
  }
  // Check if it's a plain object (created with {} or Object.create(null))
  const proto = Object.getPrototypeOf(value)
  return proto === null || proto === Object.prototype
}

/**
 * Check if a value is comparable with $gt/$lt operators.
 * Comparable types: numbers, bigints, strings, and valid dates.
 * Used for runtime type checking before comparison operations.
 */
export function isComparable(value: unknown): value is number | bigint | string | Date {
  if (isNumber(value)) return true
  if (isBigInt(value)) return true
  if (isString(value)) return true
  if (isDate(value)) return true
  return false
}

/**
 * Compare two comparable values.
 * Returns negative if a < b, 0 if a === b, positive if a > b.
 * Throws if values are not comparable or not of the same type.
 */
export function compareValues(a: unknown, b: unknown): number {
  if (isNumber(a) && isNumber(b)) {
    return a - b
  }
  if (isBigInt(a) && isBigInt(b)) {
    if (a < b) return -1
    if (a > b) return 1
    return 0
  }
  if (isString(a) && isString(b)) {
    return a.localeCompare(b)
  }
  if (isDate(a) && isDate(b)) {
    return a.getTime() - b.getTime()
  }
  // Handle mixed numeric types (number and bigint)
  if ((isNumber(a) || isBigInt(a)) && (isNumber(b) || isBigInt(b))) {
    const bigA = isBigInt(a) ? a : BigInt(Math.floor(a))
    const bigB = isBigInt(b) ? b : BigInt(Math.floor(b))
    if (bigA < bigB) return -1
    if (bigA > bigB) return 1
    return 0
  }
  throw new TypeError(
    `Cannot compare values of different or incompatible types: ${typeof a} and ${typeof b}`
  )
}

/**
 * Safely check if a > b, with type guards.
 * Returns false if values are not comparable.
 */
export function safeGreaterThan(a: unknown, b: unknown): boolean {
  if (!isComparable(a) || !isComparable(b)) {
    return false
  }
  try {
    return compareValues(a, b) > 0
  } catch {
    return false
  }
}

/**
 * Safely check if a >= b, with type guards.
 * Returns false if values are not comparable.
 */
export function safeGreaterThanOrEqual(a: unknown, b: unknown): boolean {
  if (!isComparable(a) || !isComparable(b)) {
    return false
  }
  try {
    return compareValues(a, b) >= 0
  } catch {
    return false
  }
}

/**
 * Safely check if a < b, with type guards.
 * Returns false if values are not comparable.
 */
export function safeLessThan(a: unknown, b: unknown): boolean {
  if (!isComparable(a) || !isComparable(b)) {
    return false
  }
  try {
    return compareValues(a, b) < 0
  } catch {
    return false
  }
}

/**
 * Safely check if a <= b, with type guards.
 * Returns false if values are not comparable.
 */
export function safeLessThanOrEqual(a: unknown, b: unknown): boolean {
  if (!isComparable(a) || !isComparable(b)) {
    return false
  }
  try {
    return compareValues(a, b) <= 0
  } catch {
    return false
  }
}
