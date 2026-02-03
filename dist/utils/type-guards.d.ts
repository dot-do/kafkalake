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
export declare function isNumber(value: unknown): value is number;
/**
 * Check if a value is a string.
 */
export declare function isString(value: unknown): value is string;
/**
 * Check if a value is a bigint.
 * Use this for KafkaLake offset and timestamp comparisons.
 */
export declare function isBigInt(value: unknown): value is bigint;
/**
 * Check if a value is a valid Date instance.
 * Invalid dates (e.g., new Date('invalid')) return false.
 */
export declare function isDate(value: unknown): value is Date;
/**
 * Check if a value is an array.
 */
export declare function isArray(value: unknown): value is unknown[];
/**
 * Check if a value is a plain object (Record<string, unknown>).
 * Returns false for arrays, null, Date, Map, Set, and other class instances.
 */
export declare function isRecord(value: unknown): value is Record<string, unknown>;
/**
 * Check if a value is comparable with $gt/$lt operators.
 * Comparable types: numbers, bigints, strings, and valid dates.
 * Used for runtime type checking before comparison operations.
 */
export declare function isComparable(value: unknown): value is number | bigint | string | Date;
/**
 * Compare two comparable values.
 * Returns negative if a < b, 0 if a === b, positive if a > b.
 * Throws if values are not comparable or not of the same type.
 */
export declare function compareValues(a: unknown, b: unknown): number;
/**
 * Safely check if a > b, with type guards.
 * Returns false if values are not comparable.
 */
export declare function safeGreaterThan(a: unknown, b: unknown): boolean;
/**
 * Safely check if a >= b, with type guards.
 * Returns false if values are not comparable.
 */
export declare function safeGreaterThanOrEqual(a: unknown, b: unknown): boolean;
/**
 * Safely check if a < b, with type guards.
 * Returns false if values are not comparable.
 */
export declare function safeLessThan(a: unknown, b: unknown): boolean;
/**
 * Safely check if a <= b, with type guards.
 * Returns false if values are not comparable.
 */
export declare function safeLessThanOrEqual(a: unknown, b: unknown): boolean;
//# sourceMappingURL=type-guards.d.ts.map